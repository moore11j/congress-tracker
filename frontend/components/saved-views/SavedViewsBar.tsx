"use client";

import Link from "next/link";
import { trackSavedScreen } from "@/lib/navigationTrial";
import { useEffect, useMemo, useRef, useState } from "react";
import type { FormEvent, ReactNode } from "react";
import { usePathname, useRouter, useSearchParams } from "next/navigation";
import { UpgradePrompt } from "@/components/billing/UpgradePrompt";
import { NotificationPreferences } from "@/components/notifications/NotificationPreferences";
import { WalnutModal } from "@/components/ui/WalnutModal";
import {
  createSavedScreen,
  deleteSavedScreen,
  getEntitlements,
  listNotificationSubscriptions,
  listSavedScreens,
  saveNotificationSubscription,
  updateSavedScreen,
} from "@/lib/api";
import { formatInteger } from "@/lib/accountDisplay";
import { defaultEntitlements, hasEntitlement, limitFor, type Entitlements } from "@/lib/entitlements";
import { requestScreenerResultsScroll } from "@/lib/screenerResultsScroll";
import {
  emptySavedViewsStore,
  markSavedViewSeen,
  parseSavedViewsStore,
  saveSavedViewsStore,
  scopedSavedViewSurfaceKey,
  savedViewsStorageKey,
  type SavedView,
  type SavedViewsStore,
  type SavedViewSurface,
} from "@/lib/savedViews";
import type { SavedScreen } from "@/lib/types";

type SavedViewsBarProps = {
  surface: SavedViewSurface;
  scopeKey?: string;
  paramKeys: readonly string[];
  defaultParams?: Record<string, string>;
  restoreOnLoad?: boolean;
  rightSlot?: ReactNode;
  formId?: string;
  dense?: boolean;
  inline?: boolean;
  clearSelectionWhenPristine?: boolean;
  allowNotifications?: boolean;
  allowDefaultView?: boolean;
};

function viewId() {
  if (typeof crypto !== "undefined" && "randomUUID" in crypto) {
    return crypto.randomUUID();
  }
  return `view-${Date.now()}-${Math.random().toString(16).slice(2)}`;
}

const NUMERIC_EQUIVALENT_PARAM_KEYS = new Set([
  "market_cap_min",
  "market_cap_max",
  "price_min",
  "price_max",
  "volume_min",
  "beta_min",
  "beta_max",
  "dividend_yield_min",
  "dividend_yield_max",
  "confirmation_score_min",
  "government_contracts_min_amount",
  "government_contracts_lookback_days",
  "options_flow_min_score",
  "options_flow_min_premium",
  "options_flow_lookback_days",
  "institutional_activity_min_value",
  "institutional_activity_lookback_days",
  "analyst_consensus_min_upside",
  "analyst_consensus_min_ratings",
  "analyst_consensus_max_dispersion",
  "lookback_days",
  "page_size",
]);

function valueToParamString(value: unknown): string {
  if (typeof value === "string") return value;
  if (typeof value === "number" && Number.isFinite(value)) return String(value);
  if (typeof value === "boolean") return value ? "true" : "false";
  return "";
}

function compactParams(
  source: Pick<URLSearchParams, "get"> | Pick<FormData, "get">,
  keys: readonly string[],
  defaults: Record<string, string>,
) {
  const params: Record<string, string> = {};

  keys.forEach((key) => {
    const rawValue = source.get(key);
    const baseValue = typeof rawValue === "string" ? rawValue : "";
    const value = (baseValue || defaults[key] || "").trim();
    if (value) params[key] = value;
  });

  return params;
}

function paramsSignature(params: Record<string, string>) {
  return Object.entries(params)
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([key, value]) => `${key}=${value}`)
    .join("&");
}

const ORDER_INSENSITIVE_PARAM_KEYS = new Set(["symbols", "tickers", "member_ids", "ids"]);
const BOOLEAN_EMPTY_DEFAULT_PARAM_KEYS = new Set(["debug", "multi_source_only"]);

function normalizeParamValue(key: string, value: string, defaultValue: string) {
  const trimmed = value.trim();
  if (
    !defaultValue &&
    BOOLEAN_EMPTY_DEFAULT_PARAM_KEYS.has(key) &&
    (trimmed === "0" || trimmed.toLowerCase() === "false" || trimmed.toLowerCase() === "no" || trimmed.toLowerCase() === "off")
  ) {
    return "";
  }
  if (NUMERIC_EQUIVALENT_PARAM_KEYS.has(key)) {
    const cleaned = trimmed.replace(/,/g, "");
    const defaultCleaned = defaultValue.trim().replace(/,/g, "");
    const parsed = Number(cleaned);
    if (Number.isFinite(parsed) && cleaned !== "") {
      const normalized = Number.isInteger(parsed) ? String(parsed) : String(parsed);
      return normalized === defaultCleaned ? "" : normalized;
    }
  }
  if (defaultValue && trimmed === defaultValue.trim()) return "";
  return trimmed;
}

function normalizedParamsSignature(params: Record<string, string>, keys: readonly string[], defaults: Record<string, string>) {
  const normalized: Record<string, string> = {};
  keys.forEach((key) => {
    const defaultValue = (defaults[key] ?? "").trim();
    const rawValue = normalizeParamValue(key, valueToParamString(params[key]) || defaultValue, defaultValue);
    if (!rawValue) return;
    normalized[key] = ORDER_INSENSITIVE_PARAM_KEYS.has(key) && rawValue.includes(",")
      ? rawValue
          .split(",")
          .map((item) => item.trim())
          .filter(Boolean)
          .sort((a, b) => a.localeCompare(b))
          .join(",")
      : rawValue;
  });
  return paramsSignature(normalized);
}

function defaultName(surface: SavedViewSurface, params: Record<string, string>) {
  if (surface === "feed") {
    const mode = params.mode || "all";
    const symbol = params.symbol ? `:${params.symbol.toUpperCase()}` : "";
    return `feed/${mode}${symbol}`;
  }

  if (surface === "watchlist") {
    const mode = params.mode || "all";
    const window = params.recent_days ? `${params.recent_days}d` : "30d";
    return `watchlist/${mode}/${window}`;
  }

  if (surface === "screener") {
    const sector = params.sector ? params.sector.toLowerCase().replace(/\s+/g, "-") : "all";
    const sort = params.sort || "relevance";
    return `screen/${sector}/${sort}`;
  }

  if (surface === "leaderboard") {
    const mode = params.source_mode || "congress";
    const model = params.performance_model || "portfolio";
    const window = params.lookback_days ? `${params.lookback_days}d` : "365d";
    return `leaderboard/${mode}/${model}/${window}`;
  }

  const mode = params.mode || "all";
  const side = params.side && params.side !== "all" ? `:${params.side}` : "";
  return `signals/${mode}${side}`;
}

function hasExplicitParams(searchParams: URLSearchParams, keys: readonly string[]) {
  return keys.some((key) => {
    const value = (searchParams.get(key) ?? "").trim();
    return Boolean(value);
  });
}

const SAVED_SCREEN_VIEW_PREFIX = "saved-screen:";
const BULLISH_CONFIRMATION_NAMES = new Set(["bullish confirmation", "bullish confirmations"]);

function savedScreenViewId(id: number) {
  return `${SAVED_SCREEN_VIEW_PREFIX}${id}`;
}

function parseSavedScreenId(view: SavedView): number | null {
  if (!view.id.startsWith(SAVED_SCREEN_VIEW_PREFIX)) return null;
  const parsed = Number(view.id.slice(SAVED_SCREEN_VIEW_PREFIX.length));
  return Number.isFinite(parsed) ? parsed : null;
}

function isServerSavedScreenView(view: SavedView): boolean {
  return view.surface === "screener" && view.id.startsWith(SAVED_SCREEN_VIEW_PREFIX);
}

function savedScreenToView(screen: SavedScreen): SavedView {
  const params = normalizeSavedScreenParams(screen);
  return {
    id: savedScreenViewId(screen.id),
    surface: "screener",
    name: screen.name,
    params,
    createdAt: screen.created_at,
    updatedAt: screen.updated_at,
    lastSeenAt: screen.last_viewed_at ?? null,
  };
}

function normalizeSavedScreenParams(screen: SavedScreen): Record<string, string> {
  const params = Object.fromEntries(
    Object.entries(screen.params ?? {}).flatMap(([key, value]) => {
      const stringValue = valueToParamString(value).trim();
      return stringValue ? [[key, stringValue]] : [];
    }),
  );
  if (BULLISH_CONFIRMATION_NAMES.has(screen.name.trim().toLowerCase())) {
    if (!params.confirmation_direction) params.confirmation_direction = "bullish";
    if (!params.confirmation_score_min) params.confirmation_score_min = "60";
    if (!params.confirmation_band) params.confirmation_band = "strong_plus";
  }
  return params;
}

function mergeServerSavedScreens(store: SavedViewsStore, screens: SavedScreen[]): SavedViewsStore {
  const incomingViews = screens.map(savedScreenToView);
  const incomingIds = new Set(incomingViews.map((view) => view.id));
  return {
    ...store,
    views: [
      ...store.views.filter((view) => !isServerSavedScreenView(view) || !incomingIds.has(view.id)),
      ...incomingViews,
    ],
  };
}

type SavedScreenAlertDelivery = "off" | "daily" | "intraday";

function deliveryFromSavedScreenSubscription(subscription: { active: boolean; source_payload?: Record<string, unknown> | null } | undefined): SavedScreenAlertDelivery {
  if (!subscription?.active) return "off";
  const payload = subscription.source_payload ?? {};
  // Existing subscriptions could have both switches on. Surface that legacy state as
  // intraday, the more immediate cadence, without changing it until the user chooses.
  if (payload.intraday_alerts_enabled === true) return "intraday";
  if (payload.daily_digest_enabled === true) return "daily";
  return "daily";
}

function SavedScreenAlertDeliveryControl({
  view,
  canUseMonitoring,
}: {
  view: SavedView;
  canUseMonitoring: boolean;
}) {
  const [delivery, setDelivery] = useState<SavedScreenAlertDelivery>("off");
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    setLoading(true);
    setError(null);
    listNotificationSubscriptions({ source_type: "saved_view", source_id: view.id })
      .then(({ items }) => {
        if (!cancelled) setDelivery(deliveryFromSavedScreenSubscription(items[0]));
      })
      .catch(() => {
        if (!cancelled) setError("Unable to load alert delivery.");
      })
      .finally(() => {
        if (!cancelled) setLoading(false);
      });
    return () => {
      cancelled = true;
    };
  }, [view.id]);

  const setDeliveryAndSave = async (nextDelivery: SavedScreenAlertDelivery) => {
    if (saving || nextDelivery === delivery) return;
    const previousDelivery = delivery;
    setDelivery(nextDelivery);
    setSaving(true);
    setError(null);
    try {
      await saveNotificationSubscription({
        source_type: "saved_view",
        source_id: view.id,
        source_name: view.name,
        source_payload: {
          id: view.id,
          surface: view.surface,
          scopeKey: view.scopeKey,
          params: view.params,
          lastSeenAt: view.lastSeenAt ?? null,
          daily_digest_enabled: nextDelivery === "daily",
          intraday_alerts_enabled: nextDelivery === "intraday",
        },
        only_if_new: true,
        active: nextDelivery !== "off",
        alert_triggers: [],
      });
    } catch {
      setDelivery(previousDelivery);
      setError("Unable to save alert delivery. Please try again.");
    } finally {
      setSaving(false);
    }
  };

  if (!canUseMonitoring) {
    return (
      <Link
        href="/pricing"
        className="inline-flex h-8 items-center rounded-lg border border-emerald-300/30 bg-emerald-400/10 px-3 text-xs font-semibold text-emerald-100 transition hover:bg-emerald-400/15"
      >
        Alerts · Premium
      </Link>
    );
  }

  return (
    <div className="relative inline-flex h-8 items-center rounded-lg border border-white/10 bg-slate-950/50 p-0.5" role="group" aria-label={`Alert delivery for ${view.name}`}>
      {(["off", "daily", "intraday"] as const).map((option) => {
        const selected = delivery === option;
        return (
          <button
            key={option}
            type="button"
            onClick={() => void setDeliveryAndSave(option)}
            disabled={loading || saving}
            aria-pressed={selected}
            className={`h-full rounded-md px-2 text-[11px] font-semibold capitalize transition disabled:cursor-wait disabled:opacity-60 ${
              selected
                ? "bg-emerald-400/15 text-emerald-100 shadow-sm shadow-emerald-950/30"
                : "text-slate-400 hover:bg-white/[0.05] hover:text-slate-200"
            }`}
          >
            {option}
          </button>
        );
      })}
      {error ? <span className="sr-only" role="status">{error}</span> : null}
    </div>
  );
}

export function SavedViewsBar({
  surface,
  scopeKey,
  paramKeys,
  defaultParams = {},
  restoreOnLoad = false,
  rightSlot,
  formId,
  dense = false,
  inline = false,
  clearSelectionWhenPristine = false,
  allowNotifications = true,
  allowDefaultView = true,
}: SavedViewsBarProps) {
  const router = useRouter();
  const pathname = usePathname();
  const searchParams = useSearchParams();
  const searchParamsString = searchParams.toString();
  const [store, setStore] = useState<SavedViewsStore>(emptySavedViewsStore);
  const [views, setViews] = useState<SavedView[]>([]);
  const [switcherOpen, setSwitcherOpen] = useState(false);
  const [actionsOpen, setActionsOpen] = useState(false);
  const [nameModalMode, setNameModalMode] = useState<"save" | "save-as" | "rename" | null>(null);
  const [nameValue, setNameValue] = useState("");
  const [nameError, setNameError] = useState<string | null>(null);
  const [renameTarget, setRenameTarget] = useState<SavedView | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<SavedView | null>(null);
  const [notifyTarget, setNotifyTarget] = useState<SavedView | null>(null);
  const [upgradeReason, setUpgradeReason] = useState<string | null>(null);
  const [authGateOpen, setAuthGateOpen] = useState(false);
  const [toast, setToast] = useState<string | null>(null);
  const [authResolved, setAuthResolved] = useState(false);
  const [entitlements, setEntitlements] = useState<Entitlements>(defaultEntitlements);
  const restoreAttemptedRef = useRef(false);
  const nameInputRef = useRef<HTMLInputElement | null>(null);
  const surfaceKey = scopedSavedViewSurfaceKey(surface, scopeKey);
  const isLoggedIn = Boolean(entitlements.user);
  const isServerManagedSurface = surface === "screener";
  const viewNoun = surface === "screener" ? "screen" : "view";
  const viewNounPlural = surface === "screener" ? "screens" : "views";
  const savedLabel = surface === "screener" ? "Saved screens" : "Saved views";
  const savedPermissionFeatureKey = surface === "screener" ? "screener_saved_screens" : surface === "leaderboard" ? "leaderboards" : "saved_views";
  const savedLimitFeatureKey = surface === "screener" ? "screener_saved_screens" : "saved_views";

  const urlParams = useMemo(() => {
    return compactParams(new URLSearchParams(searchParamsString), paramKeys, defaultParams);
  }, [defaultParams, paramKeys, searchParamsString]);
  const [formParams, setFormParams] = useState<Record<string, string> | null>(urlParams);
  const currentParams = formParams ?? urlParams;

  const currentSignature = useMemo(() => normalizedParamsSignature(currentParams, paramKeys, defaultParams), [currentParams, defaultParams, paramKeys]);
  const defaultSignature = useMemo(() => normalizedParamsSignature({}, paramKeys, defaultParams), [defaultParams, paramKeys]);
  const isPristineState = currentSignature === defaultSignature;
  const surfaceViews = useMemo(() => {
    return views.filter((view) => view.surface === surface && scopedSavedViewSurfaceKey(view.surface, view.scopeKey) === surfaceKey);
  }, [surface, surfaceKey, views]);
  const totalSavedViewCount = useMemo(() => views.filter((view) => view.surface !== "screener").length, [views]);
  const defaultViewId = store.defaultViewIds[surfaceKey] ?? null;
  const exactMatchViewId = useMemo(() => {
    return surfaceViews.find((view) => normalizedParamsSignature(view.params, paramKeys, defaultParams) === currentSignature)?.id ?? null;
  }, [currentSignature, defaultParams, paramKeys, surfaceViews]);
  const selectedViewId = store.selectedViewIds[surfaceKey] ?? null;
  const hasExplicitCurrentParams = useMemo(() => hasExplicitParams(new URLSearchParams(searchParamsString), paramKeys), [paramKeys, searchParamsString]);
  const restoreTargetViewId = restoreOnLoad && !hasExplicitCurrentParams ? defaultViewId ?? selectedViewId : null;
  const suppressActiveView = clearSelectionWhenPristine && isPristineState;
  const activeView = useMemo(() => {
    if (suppressActiveView) return null;
    return surfaceViews.find((view) => view.id === exactMatchViewId) ?? surfaceViews.find((view) => view.id === selectedViewId) ?? null;
  }, [exactMatchViewId, selectedViewId, surfaceViews, suppressActiveView]);
  const activeViewIsDirty = Boolean(activeView && activeView.id !== restoreTargetViewId && normalizedParamsSignature(activeView.params, paramKeys, defaultParams) !== currentSignature);
  const savedViewLimit = limitFor(entitlements, savedLimitFeatureKey);
  const usageCopy =
    surface === "screener"
      ? `${surfaceViews.length} of ${savedViewLimit} ${entitlements.tier === "premium" ? "Premium" : "free"} saved screens used`
      : `${totalSavedViewCount} of ${savedViewLimit} saved views used`;
  const sortedSurfaceViews = useMemo(() => {
    return [...surfaceViews].sort((a, b) => {
      const aTime = Date.parse(a.updatedAt || a.createdAt);
      const bTime = Date.parse(b.updatedAt || b.createdAt);
      return (Number.isFinite(bTime) ? bTime : 0) - (Number.isFinite(aTime) ? aTime : 0);
    });
  }, [surfaceViews]);
  const showSwitcher = !dense || Boolean(activeView || sortedSurfaceViews.length > 0);

  useEffect(() => {
    let cancelled = false;
    getEntitlements()
      .then(async (nextEntitlements) => {
        if (cancelled) return;
        setEntitlements(nextEntitlements);
        setAuthResolved(true);
        if (nextEntitlements.user) {
          let nextStore = parseSavedViewsStore(window.localStorage.getItem(savedViewsStorageKey));
          if (isServerManagedSurface) {
            try {
              const response = await listSavedScreens();
              nextStore = mergeServerSavedScreens(nextStore, response.items);
              saveSavedViewsStore(nextStore);
            } catch {
              // Keep the local cache when the server-backed screener sync is unavailable.
            }
          }
          setStore(nextStore);
          setViews(nextStore.views);
          return;
        }
        setStore(emptySavedViewsStore);
        setViews([]);
      })
      .catch(() => {
        if (cancelled) return;
        setEntitlements(defaultEntitlements);
        setAuthResolved(true);
        setStore(emptySavedViewsStore);
        setViews([]);
      });
    return () => {
      cancelled = true;
    };
  }, [isServerManagedSurface]);

  useEffect(() => {
    setSwitcherOpen(false);
    setActionsOpen(false);
  }, [pathname, searchParamsString]);

  useEffect(() => {
    setFormParams(urlParams);
  }, [urlParams]);

  useEffect(() => {
    if (!formId) return;
    const form = document.getElementById(formId);
    if (!(form instanceof HTMLFormElement)) return;

    const syncFromForm = () => {
      setFormParams(compactParams(new FormData(form), paramKeys, defaultParams));
    };
    const syncAfterReset = () => window.requestAnimationFrame(syncFromForm);

    syncFromForm();
    form.addEventListener("input", syncFromForm);
    form.addEventListener("change", syncFromForm);
    form.addEventListener("reset", syncAfterReset);
    return () => {
      form.removeEventListener("input", syncFromForm);
      form.removeEventListener("change", syncFromForm);
      form.removeEventListener("reset", syncAfterReset);
    };
  }, [defaultParams, formId, paramKeys]);

  useEffect(() => {
    if (!toast) return;
    const timeout = window.setTimeout(() => setToast(null), 2600);
    return () => window.clearTimeout(timeout);
  }, [toast]);

  useEffect(() => {
    if (!switcherOpen && !actionsOpen) return;
    const onKeyDown = (event: KeyboardEvent) => {
      if (event.key === "Escape") {
        setSwitcherOpen(false);
        setActionsOpen(false);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [actionsOpen, switcherOpen]);

  useEffect(() => {
    if (!isLoggedIn || !clearSelectionWhenPristine || !suppressActiveView || !selectedViewId) return;
    const nextStore = {
      ...store,
      selectedViewIds: Object.fromEntries(Object.entries(store.selectedViewIds).filter(([key]) => key !== surfaceKey)),
    };
    setStore(nextStore);
    setViews(nextStore.views);
    saveSavedViewsStore(nextStore);
  }, [clearSelectionWhenPristine, isLoggedIn, selectedViewId, store, surfaceKey, suppressActiveView]);

  const persistStore = (nextStore: SavedViewsStore) => {
    if (!isLoggedIn) {
      setAuthGateOpen(true);
      return;
    }
    setStore(nextStore);
    setViews(nextStore.views);
    saveSavedViewsStore(nextStore);
  };

  const persistViews = (nextViews: SavedView[]) => {
    const validIds = new Set(nextViews.map((view) => view.id));
    const nextDefaultViewIds = { ...store.defaultViewIds };
    const nextSelectedViewIds = { ...store.selectedViewIds };
    Object.keys(nextDefaultViewIds).forEach((key) => {
      if (nextDefaultViewIds[key] && !validIds.has(nextDefaultViewIds[key]!)) delete nextDefaultViewIds[key];
    });
    Object.keys(nextSelectedViewIds).forEach((key) => {
      if (nextSelectedViewIds[key] && !validIds.has(nextSelectedViewIds[key]!)) delete nextSelectedViewIds[key];
    });

    persistStore({
      version: 2,
      views: nextViews,
      defaultViewIds: nextDefaultViewIds,
      selectedViewIds: nextSelectedViewIds,
    });
  };

  const applyView = (view: SavedView, options?: { replace?: boolean }) => {
    if (!isLoggedIn) {
      setAuthGateOpen(true);
      return;
    }
    const params = new URLSearchParams(searchParamsString);
    paramKeys.forEach((key) => params.delete(key));
    params.delete("cursor");
    params.delete("cursor_stack");
    params.delete("page");
    params.delete("offset");
    params.delete("reset_saved_screen");
    if (surface === "signals") params.delete("preset");

    Object.entries(view.params).forEach(([key, value]) => {
      if (paramKeys.includes(key) && value.trim()) params.set(key, value.trim());
    });

    const nextSearch = params.toString();
    const nextStore = markSavedViewSeen(
      {
        ...store,
        selectedViewIds: { ...store.selectedViewIds, [surfaceKey]: view.id },
      },
      view.id,
    );
    persistStore(nextStore);
    if (isServerManagedSurface) {
      const savedScreenId = parseSavedScreenId(view);
      if (savedScreenId != null) {
        void updateSavedScreen(savedScreenId, { last_viewed_at: new Date().toISOString() }).catch(() => undefined);
      }
    }

    const nextHref = `${pathname}${nextSearch ? `?${nextSearch}` : ""}`;
    if (surface === "screener") requestScreenerResultsScroll();
    if (options?.replace) {
      router.replace(nextHref, { scroll: false });
      return;
    }
    router.push(nextHref, { scroll: false });
    setToast(`${view.name} loaded.`);
  };

  useEffect(() => {
    if (!isLoggedIn || !restoreOnLoad || restoreAttemptedRef.current || views.length === 0) return;
    restoreAttemptedRef.current = true;

    const params = new URLSearchParams(searchParamsString);
    if (hasExplicitParams(params, paramKeys)) return;

    const targetId = store.defaultViewIds[surfaceKey] ?? store.selectedViewIds[surfaceKey];
    if (!targetId) return;

    const target = views.find(
      (view) => view.id === targetId && view.surface === surface && scopedSavedViewSurfaceKey(view.surface, view.scopeKey) === surfaceKey,
    );
    if (!target || normalizedParamsSignature(target.params, paramKeys, defaultParams) === currentSignature) return;
    applyView(target, { replace: true });
  }, [currentSignature, defaultParams, isLoggedIn, paramKeys, restoreOnLoad, searchParamsString, store, surface, surfaceKey, views]);

  const canCreateSavedView = () => {
    if (!isLoggedIn) {
      setAuthGateOpen(true);
      return false;
    }
    if (!hasEntitlement(entitlements, savedPermissionFeatureKey)) {
      setUpgradeReason(
        surface === "screener"
          ? "Saved screens are currently a Premium feature."
          : surface === "leaderboard"
            ? "Saved leaderboard views are currently a Premium or Pro feature."
            : "Saved views are currently a Premium feature.",
      );
      return false;
    }
    const currentCount = surface === "screener" ? surfaceViews.length : totalSavedViewCount;
    if (currentCount >= savedViewLimit) {
      setUpgradeReason(
        surface === "screener"
          ? `Free accounts can keep ${formatInteger(savedViewLimit)} saved screens. Upgrade to save more discovery workflows.`
          : `Free accounts can keep ${formatInteger(savedViewLimit)} saved views. Upgrade to save more research paths.`,
      );
      return false;
    }
    return true;
  };

  const replaceUrlWithParams = (nextParams: Record<string, string>) => {
    const params = new URLSearchParams(searchParamsString);
    paramKeys.forEach((key) => params.delete(key));
    params.delete("cursor");
    params.delete("cursor_stack");
    params.delete("page");
    params.delete("offset");
    params.delete("reset_saved_screen");
    if (surface === "signals") params.delete("preset");
    Object.entries(nextParams).forEach(([key, value]) => {
      if (paramKeys.includes(key) && value.trim()) params.set(key, value.trim());
    });
    const nextSearch = params.toString();
    router.replace(`${pathname}${nextSearch ? `?${nextSearch}` : ""}`, { scroll: false });
  };

  const openSaveModal = (mode: "save" | "save-as" = "save") => {
    if (surface === "screener") trackSavedScreen("save");
    if (!canCreateSavedView()) return;

    const fallback = mode === "save-as" && activeView ? `${activeView.name} copy` : defaultName(surface, currentParams);
    setNameValue(fallback);
    setNameError(null);
    setRenameTarget(null);
    setSwitcherOpen(false);
    setActionsOpen(false);
    setNameModalMode(mode);
  };

  const saveCurrentView = (name: string) => {
    const trimmed = name.trim();
    if (!trimmed) {
      setNameError("Enter a view name.");
      return;
    }

    const now = new Date().toISOString();
    if (isServerManagedSurface) {
      void createSavedScreen({ name: trimmed, params: currentParams, last_viewed_at: now })
        .then((screen) => {
          const nextView = savedScreenToView(screen);
          const nextStore = mergeServerSavedScreens(
            {
              ...store,
              selectedViewIds: { ...store.selectedViewIds, [surfaceKey]: nextView.id },
            },
            [screen],
          );
          persistStore(nextStore);
          setNameModalMode(null);
          setNameValue("");
          setToast(`${trimmed} saved.`);
          replaceUrlWithParams(nextView.params);
        })
        .catch((error) => {
          setNameError(error instanceof Error ? error.message : "Unable to save screen.");
        });
      return;
    }

    const nextView: SavedView = {
      id: viewId(),
      surface,
      scopeKey,
      name: trimmed,
      params: currentParams,
      createdAt: now,
      updatedAt: now,
      lastSeenAt: now,
    };
    persistStore({
      version: 2,
      views: [...views, nextView],
      defaultViewIds: store.defaultViewIds,
      selectedViewIds: { ...store.selectedViewIds, [surfaceKey]: nextView.id },
    });
    setNameModalMode(null);
    setNameValue("");
    setToast(`${trimmed} saved.`);
    replaceUrlWithParams(nextView.params);
  };

  const updateView = (view: SavedView) => {
    if (!isLoggedIn) {
      setAuthGateOpen(true);
      return;
    }
    if (isServerManagedSurface) {
      const savedScreenId = parseSavedScreenId(view);
      if (savedScreenId == null) {
        saveCurrentView(view.name);
        return;
      }
      const now = new Date().toISOString();
      void updateSavedScreen(savedScreenId, { params: currentParams, last_viewed_at: now })
        .then((screen) => {
          const nextView = savedScreenToView(screen);
          const nextStore = mergeServerSavedScreens(
            {
              ...store,
              selectedViewIds: { ...store.selectedViewIds, [surfaceKey]: nextView.id },
            },
            [screen],
          );
          persistStore(nextStore);
          setActionsOpen(false);
          setToast(`${view.name} updated.`);
          replaceUrlWithParams(currentParams);
        })
        .catch(() => {
          setToast("Unable to update screen.");
        });
      return;
    }
    const now = new Date().toISOString();
    persistStore({
      ...store,
      views: views.map((item) =>
        item.id === view.id ? { ...item, params: currentParams, updatedAt: now, lastSeenAt: now } : item,
      ),
      selectedViewIds: { ...store.selectedViewIds, [surfaceKey]: view.id },
    });
    setActionsOpen(false);
    setToast(`${view.name} updated.`);
    replaceUrlWithParams(currentParams);
  };

  const openRenameModal = (view: SavedView) => {
    if (!isLoggedIn) {
      setAuthGateOpen(true);
      return;
    }
    setRenameTarget(view);
    setNameValue(view.name);
    setNameError(null);
    setSwitcherOpen(false);
    setActionsOpen(false);
    setNameModalMode("rename");
  };

  const renameView = (view: SavedView, name: string) => {
    const trimmed = name.trim();
    if (!trimmed) {
      setNameError("Enter a view name.");
      return;
    }
    if (isServerManagedSurface) {
      const savedScreenId = parseSavedScreenId(view);
      if (savedScreenId != null) {
        void updateSavedScreen(savedScreenId, { name: trimmed })
          .then((screen) => {
            persistStore(mergeServerSavedScreens(store, [screen]));
            setNameModalMode(null);
            setRenameTarget(null);
            setNameValue("");
            setToast(`${viewNoun === "screen" ? "Screen" : "View"} renamed.`);
          })
          .catch(() => {
            setNameError("Unable to rename screen.");
          });
        return;
      }
    }
    const now = new Date().toISOString();
    persistViews(views.map((item) => (item.id === view.id ? { ...item, name: trimmed, updatedAt: now } : item)));
    setNameModalMode(null);
    setRenameTarget(null);
    setNameValue("");
    setToast(`${viewNoun === "screen" ? "Screen" : "View"} renamed.`);
  };

  const deleteView = (view: SavedView) => {
    if (isServerManagedSurface) {
      const savedScreenId = parseSavedScreenId(view);
      if (savedScreenId != null) {
        void deleteSavedScreen(savedScreenId)
          .then(() => {
            persistViews(views.filter((item) => item.id !== view.id));
            setDeleteTarget(null);
            setActionsOpen(false);
            setToast(`${view.name} deleted.`);
          })
          .catch(() => {
            setToast("Unable to delete screen.");
          });
        return;
      }
    }
    persistViews(views.filter((item) => item.id !== view.id));
    setDeleteTarget(null);
    setActionsOpen(false);
    setToast(`${view.name} deleted.`);
  };

  const setDefaultView = (view: SavedView) => {
    if (!isLoggedIn) {
      setAuthGateOpen(true);
      return;
    }
    persistStore({
      ...store,
      defaultViewIds: { ...store.defaultViewIds, [surfaceKey]: view.id },
      selectedViewIds: { ...store.selectedViewIds, [surfaceKey]: view.id },
    });
    setSwitcherOpen(false);
    setActionsOpen(false);
    setToast(`${view.name} set as default.`);
  };

  const clearDefaultView = () => {
    if (!isLoggedIn) {
      setAuthGateOpen(true);
      return;
    }
    const nextDefaultViewIds = { ...store.defaultViewIds };
    delete nextDefaultViewIds[surfaceKey];
    persistStore({ ...store, defaultViewIds: nextDefaultViewIds });
    setSwitcherOpen(false);
    setActionsOpen(false);
    setToast("Default cleared.");
  };

  const closeNameModal = () => {
    setNameModalMode(null);
    setRenameTarget(null);
    setNameValue("");
    setNameError(null);
  };

  const onNameSubmit = (event: FormEvent<HTMLFormElement>) => {
    event.preventDefault();
    if (!isLoggedIn) {
      setNameModalMode(null);
      setAuthGateOpen(true);
      return;
    }
    if (nameModalMode === "save" || nameModalMode === "save-as") {
      saveCurrentView(nameValue);
      return;
    }
    if (nameModalMode === "rename" && renameTarget) {
      renameView(renameTarget, nameValue);
    }
  };

  const containerClassName = inline
    ? "text-xs"
    : dense
      ? "rounded-2xl border border-slate-800 bg-slate-950/45 p-3 text-xs"
      : "border-t border-slate-800 pt-3 text-xs";
  const rowClassName = inline
    ? "flex flex-col items-stretch gap-2 sm:flex-row sm:flex-wrap sm:items-center"
    : "flex flex-col items-stretch gap-3 sm:flex-row sm:flex-wrap sm:items-center sm:justify-between";
  const controlsClassName = inline
    ? "flex min-w-0 flex-wrap items-center gap-2"
    : "flex min-w-0 flex-1 flex-wrap items-center gap-2";

  return (
    <div className={containerClassName}>
      <div className={rowClassName}>
        <div className={controlsClassName}>
          <span className={`uppercase tracking-wide ${dense ? "text-slate-400" : "text-slate-500"}`}>{viewNounPlural}</span>
          {!authResolved ? (
            <span className="inline-flex h-8 items-center rounded-lg border border-slate-800 bg-slate-950/30 px-3 text-slate-500">
              loading {viewNounPlural}
            </span>
          ) : !isLoggedIn ? (
            <>
              <button
                type="button"
                onClick={() => setAuthGateOpen(true)}
                className="inline-flex h-8 items-center rounded-lg border border-white/10 bg-white/[0.03] px-3 font-medium text-slate-300 transition hover:border-emerald-400/40 hover:text-emerald-100"
              >
                Save {viewNoun}
              </button>
              {surface !== "screener" ? (
                <button type="button" onClick={() => setAuthGateOpen(true)}
                  className="inline-flex h-8 items-center rounded-lg border border-slate-800 bg-slate-950/30 px-3 text-slate-400 transition hover:border-white/20 hover:text-slate-200">
                  Sign in to sync
                </button>
              ) : null}
            </>
          ) : (
            <>
              {showSwitcher ? (
                <span className="relative inline-flex min-w-0 max-w-full">
                  <button
                    type="button"
                    onClick={() => {
                      setSwitcherOpen((current) => !current);
                      setActionsOpen(false);
                    }}
                    className={`inline-flex h-8 min-w-0 max-w-full items-center justify-between gap-3 rounded-lg border px-3 font-medium shadow-sm transition sm:min-w-[11rem] sm:max-w-[18rem] ${
                      dense
                        ? "border-slate-700/80 bg-slate-950 text-slate-100 hover:border-emerald-400/40 hover:text-white"
                        : "border-slate-700 bg-slate-950/50 text-slate-100 hover:border-emerald-400/40 hover:text-white"
                    }`}
                    aria-expanded={switcherOpen}
                    aria-haspopup="menu"
                  >
                    <span className="flex min-w-0 items-center gap-2">
                      <span className="truncate" title={activeView?.name ?? savedLabel}>
                        {activeView ? activeView.name : savedLabel}
                      </span>
                      {activeViewIsDirty ? (
                        <span className="shrink-0 rounded-full border border-amber-300/25 bg-amber-400/10 px-1.5 py-0.5 text-[10px] uppercase tracking-wide text-amber-100">
                          edited
                        </span>
                      ) : null}
                    </span>
                    <span className="text-slate-500">v</span>
                  </button>
                  {switcherOpen ? (
                    <div
                      className="absolute left-0 top-full z-30 mt-2 w-72 overflow-hidden rounded-xl border border-slate-700 bg-slate-950 shadow-2xl shadow-slate-950/60"
                      role="menu"
                    >
                      <div className="border-b border-slate-800 px-3 py-2">
                        <p className="font-semibold text-slate-200">{savedLabel}</p>
                        <p className="mt-0.5 text-[11px] text-slate-500">
                          {sortedSurfaceViews.length === 0
                            ? `No saved ${viewNounPlural} yet.`
                            : `${sortedSurfaceViews.length} saved ${sortedSurfaceViews.length === 1 ? viewNoun : viewNounPlural}.`}
                        </p>
                      </div>
                      {sortedSurfaceViews.length === 0 ? (
                        <div className="px-3 py-4 text-sm text-slate-400">Save this setup to reuse it later.</div>
                      ) : (
                        <div className="max-h-72 overflow-y-auto py-1">
                          {sortedSurfaceViews.map((view) => {
                            const isActive = activeView?.id === view.id;
                            const isExact = exactMatchViewId === view.id;
                            return (
                              <button
                                key={view.id}
                                type="button"
                                onClick={() => { if (surface === "screener") trackSavedScreen("apply"); applyView(view); }}
                                className={`flex w-full items-center justify-between gap-3 px-3 py-2 text-left transition ${
                                  isActive ? "bg-emerald-400/10 text-emerald-100" : "text-slate-200 hover:bg-slate-900"
                                }`}
                                role="menuitem"
                              >
                                <span className="min-w-0">
                                  <span className="block truncate font-medium">{view.name}</span>
                                  <span className="mt-0.5 flex flex-wrap items-center gap-1.5 text-[11px] text-slate-500">
                                    {defaultViewId === view.id ? <span className="text-emerald-300/80">default</span> : null}
                                    {isActive && !isExact ? <span className="text-amber-200/90">edited</span> : null}
                                    {isExact ? <span className="text-emerald-300/80">current</span> : null}
                                  </span>
                                </span>
                                {isActive ? <span className="text-emerald-300">*</span> : null}
                              </button>
                            );
                          })}
                        </div>
                      )}
                      <div className="border-t border-slate-800 p-2">
                        <button
                          type="button"
                          onClick={() => openSaveModal()}
                          className="flex w-full items-center justify-center rounded-lg border border-emerald-400/30 bg-emerald-400/10 px-3 py-2 font-semibold text-emerald-100 transition hover:bg-emerald-400/15"
                        >
                          Save {viewNoun}
                        </button>
                      </div>
                    </div>
                  ) : null}
                </span>
              ) : null}

              {activeView ? (
                <>
                  <button
                    type="button"
                    onClick={() => updateView(activeView)}
                    className={`inline-flex h-8 items-center rounded-lg border px-3 font-semibold transition ${
                      activeViewIsDirty
                        ? "border-emerald-300/40 bg-emerald-300/15 text-emerald-100 hover:bg-emerald-300/20"
                        : "border-white/10 bg-white/[0.03] text-slate-300 hover:border-white/20 hover:text-white"
                    }`}
                  >
                    Update
                  </button>
                  {surface === "screener" && allowNotifications && authResolved ? (
                    <>
                      <span className={`uppercase tracking-wide ${dense ? "text-slate-400" : "text-slate-500"}`}>Alerts</span>
                      <SavedScreenAlertDeliveryControl
                        view={activeView}
                        canUseMonitoring={hasEntitlement(entitlements, "screener_monitoring")}
                      />
                    </>
                  ) : null}
                  <span className="relative inline-flex">
                    <button
                      type="button"
                      onClick={() => {
                        setActionsOpen((current) => !current);
                        setSwitcherOpen(false);
                      }}
                      className="inline-flex h-8 w-8 items-center justify-center rounded-lg border border-slate-700 bg-slate-950/50 text-slate-300 transition hover:border-white/20 hover:text-white"
                      aria-label={`Manage ${activeView.name}`}
                      aria-expanded={actionsOpen}
                      aria-haspopup="menu"
                    >
                      ...
                    </button>
                    {actionsOpen ? (
                      <div
                        className="absolute right-0 top-full z-30 mt-2 w-48 overflow-hidden rounded-xl border border-slate-700 bg-slate-950 py-1 shadow-2xl shadow-slate-950/60"
                        role="menu"
                      >
                        <button
                          type="button"
                          onClick={() => openSaveModal("save-as")}
                          className="block w-full px-3 py-2 text-left text-slate-200 hover:bg-slate-900"
                          role="menuitem"
                        >
                          Save as new
                        </button>
                        <button
                          type="button"
                          onClick={() => openRenameModal(activeView)}
                          className="block w-full px-3 py-2 text-left text-slate-200 hover:bg-slate-900"
                          role="menuitem"
                        >
                          Rename
                        </button>
                        {allowNotifications && surface !== "screener" ? (
                          <button
                            type="button"
                            onClick={() => {
                              setNotifyTarget(activeView);
                              setActionsOpen(false);
                            }}
                            className="block w-full px-3 py-2 text-left text-slate-200 hover:bg-slate-900"
                            role="menuitem"
                          >
                            Manage alerts
                          </button>
                        ) : null}
                        {allowDefaultView ? (
                          defaultViewId === activeView.id ? (
                            <button
                              type="button"
                              onClick={clearDefaultView}
                              className="block w-full px-3 py-2 text-left text-slate-200 hover:bg-slate-900"
                              role="menuitem"
                            >
                              Unset default
                            </button>
                          ) : (
                            <button
                              type="button"
                              onClick={() => setDefaultView(activeView)}
                              className="block w-full px-3 py-2 text-left text-slate-200 hover:bg-slate-900"
                              role="menuitem"
                            >
                              Make default
                            </button>
                          )
                        ) : null}
                        <button
                          type="button"
                          onClick={() => {
                            setDeleteTarget(activeView);
                            setActionsOpen(false);
                          }}
                          className="block w-full border-t border-slate-800 px-3 py-2 text-left text-red-200 hover:bg-slate-900"
                          role="menuitem"
                        >
                          Delete
                        </button>
                      </div>
                    ) : null}
                  </span>
                </>
              ) : (
                <button
                  type="button"
                  onClick={() => openSaveModal()}
                  className="inline-flex h-8 items-center rounded-lg border border-emerald-300/40 bg-emerald-300/15 px-3 font-semibold text-emerald-100 transition hover:bg-emerald-300/20"
                >
                  Save {viewNoun}
                </button>
              )}
            </>
          )}
          {toast ? (
            <span className="inline-flex h-8 items-center rounded-lg border border-emerald-300/25 bg-emerald-400/10 px-3 text-emerald-100" role="status">
              {toast}
            </span>
          ) : null}
        </div>
        {rightSlot ? <div className="flex min-w-0 flex-wrap items-center justify-start gap-2 sm:justify-end">{rightSlot}</div> : null}
      </div>
      {authResolved && isLoggedIn ? (
        <div className="mt-3 text-[11px] text-slate-500">{usageCopy}</div>
      ) : null}

      <WalnutModal
        open={Boolean(nameModalMode)}
        title={nameModalMode === "rename" ? `Rename ${viewNoun}` : nameModalMode === "save-as" ? `Save as new ${viewNoun}` : `Save ${viewNoun}`}
        onClose={closeNameModal}
        closeLabel={`Close ${viewNoun} name dialog`}
        initialFocusRef={nameInputRef}
        panelClassName="max-w-md"
      >
          <form onSubmit={onNameSubmit}>
            <label htmlFor={`saved-view-name-${surface}`} className="mt-3 block text-xs font-semibold uppercase tracking-wide text-slate-400">
              {viewNoun === "screen" ? "Screen" : "View"} name
            </label>
            <input
              ref={nameInputRef}
              id={`saved-view-name-${surface}`}
              value={nameValue}
              onChange={(event) => {
                setNameValue(event.target.value);
                setNameError(null);
              }}
              className="mt-2 w-full rounded-full border border-white/10 bg-slate-950 px-4 py-2 text-sm text-slate-100"
            />
            {nameError ? <p className="mt-3 text-sm text-rose-300">{nameError}</p> : null}
            <div className="mt-6 flex flex-wrap justify-end gap-3">
              <button
                type="button"
                className="rounded-full border border-white/10 px-4 py-2 text-sm text-slate-200 hover:border-white/30"
                onClick={closeNameModal}
              >
                Cancel
              </button>
              <button type="submit" className="rounded-full bg-emerald-500 px-4 py-2 text-sm font-semibold text-white hover:bg-emerald-400">
                {nameModalMode === "rename" ? `Rename ${viewNoun}` : nameModalMode === "save-as" ? `Save new ${viewNoun}` : `Save ${viewNoun}`}
              </button>
            </div>
          </form>
      </WalnutModal>

      <WalnutModal
        open={Boolean(deleteTarget)}
        title={`Delete ${viewNoun}?`}
        tone="danger"
        onClose={() => setDeleteTarget(null)}
        closeLabel={`Close delete ${viewNoun} dialog`}
        description={
          deleteTarget ? (
            <>
              This will remove <span className="font-medium text-white">{deleteTarget.name}</span> from your saved {viewNounPlural}.
            </>
          ) : null
        }
        panelClassName="max-w-md"
        footer={
          deleteTarget ? (
            <>
              <button
                type="button"
                className="rounded-full border border-white/10 px-4 py-2 text-sm text-slate-200 hover:border-white/30"
                onClick={() => setDeleteTarget(null)}
              >
                Cancel
              </button>
              <button
                type="button"
                className="rounded-full bg-rose-500 px-4 py-2 text-sm font-semibold text-white hover:bg-rose-400"
                onClick={() => deleteView(deleteTarget)}
              >
                Delete {viewNoun}
              </button>
            </>
          ) : null
        }
      />

      <WalnutModal
        open={surface !== "screener" && Boolean(notifyTarget)}
        title="Manage alerts"
        description={notifyTarget ? <span className="text-slate-400">{notifyTarget.name}</span> : undefined}
        onClose={() => setNotifyTarget(null)}
        closeLabel="Close alert settings"
        panelClassName="max-w-md"
      >
        {notifyTarget ? (
          <NotificationPreferences
            sourceType="saved_view"
            sourceId={notifyTarget.id}
            sourceName={notifyTarget.name}
            sourcePayload={{
              id: notifyTarget.id,
              surface: notifyTarget.surface,
              scopeKey: notifyTarget.scopeKey,
              params: notifyTarget.params,
              lastSeenAt: notifyTarget.lastSeenAt ?? null,
            }}
            compact={true}
          />
        ) : null}
      </WalnutModal>

      <WalnutModal
        open={Boolean(upgradeReason)}
        title="Saved view limit reached"
        tone="warning"
        onClose={() => setUpgradeReason(null)}
        closeLabel="Close saved view upgrade prompt"
        panelClassName="max-w-md"
      >
        {upgradeReason ? <UpgradePrompt title="Save more views with Premium" body={upgradeReason} compact={true} /> : null}
      </WalnutModal>

      <WalnutModal
        open={authGateOpen}
        title="Create a free account"
        eyebrow={savedLabel}
        tone="success"
        onClose={() => setAuthGateOpen(false)}
        closeLabel="Close account prompt"
        description={`Create a free account to save ${viewNounPlural} and sync your research setup.`}
        panelClassName="max-w-md"
        footer={
          <>
              <Link
                href={`/login?return_to=${encodeURIComponent(`${pathname}${searchParamsString ? `?${searchParamsString}` : ""}`)}`}
                className="rounded-lg border border-white/10 px-4 py-2 text-sm font-semibold text-slate-200 transition hover:border-white/20 hover:text-white"
              >
                Login
              </Link>
              <Link
                href={`/login?return_to=${encodeURIComponent(`${pathname}${searchParamsString ? `?${searchParamsString}` : ""}`)}`}
                className="rounded-lg border border-emerald-300/40 bg-emerald-300/15 px-4 py-2 text-sm font-semibold text-emerald-100 transition hover:bg-emerald-300/20"
              >
                Create account
              </Link>
          </>
        }
      />
    </div>
  );
}
