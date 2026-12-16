"use client";

import { useEffect, useRef, useState, type ReactNode } from "react";
import { usePathname } from "next/navigation";
import { trackEvent } from "@/lib/productAnalytics";

export type Offer = {
  visible: boolean;
  account: number | null;
  end: number;
  monthly: Record<"premium" | "pro", number>;
  regular: Record<"premium" | "pro", number>;
};

export const money = (cents: number) => "$" + (cents / 100).toFixed(2);
export const trialLabel = "Start 14-Day Free Trial";
export const terms = "No charge today. Payment method required. After 14 days, your plan automatically renews monthly at the discounted USD rate plus applicable tax. Cancel anytime. Cancel before trial expiry to pay nothing. Once your subscription ends, the discount is lost. One trial per eligible Free customer. No other discounts.";

let pending: Promise<Offer> | undefined;
export function useFounding(enabled = true) {
  const path = usePathname();
  const [state, setState] = useState<{ path: string; offer: Offer } | null>(null);
  useEffect(() => {
    if (!enabled) return;
    let active = true;
    let timer: ReturnType<typeof setTimeout>;
    const refresh = () => {
      clearTimeout(timer);
      pending ??= fetch("/api/billing/founding-member", { cache: "no-store", credentials: "same-origin" })
        .then(response => response.ok ? response.json() : null).finally(() => { pending = undefined; });
      void pending.then(offer => {
        if (!active) return;
        const remaining = offer?.end * 1000 - Date.now();
        if (!offer?.visible || !(remaining > 0)) return setState(null);
        setState({ path, offer });
        timer = setTimeout(refresh, Math.min(remaining, 3600000));
      }).catch(() => { if (active) setState(null); });
    };
    refresh();
    window.addEventListener("focus", refresh);
    return () => { active = false; clearTimeout(timer); window.removeEventListener("focus", refresh); };
  }, [path, enabled]);
  return enabled && state?.path === path && state.offer.end * 1000 > Date.now() ? state.offer : null;
}

export function OfferPrice({ tier, children }: { tier: "premium" | "pro"; children: ReactNode }) {
  const offer = useFounding();
  return offer ? <p className="mt-4 text-emerald-200"><s className="text-slate-400">{money(offer.regular[tier])}</s>{" "}
    <strong className="text-2xl">{money(offer.monthly[tier])}</strong> USD/month after 14 days free</p> : children;
}

export function Deadline({ offer }: { offer: Offer }) {
  return <>Start checkout by {new Date(offer.end * 1000).toLocaleString("en-US", {
    day: "numeric", month: "short", year: "numeric", hour: "numeric", minute: "2-digit", timeZoneName: "short",
  })}.</>;
}

export function FoundingBanner({ home = false, href = "/pricing?interval=monthly" }: { home?: boolean; href?: string }) {
  const path = usePathname();
  const placement = home ? "founding_home" : "founding_app";
  const offer = useFounding(home || path === "/feed" || path === "/");
  const [hidden, setHidden] = useState(false);
  const seen = useRef(false);
  const key = "walnut:founding_1:" + offer?.account;
  useEffect(() => {
    if (!offer || (!home && !offer.account)) return;
    if (!home) {
      try { if (localStorage.getItem(key)) { setHidden(true); return; } } catch { /* session only */ }
    }
    if (!seen.current) {
      seen.current = true;
      trackEvent("upgrade_prompt_viewed", { placement });
    }
  }, [key, offer, home, placement]);
  if (!offer || (!home && (!offer.account || hidden))) return null;
  return <aside aria-label="Founding Member offer" className="border-y border-emerald-300/25 bg-gradient-to-r from-emerald-950 via-slate-950 to-slate-900 px-5 py-6 text-white">
    <div className="mx-auto max-w-7xl">
      <div className="flex flex-wrap items-center justify-between gap-5">
        <div className="max-w-3xl">
          <p className="text-xs font-bold uppercase tracking-[.16em] text-emerald-300">Founding Member Offer · 50% off monthly</p>
          <h2 className="mt-2 text-2xl font-semibold tracking-tight sm:text-3xl">{home ? "Get more from Walnut. For half the price." : "Unlock the full Walnut experience"}</h2>
          <p className="mt-2 text-base text-emerald-100">{home ? "Try Premium or Pro FREE for 14 days. Then keep 50% off your monthly subscription for as long as you stay subscribed." : "Try Premium or Pro free for 14 days and keep 50% off every month while you stay subscribed."}</p>
          {home && <p className="mt-2 text-sm text-slate-300">Discover insider activity, institutional positioning, congressional trades and investment intelligence in one place.</p>}
        </div>
        <div className="flex flex-wrap items-center gap-3">
          <a className="rounded-lg bg-emerald-300 px-5 py-3 font-semibold text-slate-950 hover:bg-emerald-200" href={href}
            onClick={() => trackEvent("upgrade_prompt_clicked", { placement, destination_page: "/pricing" })}>{home ? "Start My Free Trial" : "Claim My Offer"}</a>
          {!home && <button type="button" className="px-2 py-3 text-sm text-slate-200 underline" onClick={() => {
            setHidden(true);
            try { localStorage.setItem(key, "dismissed"); } catch { /* keep hidden until unmount */ }
          }}>Maybe Later</button>}
        </div>
      </div>
      <p className="mt-4 text-sm font-semibold text-emerald-200">Premium {money(offer.monthly.premium)} · Pro {money(offer.monthly.pro)} USD/month after trial. <Deadline offer={offer} /></p>
      <p className="mt-2 max-w-5xl text-xs leading-5 text-slate-300">{terms}</p>
    </div>
  </aside>;
}
