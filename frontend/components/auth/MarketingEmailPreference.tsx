"use client";

import { useEffect, useState } from "react";
import { getMarketingPreference, saveMarketingPreference, type MarketingPreference } from "@/lib/api";

export function MarketingEmailPreference() {
  const [current, setCurrent] = useState<MarketingPreference | null>(null);
  const [checked, setChecked] = useState(false);
  const [busy, setBusy] = useState(false);
  const [message, setMessage] = useState("");

  useEffect(() => {
    let active = true;
    void getMarketingPreference().then(result => {
      if (active) setCurrent(result);
    }).catch(() => {
      if (active) setMessage("Couldn’t load marketing preferences. Refresh to retry or contact support@walnutmarkets.com.");
    });
    return () => { active = false; };
  }, []);

  if (!current && !message) return null;
  if (current && !current.notice && !current.can_opt_out && !current.revision) {
    return message ? <p role="status" className="text-sm text-slate-200">{message}</p> : null;
  }

  const save = async (enabled: boolean) => {
    if (!current || busy || (enabled && !checked)) return;
    setBusy(true);
    setMessage("");
    try {
      const result = await saveMarketingPreference(current, enabled);
      setCurrent(result);
      setChecked(false);
      setMessage(result.opted_in ? "Marketing preference saved." : "You’ve unsubscribed from marketing emails.");
    } catch (error) {
      setMessage(error instanceof Error ? error.message : "Couldn’t save your preference. Please try again.");
    } finally {
      setBusy(false);
    }
  };

  return (
    <section id="marketing-emails" aria-labelledby="marketing-heading" className="rounded-lg border border-white/10 bg-slate-900/70 p-5">
      <h2 id="marketing-heading" className="text-xl font-semibold text-white">Marketing emails</h2>
      <p className="mt-2 text-sm text-slate-300">This choice is separate from stock alerts, digests and account emails.</p>
      {current?.opted_in ? (
        <>
          <p className="mt-4 text-sm text-emerald-200">
            {current.verified ? "You opted in to Walnut Markets offers and product updates." : "Your choice is saved. Verify your email before receiving offers."}
          </p>
          <button type="button" disabled={busy} onClick={() => void save(false)}
            className="mt-3 text-sm font-semibold text-emerald-200 underline underline-offset-4 disabled:opacity-50">
            Unsubscribe from marketing emails
          </button>
        </>
      ) : current?.notice && current.verified ? (
        <>
          <label className="mt-4 flex cursor-pointer items-start gap-3 text-sm leading-5 text-white">
            <input type="checkbox" aria-describedby="marketing-details" autoComplete="off" checked={checked}
              disabled={busy} onChange={event => { setChecked(event.target.checked); setMessage(""); }}
              className="mt-0.5 size-4 shrink-0 accent-emerald-300" />
            {current.notice.label}
          </label>
          <p id="marketing-details" className="mt-2 break-words text-xs leading-5 text-slate-300">{current.notice.details}</p>
          <button type="button" disabled={busy || !checked} onClick={() => void save(true)}
            className="mt-4 rounded-lg border border-emerald-300/40 bg-emerald-300/15 px-4 py-2 text-sm font-semibold text-emerald-100 disabled:opacity-50">
            Save marketing preference
          </button>
        </>
      ) : current?.notice ? <p className="mt-3 text-sm text-slate-300">Verify your email to opt in.</p> : null}
      {current && !current.opted_in && current.can_opt_out && (
        <div className="mt-4 text-sm text-slate-300">
          <p>You can decline all marketing emails, including offers based on an existing business relationship.</p>
          <button type="button" disabled={busy} onClick={() => void save(false)}
            className="mt-2 font-semibold text-emerald-200 underline underline-offset-4 disabled:opacity-50">
            Do not send me marketing emails
          </button>
        </div>
      )}
      {current && !current.opted_in && current.revision > 0 && !message && (
        <p className="mt-3 text-sm text-slate-300">You’ve unsubscribed from marketing emails.</p>
      )}
      <p role="status" className="mt-2 text-sm text-slate-200">{message}</p>
    </section>
  );
}
