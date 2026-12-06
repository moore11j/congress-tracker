"use client";
import Link from "next/link";
import { useResearchCreditBalance, refreshResearchCredits } from "@/lib/useResearchCreditBalance";
import { useEffect, useState, useRef } from "react";
import { ArrowLeft, ArrowUpRight } from "lucide-react";
import { creditAmountCents, creditPlans, creditTasks, purchaseCentsPerCredit, freeFirstMonthCredits } from "@/lib/researchCredits";

export function ResearchCreditsPanel({ live = false, checkoutEnabled = true }: { live?: boolean; checkoutEnabled?: boolean }) {
  const [amount, setAmount] = useState("10");
  const { balance, status: balanceStatus } = useResearchCreditBalance();
  const [status, setStatus] = useState("");
  const [busy, setBusy] = useState(false);
  const purchase = useRef<{ cents: number; id: string } | null>(null);
  const cents = creditAmountCents(amount);
  useEffect(() => {
    const query = new URLSearchParams(window.location.search);
    if (query.get("checkout") === "cancelled") setStatus("Checkout cancelled. No credits were added.");
    const sessionId = query.get("session_id");
    if (!sessionId || !new RegExp(`^cs_${live ? "live" : "test"}_[A-Za-z0-9_]{1,172}$`).test(sessionId)) return;
    const abort = new AbortController();
    let timer: ReturnType<typeof setTimeout> | undefined;
    let attempts = 0;
    async function confirmPayment() {
      attempts++;
      setStatus("Confirming your payment with Stripe…");
      try {
        const response = await fetch("/api/ask/credits/confirm", { method: "POST", signal: abort.signal,
          headers: { "content-type": "application/json" }, body: JSON.stringify({ session_id: sessionId }) });
        const data = await response.json();
        if (abort.signal.aborted) return;
        if (!response.ok || data.sandbox !== !live) throw new Error("Unconfirmed payment");
        refreshResearchCredits();
        if (data.status === "unpaid") {
          setStatus("Payment is pending. Credits appear after Stripe confirms payment.");
          if (attempts < 30) timer = setTimeout(() => void confirmPayment(), 2000);
        } else if (["credited", "already_processed_or_review"].includes(data.status)) {
          setStatus(data.balance?.billing_hold ? "Payment requires billing review. New spending is paused." : "Payment confirmed. Your credit balance is updating.");
          const url = new URL(window.location.href);
          url.searchParams.delete("session_id"); url.searchParams.delete("checkout");
          window.history.replaceState(null, "", url.pathname + url.search + url.hash);
        } else {
          setStatus(data.status === "failed" ? "Payment failed. No credits were added. You can try another payment." : data.status === "expired" ? "Checkout expired. No credits were added. Start a new checkout to continue." : "Payment requires billing review. Your balance has not been confirmed.");
        }
      } catch {
        if (!abort.signal.aborted) setStatus("Payment has not been confirmed here. Your balance will update when Stripe confirms it.");
      }
    }
    void confirmPayment();
    return () => { abort.abort(); if (timer !== undefined) clearTimeout(timer); };
  }, [live]);
  async function checkout() {
    if (!cents || busy || !balance || balance.billing_hold || !checkoutEnabled || (live && balance.checkout_enabled !== true)) return;
    setBusy(true);
    if (!purchase.current || purchase.current.cents !== cents) purchase.current = { cents, id: crypto.randomUUID() };
    try {
      const response = await fetch("/api/ask/credits/checkout", { method: "POST", headers: { "content-type": "application/json" },
        body: JSON.stringify({ amount_cents: cents, request_id: purchase.current.id }) });
      const data = await response.json();
      if (!response.ok) throw new Error(typeof data.detail === "string" ? data.detail : "Checkout could not be opened.");
      const url = new URL(data.url);
      if (data.sandbox !== !live || url.protocol !== "https:" || url.host !== "checkout.stripe.com" || !String(data.id).startsWith(live ? "cs_live_" : "cs_test_"))
        throw new Error("Checkout environment could not be verified.");
      window.location.assign(url.href);
    } catch (error) { setStatus(error instanceof Error ? error.message : "Checkout is unavailable."); }
    finally { setBusy(false); }
  }
  return <div className="min-h-[100dvh] bg-[#151c23] px-4 py-7 text-slate-200 sm:px-8">
    <div className="mx-auto max-w-5xl">
      <Link href={live ? "/account" : "/ask"} className="inline-flex min-h-11 items-center gap-2 text-sm text-emerald-200"><ArrowLeft className="h-4 w-4" /> {live ? "Back to account" : "Back to Ask Walnut"}</Link>
      <div className="mt-6 flex flex-wrap items-center gap-3"><h1 className="text-3xl font-medium tracking-tight text-white">Research credits</h1><span className="rounded-full border border-amber-200/20 px-3 py-1 text-xs text-amber-200">{live ? "Research credits" : "Billing preview"}</span></div>
      <p className="mt-3 max-w-2xl text-sm leading-6 text-slate-400">Your plan unlocks research tools and data. Credits cover generated answers. Searching for a company and opening its chart use no credits.</p>
      <div role="status" className="mt-6 rounded-xl border border-white/10 p-4 text-sm text-slate-300">{balance?.billing_hold ? balanceStatus : status || balanceStatus} {balance && !balance.billing_hold && <span className="mt-2 block font-medium text-white">{balance.available.toLocaleString()} available · {balance.monthly.toLocaleString()} monthly · {balance.purchased.toLocaleString()} purchased · {balance.reserved.toLocaleString()} reserved</span>}</div>
      <section aria-label="Monthly plan credits" className="mt-8 grid gap-4 md:grid-cols-3">{creditPlans.map(plan => <article key={plan.name} className="rounded-2xl border border-white/10 p-5">
        <h2 className="text-base font-medium text-white">{plan.name}</h2><p className="mt-4 text-2xl font-medium text-white">{plan.monthly}<span className="ml-1 text-sm font-normal text-slate-500">/month</span></p>
        <p className="mt-2 text-sm text-emerald-200">{(plan.name === "Free" ? freeFirstMonthCredits : plan.credits).toLocaleString()} credits {plan.name === "Free" ? "in your first month" : "each month"}</p>{plan.name !== "Free" && <p className="mt-2 text-xs text-slate-400">${(plan.credits * purchaseCentsPerCredit / 100).toFixed(0)} at one-time credit prices, plus {plan.name} features.</p>}<p className="mt-3 text-xs leading-5 text-slate-400">{plan.annual ? `${plan.annual}/year with annual billing. Credits still refresh monthly.` : `Then ${plan.credits} credits each month. Introductory credits are once per verified account.`}</p>
      </article>)}</section>
      <div className="mt-8 grid gap-8 md:grid-cols-2">
        <section><h2 className="text-lg font-medium text-white">Add credits when you need them</h2><p className="mt-2 text-sm text-slate-400">$1 buys 50 credits at 2 cents each. Purchased credits carry forward.</p>
          <div className="mt-4 grid grid-cols-4 gap-2">{[5, 10, 20, 50].map(value => <button key={value} type="button" onClick={() => setAmount(String(value))} aria-pressed={amount === String(value)} className={`min-h-11 rounded-lg border text-sm ${amount === String(value) ? "border-emerald-300/60 bg-emerald-300/10 text-emerald-200" : "border-white/10 text-slate-300"}`}>${value}</button>)}</div>
          <label className="mt-5 block text-sm text-slate-300" htmlFor="credit-amount">Custom amount (USD)</label><input id="credit-amount" inputMode="decimal" value={amount} onChange={e => setAmount(e.target.value)} className="mt-2 min-h-11 w-full rounded-lg border border-white/15 bg-[#0d141b] px-3 text-base text-white" aria-describedby="credit-amount-note" />
          <p id="credit-amount-note" className="mt-2 text-sm text-slate-400">{cents ? `${(cents / purchaseCentsPerCredit).toLocaleString()} credits for $${(cents / 100).toFixed(2)} USD` : "Enter $5 to $1,000 USD in $0.02 increments for whole credits."}</p>
          <button type="button" disabled={!cents || !balance || balance.billing_hold || busy || !checkoutEnabled || (live && balance.checkout_enabled !== true)} onClick={() => void checkout()} className="mt-4 flex min-h-12 w-full items-center justify-center gap-2 rounded-lg bg-emerald-300 px-4 text-sm font-medium text-slate-950 disabled:cursor-not-allowed disabled:opacity-40">{busy ? "Opening checkout…" : live ? (checkoutEnabled ? "Buy credits" : "Purchases not yet available") : "Test checkout"}<ArrowUpRight className="h-4 w-4" /></button>
          <p className="mt-3 text-xs leading-5 text-slate-500">{!live && "Test payments only. "}Returning from checkout does not confirm payment; the balance updates after Stripe verifies it.</p>
        </section>
        <section><h2 className="text-lg font-medium text-white">Know the cost before you ask</h2><dl className="mt-4 divide-y divide-white/10">{creditTasks.map(task => <div key={task.name} className="flex justify-between gap-4 py-4 text-sm"><dt className="text-slate-300">{task.name}</dt><dd className="shrink-0 text-emerald-200">{task.credits ? `${task.credits} credits` : "Free"}{task.credits > 0 && <span className="mt-1 block text-right text-xs text-slate-500">${(task.credits * purchaseCentsPerCredit / 100).toFixed(2)} at one-time rate</span>}</dd></div>)}</dl>
          <p className="mt-4 text-sm leading-6 text-slate-400">Each paid answer includes one brief clarification using the same evidence. Monthly credits reset each cycle. Plan value assumes you use all included credits. Extra credits do not unlock Premium or Pro features. Automatic top-ups are off.</p>
          <p className="mt-4 text-xs leading-5 text-slate-500">Preview allowances and task prices. AI answers are still being connected. Subscription credits require configured Stripe webhooks. No live subscription changes are made here.</p>
        </section>
      </div>
    </div>
  </div>;
}
