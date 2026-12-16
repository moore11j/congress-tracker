"""Run with python -m app.jobs.founding_campaign. Default is an aggregate dry run."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path

from requests import RequestException
from sqlalchemy import select

from app.db import SessionLocal
from app.models import BillingTransaction, EmailDelivery, PageViewEvent
from app.services import founding as f, founding_mail as mail

DAY = 86400


def ts(d):
    return int((d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp())


def rate(a,b):
    return round(a/b,4) if b else None


def metrics(db, start, until):
    counts = Counter()
    selected = Counter()
    for name, raw in db.execute(select(PageViewEvent.normalized_path, PageViewEvent.metadata_json).where(
            PageViewEvent.created_at >= datetime.fromtimestamp(start,timezone.utc),
            PageViewEvent.created_at < datetime.fromtimestamp(until,timezone.utc),
            PageViewEvent.normalized_path.in_(["/events/"+x for x in (
                "upgrade_prompt_viewed","upgrade_prompt_clicked","pricing_viewed","checkout_started")]))):
        props = json.loads(raw or "{}").get("properties") or {}
        if props.get("is_internal"):
            continue
        if name.endswith("/pricing_viewed"):
            counts["pricing_visits"] += 1
        if props.get("placement") not in ("founding_home","founding_app","founding_pricing"):
            continue
        counts[name.split("/")[-1]] += 1
        if name.endswith("/upgrade_prompt_clicked") and props.get("target_plan") in f.MONTH:
            selected[props["target_plan"]] += 1
    registered = Counter()
    converted = Counter()
    mature = Counter()
    retained = Counter()
    cancellations = mrr = 0
    for claim in db.scalars(select(f.Claim).where(f.Claim.trial_start >= start, f.Claim.trial_start < until)):
        registered[claim.tier] += 1
        stop = claim.ended or claim.cancel_requested
        if stop and claim.trial_end and stop <= claim.trial_end and stop < until:
            cancellations += 1
        payments = db.scalars(select(BillingTransaction).where(
            BillingTransaction.stripe_subscription_id==claim.subscription,
            BillingTransaction.payment_status=="paid", BillingTransaction.currency=="USD",
            BillingTransaction.total_amount>0, BillingTransaction.charged_at < datetime.fromtimestamp(until,timezone.utc)
        ).order_by(BillingTransaction.charged_at)).all()
        payments = [p for p in payments if p.refund_status != "refunded"]
        if not payments:
            continue
        converted[claim.tier] += 1
        first = ts(payments[0].charged_at)
        def covered(t):
            return (not claim.ended or t < claim.ended) and any(
                p.service_period_end and ts(p.charged_at) <= t and ts(p.service_period_end) > t
                and (not p.service_period_start or ts(p.service_period_start) <= t) for p in payments)
        if covered(until-1) and (not claim.cancel_requested or claim.cancel_requested >= until):
            mrr += f.MONTH[claim.tier]
        for days in (30,60):
            at = first + days*DAY
            if at < until:
                mature[days] += 1
                retained[days] += int(covered(at))
    messages = db.scalars(select(EmailDelivery).where(
        EmailDelivery.template_key==mail.TEMPLATE, EmailDelivery.user_id.is_not(None),
        EmailDelivery.created_at < datetime.fromtimestamp(until,timezone.utc))).all()
    accepted = [m for m in messages if m.provider_message_id]
    receipts = []
    for message in accepted:
        try:
            receipts.append(mail.delivered(message.provider_message_id, until))
        except (RequestException, ValueError, KeyError):
            # Provider retention or an outage must not turn unknown outcomes into zeroes.
            continue
    missing = len(accepted) - len(receipts)
    delivered = None if missing else sum(ok for ok, _ in receipts)
    clicks = None if missing else sum(ok and click for ok, click in receipts)
    return dict(start_utc=start,through_exclusive_utc=until,consented_events=dict(counts),plan_clicks=dict(selected),
                trial_registrations=dict(registered),trial_cancellations=cancellations,first_payments=dict(converted),
                trial_to_paid=rate(sum(converted.values()),sum(registered.values())),net_active_mrr_usd_cents=mrr,
                paid_retention={d:dict(mature=mature[d],retained=retained[d],rate=rate(retained[d],mature[d])) for d in (30,60)},
                email=dict(attempted=len(messages),accepted=len(accepted),delivered=delivered,unique_cta_clicks=clicks,
                           missing_receipts=missing, delivery_rate=None if missing else rate(delivered,len(messages)),
                           click_through=None if missing else rate(clicks,delivered)))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("action",choices=["count","preview","director-test","send","report"],default="count",nargs="?")
    parser.add_argument("--consent",type=Path)
    parser.add_argument("--day",type=int,choices=[7,14,30,60,105])
    args=parser.parse_args()
    now=int(datetime.now(timezone.utc).timestamp())
    proof=json.loads(args.consent.read_text(encoding="utf-8")) if args.consent else {}
    with SessionLocal() as db:
        if args.action=="report":
            start=int(os.environ["FOUNDING_START_UTC"])
            if not args.day or now<start+args.day*DAY:
                parser.error("Select a completed reporting period")
            print(json.dumps(metrics(db,start,start+args.day*DAY),indent=2))
        elif args.action=="preview":
            print(mail.render("Director",os.environ["FOUNDING_POSTAL_ADDRESS"],
                              int(os.environ["FOUNDING_START_UTC"])+30*DAY)[1])
        elif args.action=="count":
            print(json.dumps({"sendable":len(mail.audience(db,proof,mail.suppressions(),now))}))
        else:
            print(mail.send(db,proof,test=args.action=="director-test"))


if __name__=="__main__":
    main()
