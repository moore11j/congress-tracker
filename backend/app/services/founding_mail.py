"""Operator-only Founding Member mail. No mailing list is inferred from account preferences."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
from hashlib import sha256
from html import escape
import os
import re

import requests
from sqlalchemy import select

from app.models import UserAccount, EmailDelivery
from app.services import email_delivery as delivery, marketing_consent as marketing
from app.services.founding import CAMPAIGN, MONTH, eligible, identity, prior, window

SUBJECT = "Your exclusive Walnut offer — 14 days free + 50% off every month"
PREVIEW = "Unlock Premium or Pro and keep your discounted rate for as long as you stay subscribed."
LINK = "https://app.walnutmarkets.com/pricing?interval=monthly&utm_source=postmark&utm_medium=email&utm_campaign=founding_1"
UNSUB = "{{{ pm:unsubscribe }}}"
SENDER = "support@walnutmarkets.com"
TEMPLATE = "marketing.founding_1"


def render(name, address, end):
    name = " ".join((name or "").split())[:60] or "there"
    deadline = datetime.fromtimestamp(end, timezone.utc).strftime("%B %d, %Y at %H:%M UTC")
    terms = (f"No charge today. A payment method is required. After 14 days, your plan automatically renews "
             f"monthly at USD ${MONTH['premium']/100:.2f} for Premium or ${MONTH['pro']/100:.2f} for Pro, "
             "plus applicable tax. Cancel before your trial ends to pay nothing. Once your subscription ends, "
             "you lose the discount. One trial per eligible Free customer. Monthly plans only. No discount stacking.")
    paragraphs = [f"Hi {name},", "Thank you for being part of Walnut Markets.",
        "We’re giving Free members an exclusive opportunity to unlock more investment intelligence at half the regular monthly price.",
        "Try Walnut Premium or Pro FREE for 14 days.",
        "After your trial, enjoy 50% off every month for as long as you remain subscribed.",
        "Explore deeper investment research, follow insider activity and monitor companies across the market."]
    benefits = ["14 days completely free", "50% off every monthly payment", "Full access to your selected plan", "Cancel anytime"]
    cta = "Claim My 14-Day Free Trial"
    footer = f"Walnut Intelligence Inc. · {address} · {SENDER}"
    close = "Thanks for being part of Walnut.\nThe Walnut Markets Team"
    text = "\n\n".join([*paragraphs, "Your exclusive offer", "\n".join("- "+b for b in benefits),
                        f"Start checkout by {deadline}.", cta+" — "+LINK, terms, close,
                        "Promotional email from "+footer, "Unsubscribe — "+UNSUB])
    html = (f'<div style="display:none;max-height:0;overflow:hidden">{PREVIEW}</div>'
            '<div style="background:#060d18;color:#e2e8f0;font:16px/1.6 Arial,sans-serif;padding:24px;max-width:600px;margin:auto">'
            '<strong style="color:#6ee7b7">WALNUT MARKETS</strong>'
            + "".join(f"<p>{escape(p)}</p>" for p in paragraphs)
            + '<h2 style="color:#6ee7b7">Your exclusive offer</h2><ul>'
            + "".join(f"<li>{b}</li>" for b in benefits) + f'</ul><p>Start checkout by {deadline}.</p>'
            + f'<a style="display:inline-block;background:#6ee7b7;color:#05201c;border-radius:8px;padding:12px 18px;font-weight:bold" href="{escape(LINK)}">{cta}</a>'
            + f'<p style="font-size:14px">{escape(terms)}</p><p>{close.replace(chr(10),"<br>")}</p>'
            + f'<p style="font-size:13px">Promotional email from {escape(footer)}<br>'
            + f'<a style="color:#6ee7b7" href="{UNSUB}">Unsubscribe from marketing emails</a></p></div>')
    return text, html


def provider_get(path):
    token = delivery._provider_api_key("postmark")
    if not token or delivery._provider_name() != "postmark":
        raise ValueError("Postmark unavailable")
    r = requests.get("https://api.postmarkapp.com/"+path, headers={
        "Accept":"application/json", "X-Postmark-Server-Token":token}, timeout=10)
    r.raise_for_status()
    return r.json()


def suppressions():
    streams = provider_get("message-streams")["MessageStreams"]
    if not any(s["ID"] == "broadcast" and s["MessageStreamType"] == "Broadcasts"
               and not s.get("ArchivedAt") and s["SubscriptionManagementConfiguration"]["UnsubscribeHandlingType"] == "Postmark"
               for s in streams):
        raise ValueError("Managed broadcast unsubscribe required")
    return {identity(row["EmailAddress"]) for stream in ("broadcast","outbound")
            for row in provider_get(f"message-streams/{stream}/suppressions/dump")["Suppressions"]}


def authorized(user, evidence, blocked, now):
    email = user.email.strip().lower()
    if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[a-z]{2,}", email) or identity(email) in blocked:
        return False
    if email.split("@")[-1] in {"example.org","example.com","example.net","test.com"} or email.endswith((".test",".invalid",".local")):
        return False
    proof = evidence.get(str(user.id), {})
    return (user.email_notifications_enabled and proof.get("email_sha256") == sha256(email.encode()).hexdigest()
            and proof.get("basis") in {"express","reviewed_implied"} and bool(proof.get("receipt"))
            and proof.get("withdrawn") is False and 0 < int(proof.get("verified_at",0)) <= now
            and int(proof.get("valid_until",0)) > now and proof.get("deliverable") is True)


def unclaimed(db, user):
    return eligible(user) and not prior(db, user)


def audience(db, evidence, blocked, now):
    users = db.scalars(select(UserAccount)).all()
    counts = Counter(identity(u.email) for u in users)
    sent = set(db.scalars(select(EmailDelivery.idempotency_key).where(EmailDelivery.template_key == TEMPLATE)))
    return [u for u in users if counts[identity(u.email)] == 1 and unclaimed(db,u)
            and authorized(u,evidence,blocked,now)
            and marketing.permits_reviewed_proof(db,u,evidence[str(u.id)]) and CAMPAIGN+":"+identity(u.email) not in sent]


def send(db, evidence, *, test=True):
    end = window()
    address = os.getenv("FOUNDING_POSTAL_ADDRESS","").strip()
    director = os.getenv("FOUNDING_DIRECTOR","").strip().lower()
    if (not end or os.getenv("FOUNDING_LIVE_VERIFIED") != "1" or not delivery.email_delivery_enabled()
            or not re.fullmatch(r"[^\s@]+@[^\s@]+\.[a-z]{2,}",director)
            or len(address)<12 or "@" in address or "[" in address):
        raise ValueError("Live checks, mail configuration, Director and verified postal address required")
    proof = sha256((director+render("Director",address,end)[1]+SUBJECT).encode()).hexdigest()
    test_key = CAMPAIGN+":test:"+proof
    if not test:
        prior = db.scalar(select(EmailDelivery).where(EmailDelivery.idempotency_key==test_key))
        if (not prior or prior.status!="sent" or os.getenv("FOUNDING_SEND_APPROVAL")!=proof
                or not prior.provider_message_id or not delivered(prior.provider_message_id)[0]):
            raise ValueError("Delivered Director proof and matching approval required")
    blocked = suppressions()
    now = int(datetime.now(timezone.utc).timestamp())
    targets = [None] if test else audience(db,evidence,blocked,now)
    if len(targets)>int(os.getenv("FOUNDING_INCLUDED_SENDS","0")):
        raise ValueError("Confirm existing included email capacity")
    for u in targets:
        if window()!=end:
            raise ValueError("Enrollment closed")
        if u:
            db.refresh(u)
            if (not unclaimed(db,u)
                    or not authorized(u,evidence,suppressions(),int(datetime.now(timezone.utc).timestamp()))
                    or not marketing.permits_reviewed_proof(db,u,evidence[str(u.id)])):
                continue
        email = u.email.strip().lower() if u else director
        if identity(email) in blocked or (u and email==director):
            continue
        key = CAMPAIGN+":"+identity(email) if u else test_key
        if db.scalar(select(EmailDelivery.id).where(EmailDelivery.idempotency_key==key)):
            continue
        text,html=render(u.first_name if u else "Director",address,end)
        row = delivery._create_delivery(db,to_email=email,from_email=SENDER,template_key=TEMPLATE,
            category="marketing",subject=SUBJECT,provider="postmark",status="queued",
            idempotency_key=key,context={},user_id=u.id if u else None)
        # Commit the unique claim before transmission. Never retry an ambiguous result.
        try:
            mid=delivery._send_with_postmark(api_key=delivery._provider_api_key("postmark"),
                from_value="Walnut Markets <"+SENDER+">",to_email=email,reply_to=SENDER,
                subject=SUBJECT,body_text=text,body_html=html,founding_broadcast=True)
            if not mid:
                raise ValueError("No delivery receipt")
            row.provider_message_id=mid
            row.status="sent"
            row.sent_at=datetime.now(timezone.utc)
        except Exception:
            row.status="failed"
            db.commit()
            raise
        db.commit()
    return proof if test else None


def delivered(mid, until=None):
    events=provider_get(f"messages/outbound/{mid}/details")["MessageEvents"]
    if until:
        events=[e for e in events if datetime.fromisoformat(e["ReceivedAt"]).timestamp()<until]
    return (any(e["Type"]=="Delivered" for e in events),
            any(e["Type"]=="LinkClicked" and (e.get("Details") or {}).get("Link")==LINK for e in events))
