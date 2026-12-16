"""Founding Member enrollment. Closing enrollment never changes earned discounts."""
from __future__ import annotations

import hashlib
import os
from datetime import datetime, timezone
from uuid import uuid4

from fastapi import HTTPException
from sqlalchemy import Column, Integer, String, select, or_
from sqlalchemy.exc import IntegrityError

from app.db import Base
from app.models import BillingTransaction

CAMPAIGN = "founding_1"
COUPON = "walnut_founding_50"
MONTH = {"premium": 1247, "pro": 1997}
LIST = {"premium": 2495, "pro": 3995}
LIVE = {"premium": "price_1TqGiSK3NDC6TIQpng4WqGDk", "pro": "price_1TqGKyK3NDC6TIQpU3B7tCi9"}
PRODUCTS = {"premium": "prod_UeoKoS9oQbpaqA", "pro": "prod_UeoNTY2jkbQ5z9"}


class Claim(Base):
    __tablename__ = "founding_member_claims"
    user_id = Column(Integer, primary_key=True, autoincrement=False)
    identity_hash = Column(String(64), nullable=False, unique=True)
    customer = Column(String, unique=True)
    session = Column(String, unique=True)
    subscription = Column(String, unique=True)
    attempt = Column(String, nullable=False)
    tier = Column(String, nullable=False)
    price = Column(String, nullable=False)
    expires = Column(Integer, nullable=False)
    trial_start = Column(Integer)
    trial_end = Column(Integer)
    ended = Column(Integer)
    cancel_requested = Column(Integer)


def installed():
    return os.getenv("FOUNDING_INSTALLED") == "1"


def window(now=None):
    if not installed() or os.getenv("FOUNDING_ENROLL") != "1":
        return None
    try:
        start = int(os.environ["FOUNDING_START_UTC"])
    except (KeyError, ValueError):
        return None
    now = now if now is not None else int(datetime.now(timezone.utc).timestamp())
    end = start + 30 * 86400
    if start <= now < end and os.getenv("FOUNDING_PORTAL", "").startswith("bpc_"):
        return end
    return None


def identity(email):
    local, _, domain = email.strip().casefold().partition("@")
    if domain in ("gmail.com", "googlemail.com"):
        local, domain = local.split("+")[0].replace(".", ""), "gmail.com"
    return hashlib.sha256(f"{local}@{domain}".encode()).hexdigest()


def eligible(u):
    return bool(u and u.email_verified_at and u.role == "user" and not u.deleted_at
                and not u.is_suspended and u.entitlement_tier == "free"
                and u.subscription_plan in (None, "", "free")
                and u.subscription_status in (None, "", "none", "free")
                and not u.subscription_cancel_at_period_end and not u.stripe_subscription_id
                and not u.stripe_price_id and not u.access_expires_at and not u.manual_tier_override
                and u.monthly_price_override is None and u.annual_price_override is None)


def prior(db, u):
    match = [Claim.user_id == u.id, Claim.identity_hash == identity(u.email)]
    if u.stripe_customer_id:
        match.append(Claim.customer == u.stripe_customer_id)
    return db.scalars(select(Claim).where(or_(*match))).first()


def available(db, u):
    if not eligible(u):
        return False
    row = prior(db, u)
    return not row or (row.user_id == u.id and row.identity_hash == identity(u.email)
                       and not row.subscription and row.customer == u.stripe_customer_id)


def first_payment(db, sub, invoice):
    db.flush()
    return db.scalar(select(BillingTransaction.stripe_invoice_id).where(
        BillingTransaction.stripe_subscription_id == sub, BillingTransaction.payment_status == "paid",
        BillingTransaction.total_amount > 0).order_by(BillingTransaction.charged_at, BillingTransaction.id).limit(1)) == invoice


def conflict():
    raise HTTPException(409, "This offer is unavailable or another checkout is pending. Refresh pricing or manage billing.")


def validate_catalog(get, price, tier, live):
    p = get("prices/" + price)
    coupon = get("coupons/" + COUPON, {"expand[]": "applies_to"})
    portal = get("billing_portal/configurations/" + os.environ["FOUNDING_PORTAL"])
    features = portal.get("features", {})
    cancel = features.get("subscription_cancel", {})
    products = set(coupon.get("applies_to", {}).get("products", []))
    recurring = p.get("recurring") or {}
    if not (p.get("active") and p.get("id") == price and p.get("unit_amount") == LIST[tier]
            and p.get("currency") == "usd" and recurring.get("interval") == "month"
            and recurring.get("interval_count") == 1 and p.get("product") in products
            and (not live or (price == LIVE[tier] and p["product"] == PRODUCTS[tier]
                              and products == set(PRODUCTS.values())))
            and all(x.get("livemode") is live for x in (coupon, p, portal))
            and coupon.get("id") == COUPON and coupon.get("valid")
            and coupon.get("duration") == "forever" and coupon.get("percent_off") == 50
            and not coupon.get("redeem_by") and not coupon.get("max_redemptions")
            and portal.get("active") and cancel.get("enabled") and cancel.get("mode") == "at_period_end"
            and features.get("subscription_update", {}).get("enabled") is False):
        raise HTTPException(503, "Founding Member billing is unavailable.")


def guard(db, user, requested, interval, tier, price, get, live):
    """Serialize competing plan choices before any external customer or session creation."""
    if not installed():
        if requested:
            conflict()
        return None
    db.refresh(user, with_for_update=True)
    row = prior(db, user)
    now = int(datetime.now(timezone.utc).timestamp())
    end = window(now)
    if (user.is_suspended or user.deleted_at or user.subscription_status in
            {"active", "trialing", "past_due", "incomplete", "paused", "unpaid", "checkout_completed"}
            or user.entitlement_tier in ("premium", "pro") or user.manual_tier_override in ("premium", "pro")):
        conflict()
    if requested and (interval != "monthly" or not end or not available(db, user)):
        conflict()
    if row and not row.subscription:
        if row.user_id != user.id or row.customer != user.stripe_customer_id:
            conflict()
        if row.session:
            checkout = get("checkout/sessions/" + row.session)
            if checkout.get("status") != "expired":
                if (requested and row.tier == tier and checkout.get("status") == "open"
                        and checkout.get("customer") == row.customer and checkout.get("url")):
                    return checkout
                conflict()
        elif row.expires > now:
            conflict()
    if not requested:
        if row and not row.subscription:
            # An expired checkout must not leave a reservation bound to an old customer.
            db.delete(row)
            db.flush()
        if row and row.subscription and not row.ended:
            conflict()
        if end and user.stripe_customer_id and eligible(user):
            # A simultaneous standard checkout may have committed while we waited for the lock.
            args = {"customer": user.stripe_customer_id, "limit": 1}
            if (get("checkout/sessions", {**args, "status": "open"}).get("data") != []
                    or get("subscriptions", {**args, "status": "active"}).get("data") != []
                    or get("subscriptions", {**args, "status": "trialing"}).get("data") != []):
                conflict()
        if end and interval == "monthly" and not (row and row.subscription) and eligible(user):
            raise HTTPException(409, "Refresh pricing to review your Founding Member trial before checkout.")
        return None
    validate_catalog(get, price, tier, live)
    if user.stripe_customer_id:
        customers = [get("customers/" + user.stripe_customer_id)]
    else:
        # Avoid creating a duplicate Stripe identity when the local link is missing.
        matches = get("customers", {"email": user.email, "limit": 1})
        if matches.get("data") != []:
            conflict()
        customers = []
    for customer in customers:
        cid = user.stripe_customer_id
        if (customer.get("id") != cid or customer.get("deleted") or customer.get("discount")
                or customer.get("balance") or (customer.get("email") or "").casefold() != user.email.casefold()
                or get("subscriptions", {"customer": cid, "status": "all", "limit": 1}).get("data") != []
                or get("checkout/sessions", {"customer": cid, "status": "open", "limit": 1}).get("data") != []):
            conflict()
    row = row or Claim(user_id=user.id, identity_hash=identity(user.email))
    row.attempt, row.tier, row.price = uuid4().hex, tier, price
    row.customer, row.session = user.stripe_customer_id, None
    # A checkout initiated before closing has at most 31 minutes to finish.
    row.expires = min(now + 3600, max(now + 1860, end))
    db.add(row)
    try:
        db.commit()
    except IntegrityError:
        db.rollback()
        conflict()
    return row


def create(db, row, data, post):
    db.refresh(row, with_for_update=True)
    if not window():
        conflict()
    row.customer = data["customer"]
    db.commit()
    data.update({"discounts[0][coupon]": COUPON, "payment_method_collection": "always",
                 "subscription_data[trial_period_days]": 14,
                 "subscription_data[trial_settings][end_behavior][missing_payment_method]": "cancel",
                 "adaptive_pricing[enabled]": "false", "expires_at": row.expires,
                 "metadata[campaign]": CAMPAIGN, "subscription_data[metadata][campaign]": CAMPAIGN,
                 "custom_text[submit][message]": (
                     f"No charge today. Then USD ${MONTH[row.tier]/100:.2f}/month plus applicable tax after 14 days. "
                     "Cancel before trial end to pay nothing. Cancellation ends your discount.")})
    session = post("checkout/sessions", data, idempotency_key="founding-" + row.attempt)
    if session.get("customer") != row.customer or session.get("amount_total") != 0 or not session.get("url"):
        raise HTTPException(502, "Unexpected trial checkout. Please contact support.")
    row.session = session["id"]
    db.commit()
    return session


def bind(db, obj, user):
    """Validate signed subscription ownership even after enrollment closes."""
    meta = obj.get("metadata") or {}
    if meta.get("campaign") != CAMPAIGN:
        return None
    row = db.scalar(select(Claim).where(Claim.customer == obj.get("customer")).with_for_update())
    sub = obj.get("id")
    items = (obj.get("items") or {}).get("data", [])
    if (not row or not user or user.id != row.user_id or user.stripe_customer_id != row.customer
            or user.stripe_subscription_id not in (None, sub) or row.subscription not in (None, sub)
            or not sub or len(items) != 1 or items[0]["price"]["id"] != row.price
            or items[0].get("quantity") != 1 or meta.get("tier") != row.tier
            or str(row.user_id) != meta.get("user_id") or user.manual_tier_override or user.deleted_at):
        conflict()
    if row.ended and not obj.get("ended_at"):
        return row
    row.subscription = sub
    row.trial_start = obj.get("trial_start") or row.trial_start
    row.trial_end = obj.get("trial_end") or row.trial_end
    row.ended = obj.get("ended_at") or row.ended
    pending_cancel = bool(obj.get("cancel_at_period_end") or obj.get("cancel_at"))
    row.cancel_requested = (obj.get("canceled_at") or row.cancel_requested or obj.get("cancel_at")) if pending_cancel or row.ended else None
    return row
