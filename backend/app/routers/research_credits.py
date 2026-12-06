"""Opt-in billing routes. Live fulfillment and public checkout have separate gates."""
from functools import lru_cache
import os
from uuid import UUID

from starlette.concurrency import run_in_threadpool
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, StrictInt
from sqlalchemy import create_engine, select
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError
from sqlalchemy.orm import Session

from app.auth import current_user
from app.db import get_db
from app.models import UserAccount, AdminBillingOverrideAuditLog
from app.rate_limit import RateLimitRule, rate_limiter
from app.services.research_credits import CreditError, CreditStore, MONTHLY_ALLOWANCE, TASK_PRICES, orders
from app.services.research_credit_subscriptions import grant_due, process_subscription_event
from app.services.research_credit_checkout import (SandboxStripe, create_checkout,
    process_event, sandbox_configuration, verify_signature, is_live)
from app.services.research_credit_live import LiveStripe, live_configuration

router = APIRouter(prefix="/research-credits", tags=["research-credits"])


def isolated_database_url():
    if os.getenv("APP_ENV") not in {"test", "local", "sandbox"}:
        raise CreditError("Credit billing requires an isolated sandbox backend")
    values = [os.getenv("DATABASE_URL", ""), os.getenv("WALNUT_CREDITS_DATABASE_URL", "")]
    for value in values:
        if not value:
            raise CreditError("Explicit sandbox databases are required")
        try:
            url = make_url(value)
        except ArgumentError as exc:
            raise CreditError("Invalid sandbox database URL") from exc
        if url.get_backend_name() not in {"sqlite", "postgresql"}:
            raise CreditError("Unsupported sandbox database")
        name = url.database or ""
        if not (name.endswith(".sandbox.db") or name.endswith("_sandbox")):
            raise CreditError("Both account and credit databases must be named sandbox databases")
    if make_url(values[0]) == make_url(values[1]):
        raise CreditError("Credit sandbox must use its separate ledger database")
    return values[1]


@lru_cache(maxsize=1)
def credit_store(url):
    engine = create_engine(url, hide_parameters=True,
        connect_args={"check_same_thread": False, "timeout": 30} if url.startswith("sqlite:") else {})
    return CreditStore(engine)


def configured():
    if os.getenv("WALNUT_CREDITS_LIVE_ENABLED") == "1":
        config = live_configuration()
        return credit_store(config.database_url), LiveStripe(config), config.origin, config.credit_price
    key, origin, price = sandbox_configuration()
    store = credit_store(isolated_database_url())
    return store, SandboxStripe(key), origin, price


def verified_user(db, request):
    user = current_user(db, request, required=True)
    if user.email_verified_at is None:
        raise HTTPException(status_code=403, detail="Verify your account email first")
    return user


def customer_owner(db, customer_id):
    # Existing subscription checkout binds this ID server-side before redirect.
    user = db.execute(select(UserAccount).where(UserAccount.stripe_customer_id == customer_id,
        UserAccount.email_verified_at.is_not(None), UserAccount.deleted_at.is_(None),
        UserAccount.is_suspended.is_(False))).scalar_one_or_none()
    return str(user.id) if user else None


class CheckoutInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    amount_cents: StrictInt = Field(ge=500, le=100000)
    request_id: UUID


@router.get("/balance")
def balance(request: Request, db: Session = Depends(get_db)):
    try:
        store, stripe, _, _ = configured()
    except (CreditError, ValueError) as exc:
        raise HTTPException(status_code=503, detail="Credit billing is not configured") from exc
    user = verified_user(db, request)
    grant_due(store, str(user.id))
    from app.services.research_credit_allowances import enabled, grant_account_due
    if enabled():
        from app.entitlements import effective_user_tier
        fields = ("id", "created_at", "email_verified_at", "deleted_at", "is_suspended",
                  "manual_tier_override", "access_expires_at")
        account = {key: getattr(user, key) for key in fields}
        account["effective_tier"] = effective_user_tier(user)
        rows = db.execute(select(AdminBillingOverrideAuditLog).where(
            AdminBillingOverrideAuditLog.target_user_id == user.id).order_by(
            AdminBillingOverrideAuditLog.id.desc())).scalars().all()
        audits = [{key: getattr(row, key) for key in ("id", "target_user_id", "admin_user_id",
            "stripe_sync_status", "requested_state_json")} for row in rows]
        try:
            grant_account_due(store, account, audits)
        except CreditError:
            # An unresolved allowance calendar must not hide purchased balances.
            # The audit dry run/reconciler reports the hold before initialization.
            pass
    return {**store.balance(str(user.id)), "sandbox": not is_live(stripe),
            "checkout_enabled": not is_live(stripe) or stripe.configuration.checkout_enabled,
            "allowances": MONTHLY_ALLOWANCE, "task_prices": TASK_PRICES}


class ConfirmInput(BaseModel):
    model_config = ConfigDict(extra="forbid")
    session_id: str = Field(pattern=r"^cs_(?:test|live)_[A-Za-z0-9_]+$", max_length=180)


@router.post("/confirm")
def confirm(payload: ConfirmInput, request: Request, db: Session = Depends(get_db)):
    try:
        store, stripe, origin, price = configured()
    except (CreditError, ValueError) as exc:
        raise HTTPException(status_code=503, detail="Credit billing is not configured") from exc
    if request.headers.get("origin") != origin:
        raise HTTPException(status_code=403, detail="Untrusted checkout origin")
    user = verified_user(db, request)
    rate_limiter.check([RateLimitRule("research_credit_confirm", 30, 60, str(user.id))],
                       endpoint_group="research_credit_confirm")
    with store.engine.connect() as conn:
        owner = conn.execute(select(orders.c.user_id).where(orders.c.session_id == payload.session_id)).scalar_one_or_none()
    if owner != str(user.id):
        raise HTTPException(status_code=404, detail="Checkout not found")
    try:
        result = process_event(store, stripe, {"livemode": is_live(stripe), "type": "checkout.session.completed",
            "data": {"object": {"id": payload.session_id}}}, price)
        if result.get("status") == "unpaid":
            with store.engine.connect() as conn:
                state = conn.execute(select(orders.c.state).where(orders.c.session_id == payload.session_id)).scalar_one()
            if state in {"failed", "expired"}:
                result = {"status": state}
        return {**result, "balance": store.balance(str(user.id)), "sandbox": not is_live(stripe)}
    except CreditError as exc:
        raise HTTPException(status_code=409, detail="Payment is not yet confirmed; your balance has not changed") from exc


@router.post("/checkout")
def checkout(payload: CheckoutInput, request: Request, db: Session = Depends(get_db)):
    try:
        store, stripe, origin, price = configured()
    except (CreditError, ValueError) as exc:
        raise HTTPException(status_code=503, detail="Credit billing is not configured") from exc
    if request.headers.get("origin") != origin:
        raise HTTPException(status_code=403, detail="Untrusted checkout origin")
    user = verified_user(db, request)
    if is_live(stripe) and not stripe.configuration.checkout_enabled:
        raise HTTPException(status_code=503, detail="Public credit purchases remain disabled")
    # Account-bound idempotency; neither amount nor recipient is read from URL returns.
    rate_limiter.check([RateLimitRule("research_credit_checkout", 10, 60, str(user.id))],
                       endpoint_group="research_credit_checkout")
    order_id = f"{user.id}:{payload.request_id}"
    try:
        return create_checkout(store, stripe, str(user.id), order_id, payload.amount_cents, origin, price)
    except CreditError as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc


@router.post("/stripe-webhook")
async def webhook(request: Request, db: Session = Depends(get_db)):
    try:
        store, stripe, _, price = configured()
    except (CreditError, ValueError) as exc:
        raise HTTPException(status_code=503, detail="Credit billing is not configured") from exc
    payload = bytearray()
    async for chunk in request.stream():
        payload.extend(chunk)
        if len(payload) > 256000:
            raise HTTPException(status_code=413, detail="Webhook too large")
    try:
        event = verify_signature(bytes(payload), request.headers.get("stripe-signature", ""),
            stripe.configuration.webhook_secret if is_live(stripe) else os.getenv("WALNUT_STRIPE_SANDBOX_WEBHOOK_SECRET", ""),
            livemode=is_live(stripe))
    except CreditError as exc:
        raise HTTPException(status_code=400, detail="Invalid billing webhook") from exc
    # Processing failures must return non-2xx so Stripe can retry after reconciliation.
    try:
        if is_live(stripe):
            event = await run_in_threadpool(stripe.verify_event, event)
        resolver = lambda customer: customer_owner(db, customer)
        if str(event.get("type", "")).startswith(("invoice.", "customer.subscription.")):
            return await run_in_threadpool(process_subscription_event, store, stripe, event, resolver)
        return await run_in_threadpool(process_event, store, stripe, event, price, resolve_customer=resolver)
    except CreditError as exc:
        raise HTTPException(status_code=409, detail="Credit payment needs reconciliation") from exc
