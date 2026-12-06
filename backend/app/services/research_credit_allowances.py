"""Explicit administrative/free allowances. No invoice fabrication or account edits.

The activation flag is independent of paid checkout. Callers resolve authorization
from the account database; browser input is never an entitlement authority.
"""
import hashlib
import json
import os
from datetime import datetime, timezone

from sqlalchemy import select, update

from app.services.research_credits import (
    CreditError, MONTHLY_ALLOWANCE, allowances, coverage, grants, now_seconds,
)


def enabled():
    return os.getenv("WALNUT_CREDITS_ACCOUNT_ALLOWANCES_ENABLED") == "1"


def timestamp(value):
    if isinstance(value, datetime):
        return int(value.replace(tzinfo=value.tzinfo or timezone.utc).timestamp())
    return value if type(value) is int else None


def current_cycle(anchor, now):
    from app.services.research_credit_subscriptions import month_boundary
    if type(anchor) is not int or not 0 < anchor <= now:
        raise CreditError("Invalid account creation date")
    a, n = datetime.fromtimestamp(anchor, timezone.utc), datetime.fromtimestamp(now, timezone.utc)
    offset = (n.year-a.year)*12+n.month-a.month
    if month_boundary(anchor, offset) > now:
        offset -= 1
    return month_boundary(anchor, offset), month_boundary(anchor, offset+1)


def authorized_policy(account, audits, *, now):
    """Pure decision using server-read account and admin audit snapshots."""
    if account.get("deleted_at") or account.get("is_suspended") or not account.get("email_verified_at"):
        return {"status": "ineligible_account"}
    expiry = timestamp(account.get("access_expires_at"))
    if expiry is not None and expiry <= now and account.get("manual_tier_override") in {"premium", "pro"}:
        return {"status": "expired_entitlement"}
    relevant = []
    for audit in audits:
        if str(audit.get("target_user_id")) != str(account["id"]) or audit.get("stripe_sync_status") != "succeeded":
            continue
        state = json.loads(audit.get("requested_state_json") or "{}")
        if "manual_tier_override" in state:
            relevant.append((audit, state))
    relevant.sort(key=lambda pair: pair[0]["id"], reverse=True)
    if relevant:
        audit, state = relevant[0]
        tier = state.get("manual_tier_override")
        if (audit.get("admin_user_id") is not None and tier in {"premium", "pro"}
                and state.get("price_mode") == "free_admin_grant"
                and account.get("manual_tier_override") == tier):
            proof = hashlib.sha256(json.dumps({"audit_id": audit["id"], "actor": audit["admin_user_id"],
                "user": str(account["id"]), "state": state}, sort_keys=True, default=str).encode()).hexdigest()
            return {"status": "eligible", "kind": "complimentary", "tier": tier,
                    "authority": f"admin_audit:{audit['id']}:{proof}"}
    # A paid-looking account with no verified authority is held, never silently
    # downgraded or granted a fresh Free welcome allowance on cancellation.
    if account.get("effective_tier") == "free" and account.get("manual_tier_override") not in {"premium", "pro"}:
        return {"status": "eligible", "kind": "free", "tier": "free", "authority": "account_creation"}
    return {"status": "explicit_authority_required"}


def allocate(conn, store, user_id, source, tier, start, end, authority, kind, now):
    """Wallet lock must already be held. Record zero deltas for idempotency."""
    old = conn.execute(select(allowances).where(allowances.c.source == source)).mappings().first()
    if old:
        if old["user_id"] != user_id or old["tier"] != tier or old["period_start"] != start or old["period_end"] != end:
            raise CreditError("Allowance identity conflict")
        return False
    rows = conn.execute(select(allowances).where(allowances.c.user_id == user_id,
        allowances.c.period_start < end, allowances.c.period_end > start)).mappings().all()
    paid_rows = [r for r in rows if r["kind"] != "free"]
    if kind == "free" and paid_rows:
        return False
    relevant = rows if kind == "free" else paid_rows
    if any(r["period_start"] != start or r["period_end"] != end for r in relevant):
        raise CreditError("Overlapping allowance calendars need reconciliation")
    # Existing deployments may have grants predating allocation audit records.
    audited = {r["source"] for r in rows}
    legacy = conn.execute(select(grants).where(grants.c.user_id == user_id,
        grants.c.kind == "monthly", grants.c.expires_at > now)).mappings().all()
    legacy = [r for r in legacy if r["source"] not in audited
              and (kind == "free" or r["source"].startswith("paid:"))]
    if any(r["expires_at"] != end for r in legacy):
        raise CreditError("Existing monthly allowance needs reconciliation")
    target = MONTHLY_ALLOWANCE[tier]
    if kind == "free" and authority == "account_creation:first_month":
        target = 250
    credits = max(0, target-sum(r["credits"] for r in relevant)-sum(r["total"] for r in legacy))
    conn.execute(allowances.insert().values(source=source, user_id=user_id, tier=tier,
        kind=kind, authority=authority, period_start=start, period_end=end,
        credits=credits, created_at=now))
    if credits:
        store._grant(conn, user_id, source, credits, "monthly", end)
    if kind != "free":
        free_sources = [r["source"] for r in rows if r["kind"] == "free"]
        conn.execute(update(grants).where(grants.c.user_id == user_id, grants.c.kind == "monthly",
            grants.c.expires_at > now, (grants.c.source.in_(free_sources)
            | grants.c.source.startswith("monthly:") | grants.c.source.startswith("welcome:"))).values(expires_at=now))
    return bool(credits)


def grant_account_due(store, account, audits, *, now=None):
    """Internal entry point; activation is enforced by the authenticated route."""
    now = now_seconds() if now is None else now
    policy = authorized_policy(account, audits, now=now)
    if policy["status"] != "eligible":
        return policy
    user_id = str(account["id"])
    start, end = current_cycle(timestamp(account.get("created_at")), now)
    authority = policy["authority"]
    if policy["kind"] == "free" and start == timestamp(account["created_at"]):
        authority += ":first_month"
    source = f"allowance:{user_id}:{start}:{policy['tier']}"
    # Foreground balance polling must not write to the wallet every two seconds.
    with store.engine.connect() as conn:
        if conn.execute(select(allowances.c.source).where(allowances.c.source == source)).first():
            return {"status": "already_allocated", "tier": policy["tier"]}
    with store.engine.begin() as conn:
        wallet = store._lock(conn, user_id)
        if wallet["billing_hold"]:
            return {"status": "billing_hold"}
        # Verified paid coverage wins, even if the current subscription was
        # canceled after payment. No administrator entitlement creates invoices.
        paid = conn.execute(select(coverage.c.invoice_id).where(coverage.c.user_id == user_id,
            coverage.c.period_start <= now, coverage.c.period_end > now)).first()
        if paid:
            return {"status": "verified_paid_coverage"}
        added = allocate(conn, store, user_id, source, policy["tier"], start, end, authority, policy["kind"], now)
    return {"status": "credited" if added else "already_allocated", "tier": policy["tier"]}
