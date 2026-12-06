"""Bounded, explicit reconciliation helpers. No scheduler or automatic hold release."""
from sqlalchemy import select
from app.services.research_credits import CreditError, orders, holds
from app.services.research_credit_checkout import process_event, is_live, session_prefix


def pending_orders(store, limit=100):
    if type(limit) is not int or not 1 <= limit <= 100:
        raise CreditError("Reconciliation report is limited to 100 orders")
    with store.engine.connect() as conn:
        return [dict(row) for row in conn.execute(select(orders).where(
            orders.c.state.in_(["created", "failed", "expired", "review"])).order_by(orders.c.order_id).limit(limit)).mappings()]


def reconcile_checkout(store, stripe, session_id, price_id):
    """Explicit operator action: retry verified fulfillment for one locally bound order."""
    if not isinstance(session_id, str) or not session_id.startswith(session_prefix(stripe)):
        raise CreditError("Invalid checkout identity for reconciliation")
    with store.engine.connect() as conn:
        order = conn.execute(select(orders).where(orders.c.session_id == session_id)).mappings().first()
        if not order:
            raise CreditError("Reconciliation requires an existing local order")
        if order["state"] == "review" or (order["payment_intent"] and conn.execute(
                select(holds).where(holds.c.payment_intent == order["payment_intent"])).first()):
            raise CreditError("Billing hold requires explicit operator resolution")
    return process_event(store, stripe, {"type": "checkout.session.completed", "livemode": is_live(stripe),
        "data": {"object": {"id": session_id}}}, price_id)
