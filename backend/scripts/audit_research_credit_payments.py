"""Explicit read-only reconciliation for the first genuine customer purchase.

No grants, refunds, subscriptions, webhook resends, or automatic repairs.
Use --session-id for a single purchase, or inspect at most 100 local orders.
"""
import argparse
from collections import Counter
import hashlib
import json

from sqlalchemy import create_engine, select
from app.services.research_credits import grants, orders, holds, wallets, CreditError
from app.services.research_credit_live import LiveStripe, live_configuration


def audit(engine, stripe, price_id, session_id=None):
    counts=Counter(); fingerprints=[]
    with engine.connect() as conn:
        query=select(orders).where(orders.c.session_id.is_not(None)).order_by(orders.c.order_id)
        if session_id:query=query.where(orders.c.session_id==session_id)
        rows=conn.execute(query.limit(101)).mappings().all()
        if len(rows)>100:raise CreditError("Select a bounded purchase reconciliation scope")
        if session_id and not rows:raise CreditError("Session is not bound to a Walnut order")
        for order in rows:
            session=stripe.request("GET",f"checkout/sessions/{order['session_id']}",{"expand[]":"line_items.data.price"})
            fingerprints.append(hashlib.sha256(order['order_id'].encode()).hexdigest())
            if session.get("livemode") is not stripe.livemode or session.get("id")!=order['session_id']:
                counts['identity_mismatch']+=1;continue
            if session.get('payment_status')!='paid':
                counts['unpaid']+=1
                if order['state']=='paid':counts['ledger_paid_but_stripe_unpaid']+=1
                continue
            lines=session.get('line_items',{})
            expected=order['amount_cents']//2
            line=(lines.get('data') or [{}])[0]
            price=line.get('price',{})
            if (session.get('mode')!='payment' or session.get('currency')!='usd'
                or session.get('amount_total')!=order['amount_cents']
                or session.get('client_reference_id')!=order['user_id']
                or session.get('metadata',{}).get('walnut_order')!=order['order_id']
                or lines.get('has_more') or len(lines.get('data',[]))!=1
                or price.get('id')!=price_id or line.get('quantity')!=expected):
                counts['payment_contract_mismatch']+=1;continue
            grant=conn.execute(select(grants).where(grants.c.source=='checkout:'+order['session_id'])).mappings().first()
            pi=session.get('payment_intent')
            payment_hold=conn.execute(select(holds.c.event_id).where(holds.c.payment_intent==pi)).first()
            wallet=conn.execute(select(wallets).where(wallets.c.user_id==order['user_id'])).mappings().first()
            if payment_hold:
                counts['held_for_review']+=1
                if order['state']!='review' or not wallet or not wallet['billing_hold']:
                    counts['unprotected_payment_hold']+=1
            elif not grant:
                counts['paid_missing_credits']+=1
            elif (grant['user_id']!=order['user_id'] or grant['total']!=expected
                  or grant['kind']!='purchased' or grant['expires_at'] is not None
                  or order['state']!='paid' or order['payment_intent']!=pi):
                counts['ledger_mismatch']+=1
            else:counts['matched']+=1
    return {'mode':'read_only','orders_checked':len(rows),'outcomes':dict(counts),'production_writes':0,
            'scope_sha256':hashlib.sha256(''.join(sorted(fingerprints)).encode()).hexdigest()}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('--session-id');args=parser.parse_args()
    cfg=live_configuration()
    engine=create_engine(cfg.database_url,hide_parameters=True,connect_args={
        'connect_timeout':5,'options':'-cdefault_transaction_read_only=on -cstatement_timeout=5000'})
    try:print(json.dumps(audit(engine,LiveStripe(cfg),cfg.credit_price,args.session_id),sort_keys=True))
    finally:engine.dispose()


if __name__=='__main__':
    try:main()
    except Exception as exc:
        print(json.dumps({'status':'audit_failed','error_type':type(exc).__name__,'production_writes':0}))
        raise SystemExit(1) from None
