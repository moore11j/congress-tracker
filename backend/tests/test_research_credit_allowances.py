import json
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import select

from test_research_credit_subscriptions import store, Stripe, START, deliver, month_boundary
from app.services.research_credit_allowances import authorized_policy, grant_account_due
from app.services.research_credit_subscriptions import grant_due
from app.services.research_credits import CreditError, allowances, grants


def account(tier="premium"):
    return dict(id="u", created_at=START, email_verified_at=START, deleted_at=None,
        is_suspended=False, manual_tier_override=tier if tier != "free" else None,
        access_expires_at=None, effective_tier=tier)


def audit(tier="premium", **kw):
    return dict(id=1, target_user_id="u", admin_user_id=99, stripe_sync_status="succeeded",
        requested_state_json=json.dumps(dict(manual_tier_override=tier,price_mode="free_admin_grant")), **kw)


@pytest.mark.parametrize("tier,total", [("premium",2000),("pro",4000),("free",250)])
def test_monthly_policy_and_repeat(store, tier, total):
    a=account(tier); rows=[] if tier=="free" else [audit(tier)]
    assert grant_account_due(store,a,rows,now=START+1)["status"]=="credited"
    assert grant_account_due(store,a,rows,now=START+2)["status"]=="already_allocated"
    assert store.balance("u",now=START+1)["available"]==total
    # Skip months: missed allowances never accumulate; introductory 150 never recur.
    when=month_boundary(START,3)
    grant_account_due(store,a,rows,now=when)
    assert store.balance("u",now=when)["available"]==(100 if tier=="free" else total)


def test_role_or_tier_alone_and_failed_or_revoked_audit_are_not_authority(store):
    a=account(); a["role"]="admin"
    for rows in ([],[{**audit(),"stripe_sync_status":"failed"}],
                 [audit(),{**audit(),"id":2,"requested_state_json":'{"manual_tier_override":null}'}],
                 [{**audit(),"target_user_id":"another"}], [{**audit(),"admin_user_id":None}]):
        assert grant_account_due(store,a,rows,now=START+1)["status"]=="explicit_authority_required"
    assert store.balance("u")["available"]==0


@pytest.mark.parametrize("field,value", [("is_suspended",True),("deleted_at",START),("email_verified_at",None),
                                        ("access_expires_at",START)])
def test_ineligible_accounts_get_no_grants(store,field,value):
    a=account();a[field]=value
    assert grant_account_due(store,a,[audit()],now=START+1)["status"]!="credited"


def test_concurrent_complimentary_and_paid_never_duplicate(store,monkeypatch):
    monkeypatch.setenv("WALNUT_CREDITS_ACCOUNT_ALLOWANCES_ENABLED","1")
    stripe=Stripe()
    def race(i):
        return deliver(store,stripe) if i%2 else grant_account_due(store,account(),[audit()],now=START+1)
    with ThreadPoolExecutor(max_workers=6) as pool:list(pool.map(race,range(12)))
    assert store.balance("u",now=START+1)["available"]==2000
    with store.engine.connect() as conn:
        assert sum(conn.execute(select(allowances.c.credits)).scalars())==2000


def test_upgrade_only_difference_even_after_spending(store):
    grant_account_due(store,account(),[audit()],now=START+1)
    store.reserve("u","job",400,now=START+1);store.finish("u","job",success=True)
    grant_account_due(store,account("pro"),[{**audit("pro"),"id":2}],now=START+2)
    assert store.balance("u",now=START+2)["available"]==3600
    assert grant_account_due(store,account(),[audit()],now=START+3)["status"]=="already_allocated"


def test_canceled_verified_annual_coverage_only_to_paid_end(store,monkeypatch):
    monkeypatch.setenv("WALNUT_CREDITS_ACCOUNT_ALLOWANCES_ENABLED","1")
    stripe=Stripe("pro","year");stripe.sub["status"]="canceled"
    deliver(store,stripe)
    assert grant_due(store,"u",now=month_boundary(START,1))
    assert not grant_due(store,"u",now=month_boundary(START,12))
    assert store.balance("u",now=month_boundary(START,12))["available"]==0


def test_cancel_without_paid_coverage_or_admin_authority_does_not_grant_paid(store):
    assert grant_account_due(store,account(),[],now=START+1)["status"]=="explicit_authority_required"
    assert store.balance("u",now=START+1)["available"]==0


def test_free_expires_on_paid_transition_but_purchases_carry_forward(store,monkeypatch):
    monkeypatch.setenv("WALNUT_CREDITS_ACCOUNT_ALLOWANCES_ENABLED","1")
    grant_account_due(store,account("free"),[],now=START+1)
    with store.engine.begin() as conn:store._grant(conn,"u","topup",500,"purchased",None)
    deliver(store,Stripe())
    assert store.balance("u",now=START+1)["available"]==2500
    assert store.balance("u",now=month_boundary(START,1))["available"]==500


def test_misaligned_paid_and_complimentary_cycles_hold_for_reconciliation(store,monkeypatch):
    monkeypatch.setenv("WALNUT_CREDITS_ACCOUNT_ALLOWANCES_ENABLED","1")
    a=account();a["created_at"]=START-86400
    grant_account_due(store,a,[audit()],now=START+1)
    with pytest.raises(CreditError,match="calendars"):
        deliver(store,Stripe())
    assert store.balance("u",now=START+1)["available"]==2000


def test_billing_hold_stops_complimentary_allowance(store):
    from app.services.research_credits import wallets
    with store.engine.begin() as conn:
        store._lock(conn,"u")
        conn.execute(wallets.update().values(billing_hold=True))
    assert grant_account_due(store,account(),[audit()],now=START+1)["status"]=="billing_hold"


@pytest.mark.parametrize("tier,remaining", [("premium",1600),("pro",3600)])
def test_disabling_new_allowances_preserves_spent_credit_overlap_protection(store,monkeypatch,tier,remaining):
    monkeypatch.setenv("WALNUT_CREDITS_ACCOUNT_ALLOWANCES_ENABLED","1")
    grant_account_due(store,account(),[audit()],now=START+1)
    store.reserve("u","used",400,now=START+1);store.finish("u","used",success=True)
    monkeypatch.setenv("WALNUT_CREDITS_ACCOUNT_ALLOWANCES_ENABLED","0")
    deliver(store,Stripe(tier))
    assert store.balance("u",now=START+2)["available"]==remaining
    with store.engine.connect() as conn:
        assert sum(conn.execute(select(allowances.c.credits)).scalars())==remaining+400


def test_disabled_account_grants_still_hold_misaligned_existing_allowance(store,monkeypatch):
    a=account();a["created_at"]=START-86400
    grant_account_due(store,a,[audit()],now=START+1)
    monkeypatch.setenv("WALNUT_CREDITS_ACCOUNT_ALLOWANCES_ENABLED","0")
    with pytest.raises(CreditError,match="calendars"):
        deliver(store,Stripe())
    assert store.balance("u",now=START+1)["available"]==2000
