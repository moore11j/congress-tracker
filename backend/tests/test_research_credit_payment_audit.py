import importlib.util
from pathlib import Path

import pytest
from sqlalchemy import select
from test_research_credit_sandbox import store,Stripe
from app.services.research_credits import wallets

spec=importlib.util.spec_from_file_location("credit_payment_audit",Path(__file__).parents[1]/"scripts/audit_research_credit_payments.py")
module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)


@pytest.mark.parametrize("scenario,expected",[("missing","paid_missing_credits"),("matched","matched"),
    ("refund","held_for_review"),("wrong_owner","payment_contract_mismatch")])
def test_payment_audit_detects_fulfillment_and_hold_gaps_without_writes(store,scenario,expected):
    stripe=Stripe();stripe.livemode=False;stripe.session["client_reference_id"]="u"
    store.create_order("u","o",500);store.bind_session("u","o","cs_test_1")
    if scenario!="missing":store.fulfill("o","cs_test_1","pi_1",500)
    if scenario=="refund":store.hold_payment("evt_refund","pi_1","charge.refunded")
    if scenario=="wrong_owner":stripe.session["client_reference_id"]="another"
    with store.engine.connect() as c:before=list(c.execute(select(wallets)))
    result=module.audit(store.engine,stripe,"price_credit")
    assert result["outcomes"]=={expected:1}
    assert result["production_writes"]==0
    with store.engine.connect() as c:assert list(c.execute(select(wallets)))==before
