import time
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from fastapi import HTTPException, Response
from pydantic import ValidationError
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.auth import sign_session_payload, verify_session_token
from app.db import Base
from app.entitlements import seed_feature_gates, seed_plan_prices
from app.models import UserAccount
from app.routers import accounts as a
from app.services import founding_mail as mail, marketing_consent as m


@pytest.fixture
def db(monkeypatch):
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv("EMAIL_DELIVERY_ENABLED", "false")
    monkeypatch.setenv("MARKETING_CONSENT_INSTALLED", "1")
    monkeypatch.setenv("MARKETING_OPT_IN_ENABLED", "1")
    monkeypatch.setenv("MARKETING_POSTAL_ADDRESS", "PO Box 123, Test City, BC, Canada")
    monkeypatch.setattr(a, "_send_verification_email", lambda *args: None)
    monkeypatch.setattr(a, "_send_welcome_email", lambda *args: None)
    monkeypatch.setattr(mail.delivery, "_send_with_postmark", lambda **kw: pytest.fail("mail sent"))
    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        seed_plan_prices(session)
        seed_feature_gates(session)
        yield session
    engine.dispose()


def signup(db, version=None):
    result = a.register(a.RegisterPayload(email="reader@walnutmarkets.com", password="ValidPass123!",
                                          marketing_notice=version), Response(), db)
    return db.get(UserAccount, result["user"]["id"])


def request(user):
    return a._request_from_token(sign_session_payload({"uid": user.id}))


def save(db, user, enabled, revision=0, version=None):
    payload = a.MarketingPreferencePayload(account_id=user.id, opted_in=enabled, revision=revision, version=version)
    return a.update_marketing_preference(payload, request(user), Response(), db)


@pytest.mark.parametrize("address", ["", "  ", "[ADDRESS NOT SET]", "support@walnutmarkets.com", "PO Box TBD"])
def test_no_address_no_collection(db, monkeypatch, address):
    version = m.notice()["version"]
    monkeypatch.setenv("MARKETING_POSTAL_ADDRESS", address)
    assert a.marketing_notice(Response())["notice"] is None
    user = signup(db, version)
    user.email_verified_at = datetime.now(timezone.utc)
    db.commit()
    with pytest.raises(HTTPException) as error:
        save(db, user, True, version=version)
    assert error.value.status_code == 409
    assert m.latest(db, user) is None


def test_disabled_and_stale_disclosures_cannot_enroll(db, monkeypatch):
    version = m.notice()["version"]
    monkeypatch.setenv("MARKETING_POSTAL_ADDRESS", "PO Box 999, Test City, BC, Canada")
    user = signup(db, version)
    assert m.latest(db, user) is None
    monkeypatch.delenv("MARKETING_OPT_IN_ENABLED")
    assert m.notice() is None
    monkeypatch.delenv("MARKETING_CONSENT_INSTALLED")
    assert not m.permits_reviewed_proof(db, user, {})
    assert not m.preference(db, user)["opted_in"]


def test_registration_receipt_is_exact_and_verification_is_separate(db):
    n = m.notice()
    assert "unsubscribe" in n["details"] and "PO Box 123" in n["details"]
    user = signup(db, n["version"])
    row = m.latest(db, user)
    assert row.source == "registration" and row.recorded_at
    assert row.email_sha256 == m.digest(user.email) and user.email not in row.disclosure
    assert row.disclosure == n["label"] + "\n" + n["details"]
    assert row.notice_sha256 == m.digest(row.disclosure) and row.opted_in
    assert not m.preference(db, user)["verified"]
    proof = {"receipt": f"marketing-choice:{row.id}", "basis": "express"}
    assert not m.permits_reviewed_proof(db, user, proof)
    token = a._issue_email_verification(db, user)
    db.commit()
    a.verify_email(token=token, db=db)
    assert m.permits_reviewed_proof(db, user, proof)
    assert save(db, user, True, row.id, n["version"])["revision"] == row.id
    assert len(db.scalars(select(m.MarketingChoice)).all()) == 1


def test_default_off_and_verified_settings_only(db):
    user = signup(db)
    initial = a.marketing_preference(request(user), Response(), db)
    assert not initial["opted_in"] and initial["revision"] == 0
    with pytest.raises(HTTPException) as error:
        save(db, user, True, version=m.notice()["version"])
    assert error.value.status_code == 403
    with pytest.raises(ValidationError):
        a.MarketingPreferencePayload(account_id=user.id, opted_in="true", revision=0)
    wrong = a.MarketingPreferencePayload(account_id=user.id + 1, opted_in=False, revision=0)
    with pytest.raises(HTTPException) as mismatch:
        a.update_marketing_preference(wrong, request(user), Response(), db)
    assert mismatch.value.status_code == 409
    with pytest.raises(HTTPException):
        a.marketing_preference(a._request_from_token("bad"), Response(), db)
    assert m.latest(db, user) is None


def test_withdrawal_blocks_stale_proof_and_preserves_alerts(db, monkeypatch):
    user = signup(db)
    user.email_verified_at = datetime.now(timezone.utc)
    user.email_notifications_enabled = True
    user.watchlist_activity_notifications = False
    db.commit()
    n = m.notice()
    result = save(db, user, True, version=n["version"])
    rev = result["revision"]
    now = int(time.time())
    proof = dict(receipt=f"marketing-choice:{rev}", basis="express", deliverable=True, withdrawn=False,
                 email_sha256=m.digest(user.email), verified_at=now, valid_until=now+500)
    evidence = {str(user.id): proof}
    assert mail.audience(db, {}, set(), now) == []
    assert mail.audience(db, evidence, set(), now) == [user]
    assert mail.audience(db, evidence, {mail.identity(user.email)}, now) == []
    monkeypatch.delenv("MARKETING_POSTAL_ADDRESS")
    withdrawn = save(db, user, False, rev)
    assert not withdrawn["opted_in"] and withdrawn["revision"] > rev
    assert save(db, user, False, rev)["revision"] == withdrawn["revision"]
    assert mail.audience(db, evidence, set(), now) == []
    assert not m.permits_reviewed_proof(db, user, {"basis": "reviewed_implied"})
    assert user.email_notifications_enabled and not user.watchlist_activity_notifications
    monkeypatch.setenv("MARKETING_POSTAL_ADDRESS", "PO Box 123, Test City, BC, Canada")
    with pytest.raises(HTTPException):
        save(db, user, True, rev, n["version"])
    save(db, user, True, withdrawn["revision"], n["version"])
    assert mail.audience(db, evidence, set(), now) == []
    m.record(db, user, enabled=False, source="deletion")
    assert not m.latest(db, user).opted_in
    user.email = "other@walnutmarkets.com"
    assert m.latest(db, user) is None


def test_business_relationship_requires_review_and_allows_opt_out_without_opt_in(db, monkeypatch):
    user = signup(db)
    user.email_verified_at = datetime.now(timezone.utc)
    db.commit()
    now = int(time.time())
    assert user.email_notifications_enabled
    assert not mail.audience(db, {}, set(), now)
    proof = dict(basis="reviewed_implied", deliverable=True, withdrawn=False,
                 email_sha256=m.digest(user.email), verified_at=now, valid_until=now+500)
    evidence = {str(user.id): proof}
    assert not mail.audience(db, evidence, set(), now)
    proof["receipt"] = "synthetic-contract-review-001"
    assert mail.audience(db, evidence, set(), now) == [user]
    assert not mail.audience(db, evidence, set(), now+500)
    assert not mail.audience(db, evidence, {mail.identity(user.email)}, now)
    monkeypatch.delenv("MARKETING_OPT_IN_ENABLED")
    initial = m.preference(db, user)
    assert initial["can_opt_out"] and not initial["notice"] and not initial["opted_in"]
    result = save(db, user, False)
    assert not result["can_opt_out"] and not result["opted_in"] and result["revision"] > 0
    assert not mail.audience(db, evidence, set(), now)
    assert user.email_notifications_enabled


def test_google_signed_state_only_for_new_registration(db, monkeypatch):
    monkeypatch.setenv("GOOGLE_CLIENT_ID", "g-client")
    monkeypatch.setenv("GOOGLE_CLIENT_SECRET", "test-only")
    monkeypatch.setattr(a.requests, "post", lambda *a, **kw: SimpleNamespace(
        status_code=200, json=lambda: {"id_token": "fixture"}))
    monkeypatch.setattr(a, "_decode_jwt_payload", lambda token: dict(
        iss="accounts.google.com", aud="g-client", email="google@example.com",
        email_verified=True, sub="g-test", exp=int(time.time())+100))
    assert "marketing_notice" not in verify_session_token(a.google_auth_start("/", db)["state"])
    payload = a.GoogleRegistrationPayload(return_to="/pricing", marketing_notice=m.notice()["version"])
    def callback():
        state = a.google_registration(payload, db)["state"]
        assert verify_session_token(state)["marketing_notice"] == m.notice()["version"]
        return a.google_auth_callback(a.GoogleCallbackPayload(code="test", state=state), Response(), db)
    result = callback()
    assert result["is_new_user"] and result["return_to"] == "/pricing"
    user = db.get(UserAccount, result["user"]["id"])
    assert m.latest(db, user).source == "google"
    save(db, user, False)
    assert not callback()["is_new_user"] and not m.latest(db, user).opted_in
