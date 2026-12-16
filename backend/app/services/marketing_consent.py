"""Auditable, optional marketing choices. No delivery or notification preference changes."""
from __future__ import annotations

import hashlib
import os
from datetime import datetime, timezone

from fastapi import HTTPException
from sqlalchemy import Boolean, Column, DateTime, Index, Integer, String, Text, select

from app.db import Base


class MarketingChoice(Base):
    __tablename__ = "marketing_email_choices"
    __table_args__ = (Index("ix_marketing_choices_user_id_id", "user_id", "id"),)

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, nullable=False)
    email_sha256 = Column(String(64), nullable=False)
    opted_in = Column(Boolean, nullable=False)
    source = Column(String(32), nullable=False)
    notice_sha256 = Column(String(64))
    disclosure = Column(Text)
    recorded_at = Column(DateTime(timezone=True), nullable=False)


def digest(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def installed():
    return os.getenv("MARKETING_CONSENT_INSTALLED") == "1"


def notice():
    address = " ".join(os.getenv("MARKETING_POSTAL_ADDRESS", "").split())
    if (not installed() or os.getenv("MARKETING_OPT_IN_ENABLED") != "1"
            or not 12 <= len(address) <= 320 or any(c in address for c in "@[]<>")
            or not any(c.isdigit() for c in address)):
        return None
    label = "Email me Walnut Markets offers and product updates (optional)"
    details = ("You can unsubscribe at any time in Account Settings or through any marketing email. "
               f"Walnut Intelligence Inc. · {address} · support@walnutmarkets.com")
    return {"label": label, "details": details, "version": digest(label + "\n" + details)}


def latest(db, user):
    return db.scalar(select(MarketingChoice).where(
        MarketingChoice.user_id == user.id,
        MarketingChoice.email_sha256 == digest(user.email.strip().lower()),
    ).order_by(MarketingChoice.id.desc()).limit(1))


def preference(db, user):
    row = latest(db, user) if installed() else None
    return {"account_id": user.id, "notice": notice(), "opted_in": bool(row and row.opted_in),
            "can_opt_out": installed() and (row is None or bool(row.opted_in)),
            "verified": bool(user.email_verified_at), "revision": row.id if row else 0}


def record(db, user, *, enabled, source, version=None, revision=None):
    """Caller commits with account mutation. Never infer a grant from a missing field."""
    if not installed():
        raise HTTPException(409, "Marketing preferences are unavailable.")
    if source in {"settings", "deletion"}:
        if source == "deletion":
            db.flush()  # Preserve any subscription cancellation staged by the caller.
        db.refresh(user, with_for_update=True)
        if user.deleted_at or user.is_suspended:
            raise HTTPException(403, "Account unavailable.")
    row = latest(db, user)
    if source == "settings" and enabled and not user.email_verified_at:
        raise HTTPException(403, "Verify your email address before opting in.")
    current = notice() if enabled else None
    if enabled and (not current or current["version"] != version):
        raise HTTPException(409, "The marketing notice changed. Reload and review it again.")
    if enabled and revision is not None and revision != (row.id if row else 0):
        raise HTTPException(409, "Your preference changed. Refresh this page before opting in.")
    if row and row.opted_in == enabled:
        return
    if not row and not enabled and source == "deletion":
        return
    db.add(MarketingChoice(
        user_id=user.id, email_sha256=digest(user.email.strip().lower()), opted_in=enabled,
        source=source, notice_sha256=version if enabled else None,
        disclosure=current["label"] + "\n" + current["details"] if current else None,
        recorded_at=datetime.now(timezone.utc),
    ))
    db.flush()


def signup(db, user, version, source):
    # A stale tab must never block account creation or silently grant a different notice.
    current = notice()
    if version and current and current["version"] == version:
        record(db, user, enabled=True, source=source, version=version)


def permits_reviewed_proof(db, user, proof):
    """An external evidence file must never override a newer withdrawal."""
    if not installed():
        return False
    row = latest(db, user)
    if not row:
        return True  # Existing, independently reviewed evidence is checked by founding_mail.
    return bool(row.opted_in and user.email_verified_at
                and proof.get("basis") == "express" and proof.get("receipt") == f"marketing-choice:{row.id}")
