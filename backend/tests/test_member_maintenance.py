import json
from datetime import date, datetime, timezone

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.models import Member, SeoEntitySnapshot, Transaction
from app.services.seo_snapshots import maintain_members, list_seo_snapshot_batch_candidates
from app.services.seo_snapshots import normalize_snapshot_key


@pytest.fixture
def inventory():
    engine = create_engine("sqlite://")
    for model in (Member, Transaction, SeoEntitySnapshot):
        model.__table__.create(engine)
    with Session(engine) as db:
        for i in range(1, 16):
            db.add(Member(id=i, first_name="Test", last_name=str(i), chamber="house", bioguide_id=f"T{i}"))
            db.add(Transaction(id=i, member_id=i, filing_id=i, owner_type="self", transaction_type="buy",
                               report_date=date(2025, 4, i), description=f"Item {i}"))
            db.add(SeoEntitySnapshot(id=i, entity_type="member", entity_key=f"test-{i}", canonical_path=f"/member/test-{i}",
                                     title="Original", meta_description="Original", indexable=True,
                                     generated_at=datetime(2024, 1, 1, tzinfo=timezone.utc),
                                     payload_json=json.dumps({"member_name": f"Test {i}", "bioguide_id": f"T{i}"})))
        db.commit()
        yield db
    engine.dispose()


def test_member_maintenance_rediscovers_legacy_keys_without_expansion(inventory):
    db = inventory
    assert normalize_snapshot_key("member", "TEST_15") == "TEST_15"
    assert not list_seo_snapshot_batch_candidates(db, "member", limit=250, include_existing=False)
    assert maintain_members(db, 1, True) == ["test-15"]
    assert not db.dirty and db.get(SeoEntitySnapshot, 15).title == "Original"
    assert maintain_members(db, 1, False) == ["test-15"]
    db.rollback()
    assert db.get(SeoEntitySnapshot, 15).title == "Original"
    assert len(maintain_members(db, 250, False)) == 12
    db.commit()
    assert maintain_members(db, 250, False) == ["test-3", "test-2", "test-1"]
    db.commit()
    assert maintain_members(db, 250, False) == []
    rows = db.scalars(select(SeoEntitySnapshot)).all()
    assert len(rows) == 15
    for r in rows:
        assert r.entity_key == f"test-{r.id}" and r.canonical_path == f"/member/test-{r.id}"
        assert json.loads(r.payload_json)["recent_activity"][0]["description"] == f"Item {r.id}"


def test_member_maintenance_rejects_mismatched_missing_hidden_and_ambiguous(inventory):
    db = inventory
    db.get(SeoEntitySnapshot, 15).indexable = False
    db.get(SeoEntitySnapshot, 14).payload_json = "broken"
    db.get(SeoEntitySnapshot, 13).payload_json = db.get(SeoEntitySnapshot, 12).payload_json
    db.get(Member, 11).last_name = "Different"
    db.delete(db.get(Transaction, 10))
    db.get(SeoEntitySnapshot, 9).data_as_of = datetime(2025, 4, 9, tzinfo=timezone.utc)
    db.commit()
    assert maintain_members(db, 1, False) == ["test-8"]
    with pytest.raises(ValueError):
        maintain_members(db, 0, False)


def test_member_job_uses_maintenance_only_for_existing_batch(inventory, monkeypatch):
    from app.jobs import refresh_seo_snapshots as job
    monkeypatch.setattr(job, "SessionLocal", lambda: inventory)
    monkeypatch.setattr("sys.argv", ["job", "--entity-type", "member", "--batch", "--include-existing", "--limit", "1"])
    assert job.main() == 0
    assert inventory.get(SeoEntitySnapshot, 15).title.startswith("Test 15")
    assert inventory.get(SeoEntitySnapshot, 14).title == "Original"
