from test_direct_13f_worker import db, pair, stage, worker
from app.services.direct_feed_worker import DirectFeedPublication
from app.services.direct_13f_batch import select_13f_batch
from sqlalchemy import select
from datetime import datetime,timezone
import pytest

def test_snapshot_is_not_a_retriable_hold(db):
    doc=pair()[0]
    i=stage(db,doc)
    db.add(DirectFeedPublication(document_id=i,status="snapshot_holdings",report_json="{}",
        source_hash="test",metadata_hash="test",source_generation=1,publish_since="2026-10-07",
        updated_at=datetime.now(timezone.utc)))
    db.commit()
    with pytest.raises(ValueError,match="Immutable snapshot"):
        worker.publish_13f_document(db,i,identifier_documents=[],comparison_documents=[doc])
    assert db.scalar(select(DirectFeedPublication)).status=="snapshot_holdings"
    assert not select_13f_batch(db,generation=1)[0]
