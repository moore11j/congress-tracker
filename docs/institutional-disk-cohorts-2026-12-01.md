# Institutional publication memory repair

The December 1 controlled production run failed before publication with `ValueError: Complete streamed peer summaries exceed memory budget`. Scheduled run 1221 took 121.8 wall seconds and 22.3522 CPU seconds. This explains stalled publication even though all saved preparation identities, source revision tokens and parser versions were current. It is distinct from the earlier 1,200-second bulk-job timeout.

The existing spill file stores numeric summaries, but retains one metadata object per filing and quarter in Python. A mixed-quarter batch can therefore exceed its 20 MB retained-memory bound even after numeric values have spilled to disk.

The repair uses a private, disposable SQLite file for complete verified peer membership, metadata and compressed numeric summaries. It keeps the 128 MB disk ceiling and 20 MB retained-memory ceiling, with a 2 MB SQLite cache. Source identity and payload checksums cover every disk record. Nothing is reused across batches. All verified records are consumed before any canonical publication. Existing peer-value decisions, Decimal arithmetic, CUSIP case, duplicate-manager treatment, target order, missing-data holds and source receipts remain unchanged.

For PostgreSQL, a lightweight identity manifest replaces two extra complete payload reads. The middle pass still verifies every stored payload against its checksum and current source identity. Physical row-version checks bracket preparation and remain inside each filing transaction. SQLite retains its original path. Existing prepared fingerprints and parser version remain unchanged; this does not invalidate or reparse the accepted cohort.

Focused tests compare complete provenance and value decisions against the existing implementation, cover two quarters and metadata that exceeds the old memory limit, reject disk corruption, and verify cleanup after failure. Actual PostgreSQL tests cover identical preparation fingerprints, exactly one complete payload verification, corrupt payload rejection before publication, and source changes after verification. Release and actual production capacity remain pending until recorded separately.

No provider acquisition, scoring changes, history rewrite, customer sends or new spending are included.
