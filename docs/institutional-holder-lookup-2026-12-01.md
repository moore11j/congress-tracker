# Institutional holder lookup, December 1

The first production drain exposed another avoidable cost: for each new filing, the holder-quarter collision guard materialized every canonical filing in the quarter, including their metadata, before comparing CIKs in Python. The guard now selects at most one matching ID in SQL using the same leading-zero normalization. Filing identity, quarter, collision result, values and publication semantics are unchanged. No parser-version change or preparation reset is required.

The manual 100-target publication command is also included in release reservations, so a coordinator cannot start its next batch during an approved deployment. A running batch completes before a reservation can proceed. Existing queue serialization, checkpoints and delivery remain unchanged.

Local validation passes 58 cases, with five platform-specific skips. Added tests preserve padded-CIK conflicts, forbid materializing 100 unrelated quarter filings, and verify the manual publisher waits for a release hold to clear. Exact Linux CI remains pending. The existing first batch continues on a0cfccf2; no running publication is terminated for this fix.
