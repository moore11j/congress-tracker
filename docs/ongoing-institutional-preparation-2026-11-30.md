# Ongoing institutional preparation

November 30, 2026. The initial migration preparation is operator-driven. New source collections also need derived preparation after that initial sweep; otherwise the prepared publication reader correctly refuses newly unprepared sources.

The new schedule trigger runs at minutes 6, 16, 26, 36, 46 and 56. It is disabled unless `DIRECT_13F_PEER_PREPARATION_ENABLED=true`. When enabled it queues the existing fixed `maintenance-institutional-preparation-v1` command. Duplicate arrivals coalesce, and actual preparation stays in the single data lane with the existing five-chunk, original-source, memory and work-budget controls. No provider call, publication, alert or model operation is added by the trigger.

The 36-minute trigger is scheduled before the existing 37-minute publisher. Queue ordering and freshness guards remain authoritative; the clock schedule does not bypass a missing preparation. Activate only after the initial sweep finishes so the running finite coordinator retains its expected job counts.

Four focused tests exercise the actual queue subprocess, duplicate coalescing, default-off behavior, failure propagation and compiled schedule. The existing Linux scheduler/institutional workflow also covers this test file. Current source validation and canonical history are untouched.
