# DELETE ordering and retention retry regression — 2026-12-09

A PUT accepted after the last completed head could remain queued after its
DELETE job had already finished against a missing backend object. A later
checkpoint uploaded that PUT without any remaining DELETE job. The new bound
waits for a checkpoint covering both the last accepted head and the object's own
PUT sequence. Both operations remain durable until such a checkpoint arrives.

Failed retention planning now persists a separate retry deadline, starting at
one minute and doubling to a one-hour cap. The delay starts after the failed
scan finishes. Skipped scans preserve the last error, restart preserves the
backoff, and successful planning resets it. Normal publication and filesystem
DELETEs continue independently. Already planned metadata-delete batches keep
their existing retry behavior.

Five focused test functions cover:

- The post-head PUT/DELETE sequence across restart, including acknowledgements
  lost after PUT, completion-receipt upload, and DELETE have actually applied.
- A DELETE accepted concurrently while its PUT upload is blocked.
- Malformed-version planning failure, no backend LIST during backoff, durable
  restart, successful publication/normal DELETE while deferred, and recovery.
- Repeated planning failures doubling to the cap without sleeping in tests.
- A blocked/failed LIST allowing foreground acceptance and a retry deadline
  measured from the failure's completion.

The fault backend audits the greatest checkpoint and its transitive graph after
physical mutations. The signed-S3 checker also includes the exact leak sequence,
several background passes and SIGKILL before the next head, and verifies no
remote object remains after recovery. Its existing CAS contention, multipart,
unknown-response, checkpoint ordering and graph checks continue to run in CI.

This change does not alter the Drive upload patch, backup layout, journal schema,
source filesystem format, six-month retention window or deployment configuration.
The tests use isolated fault/local backends; no production volume is modified.
Process-crash tests do not establish hardware power-loss behavior.

The signed-S3 regression run passed with 1,419 stable graph observations and
eight CAS contenders producing one winner/seven precondition conflicts. It also
passed multipart publication, header CAS, late old completion replay, deferred
DELETE and the existing data/version-upload crash recovery scenarios. Its new
post-head PUT/DELETE test lets several worker passes run before SIGKILL and
checks the queued dependency survives restart until the next checkpoint.

A clean pinned build with `scripts/build-rclone-gateway.sh --test` passed the
complete available S3, VFS cache/downloader/writeback and Drive hook suites,
Go vet, all 27 ordered tests (one subprocess helper skips in the parent), and
ordered/focused VFS race tests. The ordered race run passed in 71.281 s. The
signed-S3 candidate and final clean-build executable have identical SHA-256
(`e0d87bf225af04ee9c6d639821eb8f64128e983a3e24fcbb777391329fca9f31`).

This prevents new orphaning through the reported local queue ordering. It does
not inventory or reclaim objects orphaned before this fix.

[Aggregate report](delete-order-and-retention-backoff-2026-12-09.json).
