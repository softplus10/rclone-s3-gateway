# Six-month checkpoint metadata retention — 2026-12-09

The gateway now automatically prunes expired completion receipts and head
versions, with a six-calendar-month cutoff in UTC. The greatest completed pair
and versions reused by retained checkpoints are always protected. Cleanup is
journaled, receipt-first, restartable, and limited to 128 DELETEs per pass.
Ordinary filesystem data GC and snapshot retention are unchanged. A focused
Drive HTTP test verifies that retention sends permanent DELETE for reserved
internal metadata, ordinary deletion still uses trash PATCH, and a cleanup
context cannot delete ordinary root/header/pack paths.

Eight focused tests exercise:

- Calendar/month-end boundaries, including leap years.
- Exact cutoff inclusion, reused headers, and harmless late old reappearance.
- An idle volume keeping its latest pair even after years.
- A lost DELETE acknowledgement, durable restart and foreground acceptance while
  a remote retention DELETE is blocked.
- The 128-delete budget and automatic background resumption after restart.
- Corrupt latest heads failing closed before destructive work.
- A header-only checkpoint preserving a root older than the retention period.
- Automatic cleanup progressing while new publication fails with a full-folder
  error, followed by successful publication recovery.

The fault backend checks the greatest completed pair and its transitive graph
after physical mutations. Historical dates are injected into isolated test
receipt metadata; production clocks, queues and Drive data are untouched.

See [the operating contract](../ordered-writeback.md#automatic-six-month-metadata-retention)
for the monotonic head-sequence bounds, daily LIST scans, retry/status behavior,
and provider consistency assumptions. Six months of checkpoint metadata does
not imply six months of recoverable data: receipts are not user snapshots.

## Regression results

The complete available S3 and VFS cache/downloader/writeback suites passed.
The ordered suite now has 22 passing tests plus the subprocess helper skip;
its final race run passed in 162.686 s. The full regression build also passed
ordered and focused VFS race tests. The final Drive cleanup hook was separately
tested with the race detector (three Drive hook tests, 1.172 s) and Go vet.
A fresh pinned build applied the final patches successfully.

The final binary passed the signed-S3 graph checker: eight CAS contenders
produced one winner/seven conflicts, with multipart, deferred DELETE, head-only
publication, interrupted upload/SIGKILL recovery and late old receipt replay.
All 3,814 stable graph observations passed. These are correctness checks, not
production throughput measurements.

The same final binary passed the real My Drive graph regression in a new UUID
fixture: interrupted data/head streams and restart recovery, header-only
publication, deferred physical DELETE, late old receipt replay and verified head
export. All six stable graph observations passed. The owned fixture was purged
and its private OAuth config removed. This live run tests publication/recovery
with the new background worker; six-month expiry itself is simulated only in the
fault-backend tests, and permanent-delete selection is covered by the Drive
HTTP/race test. No existing Drive data was changed.

[Aggregate report](checkpoint-retention-2026-12-09.json).
