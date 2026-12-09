# Original mutable-head writeback validation — 2026-12-09

Historical layout v1 results. The current implementation uses immutable paired
checkpoints; see [ordered writeback](ordered-writeback.md).

The tests used a pinned rclone v1.76.0 tree, the three repository patches and the
owned queue/publication packages, on Linux amd64 with Go 1.27.3. No production
service or existing filesystem volume was changed.

## Automated checks

- Clean pinned-source build and tests with `scripts/build-rclone-gateway.sh --test`.
- Full available `cmd/serve/s3`, `vfs/vfscache/...`, and `vfs/vfscommon` Go suites.
  These include upstream S3 integration coverage; this report does not claim a
  separately provisioned MinIO benchmark or an actual SimultaFS volume mount.
- Ordered queue fault/recovery suite and Go race detector: passed. The tests
  verify dependency failure, lost acknowledgements, process death, late old root
  completion, independent volume progress, queue corruption rejection, immutable
  deduplication, and persistent file/folder identities. A backend auditor checks
  reachability after each mutation, including a deliberately late old root.
- Drive retry hooks: passed. Ambiguous root errors persist a hold and cannot be
  hidden by automatic retries; definitive quota rejection can retry normally.
- `go vet` on both owned packages, shell syntax, Python compilation and
  `git diff --check`: passed.

The final Drive folder-identity change recognizes the provider's `root` parent
alias in create-conflict recovery. The Drive hook tests were rerun after this
change, and a final fresh pinned build produced the binary used by the endpoint
checks below.

## Signed S3 endpoint and local backend

`check-ordered-writeback.py` passed against that final binary:

| Check | Result |
| --- | --- |
| Ordinary root CAS contention | 8 clients, 1 winner, 7 HTTP 412 conflicts |
| Multipart data publication and root CAS | passed; 1 winner and 1 conflict |
| Data failure + SIGKILL + restart | old backend root retained, then replayed |
| Local tombstone GET/LIST | hidden immediately, retained across restart |
| Physical GC DELETE | delayed until remote root commit |
| Ambiguous root failure + restart | uploads resume; DELETE hold survives |
| Independent stable graph observations | 980; no missing/corrupt dependency |

The legacy VFS checker also passed with ordered mode disabled: growth/shrink,
conditional races, crash recovery, directory-cache expiry and maximum dirty age.
During 38 continuous replacements the backend advanced twice; first flush was
2.14 seconds with the checker's shortened timers. These are correctness probes,
not production throughput measurements.

## Credentialed Drive check

`check-ordered-writeback.py --drive-remote ...` passed against the final binary
using a new UUID-named folder under the configured Drive remote. It used a
separate rclone process for all backend readback. The successful fixture and the
three earlier diagnostic fixtures were purged only within their own UUID paths.

- Initial dependency graph and header published before the initial root.
- An interrupted 512 KiB data upload left the old root and its graph readable.
  Restart replayed the data, published the new root, and completed the deferred
  DELETEs. Independent Drive reads confirmed the old objects were absent.
- An interrupted 12 KiB root request left a complete readable graph. Restart
  published the latest root while retaining the prior objects and durable
  `holdDeletes` state.
- Five independent stable graph observations passed. The direct readback and
  interruption-recovery checks all reported success.

Two early diagnostic runs needed checker corrections: an overly short HTTP
client timeout for the bandwidth-limited foreground PUT, and a progress predicate
that excluded small uploads whose entire body was already buffered while their
request remained active. A superseded third run was interrupted to apply the
corrected predicate. The final run completed without those checker failures.

## Limits of this validation

Fault tests model authenticated provider rejections, ambiguous/lost replies and
late completion. The live Drive test interrupts actual client upload requests;
it does not inject a Google server outage or establish bounds on provider-side
request completion. It verifies a synthetic, transitive opaque-object graph,
not filesystem-specific encryption, mount semantics or host power-loss behavior.

An uncertain root permanently holds physical deletion until safe offline
reconciliation onto a fresh backend folder; automatic reclamation after such an
incident is deliberately not claimed. The implementation and recovery procedure
are described in [ordered writeback](ordered-writeback.md).
