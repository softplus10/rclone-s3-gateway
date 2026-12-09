# Drive remote CAS capability probe — 2026-12-09

This is a capability measurement, not a gateway deployment. The tested production
code is gateway PR #1 head `44af141`, using rclone v1.76.0 at
`e982ff36668f5130d94b4f70409babb3d964df42` plus the repository's three patches.
The probe adds a scoped HTTP `If-Match` header without replacing rclone's upload
implementation. It calls native `drive.Fs.Put` → `Object.Update` →
`baseObject.update` → Google SDK multipart upload.

Only newly generated UUID-named folders were written. The probe uses a private
copy of the OAuth configuration, including for token refresh, and deletes each
owned folder by its exact ID after checking its generated name. Existing volumes,
production processes, the original config and the SimultaFS worktree are preserved.

## Result

**Remote CAS was not verified. The measured upload route did not enforce the
injected `If-Match` condition.** Root and header had the same result.

| Check | Root (16 KiB) | Header (4 KiB) |
| --- | --- | --- |
| Deliberately unissued validator | HTTP 200; replacement applied | HTTP 200; replacement applied |
| Fresh provider-issued V2 validator | HTTP 200; replacement applied | HTTP 200; replacement applied |
| Reuse that validator after both tag and version changed | HTTP 200; old validator accepted | HTTP 200; old validator accepted |
| Two writes using the same provider validator | Both HTTP 200 | Both HTTP 200 |
| Hold old A, publish/read B, then release A with old validator | HTTP 200; final bytes were old A | HTTP 200; final bytes were old A |
| Unconditional delayed-write control | Final bytes were old A | Final bytes were old A |

All **18 conditional content-update requests** in the final run carried the exact
intended `If-Match` header and returned HTTP 200; none returned HTTP 412. Both
V2 resource-body and response-header validators were checked. The changed
validator and increased provider version were explicitly observed before the
serial stale-validator attempts. B was independently read back before releasing
A in each delayed-dispatch test.

The final fresh-source run completed in 103.98 seconds. Its runner exited **3**,
the documented negative capability result. The native Go measurement completed
successfully. All three generated diagnostic/final Drive folders were deleted;
all cleanup confirmations succeeded. The final runner removed its private OAuth
config copy. [Aggregate evidence](drive-remote-cas-2026-12-09.json).

The actual content-update route was:

```
PATCH /upload/drive/v3/files/{fileId}?uploadType=multipart
If-Match: <exact validator selected by the probe>
```

The final rclone transport applies the scoped header after global header handling.
The response's actual request is checked for presence and exact header value;
reports omit authorization, raw validators and provider file IDs.

V3 metadata (including rclone's normal partial-fields representation) and media
GET responses supplied no ETag in this fixture. V2 metadata supplied a provider
ETag in both its resource body and response header. The probe tests those exact
values on the existing v3 multipart content-update path; it does not synthesize an
ETag from a checksum or treat the output-only `version` field as a precondition.
Fresh-validator positive controls accompany stale and deliberately unissued tags.

## Test design and limits

The root payload is 16 KiB and the header payload is 4 KiB. Both are opaque
synthetic bytes; no actual SimultaFS volume is formatted or mounted. Their sizes
select the same native small-object update branch used by the gateway (default
upload cutoff: 8 MiB). Header updates are tested directly in the backend: the
then-current ordered gateway used a create-only-header policy. The later v2
checkpoint publisher allows conditional header replacement.

For concurrent writes, two native rclone updates capture the same validator and
are released together at the HTTP upload boundary. A usable content CAS must
allow one and reject the other without replacing the successful bytes.

For delayed dispatch, the old update is stopped immediately before sending its
upload to Google. The newer update completes and its bytes are independently read
back before the old upload is released. The report records both the observed new
bytes and the final bytes. An unconditional delayed-write control verifies the
injector can actually deliver an old replacement after a new one.

This reproduces stale-write arrival and tests precondition enforcement. It does
**not** reproduce a Google server continuing an already-received request after a
real client timeout. Such provider-side execution timing is not inferred from
this test. The findings apply to the measured v3 multipart update route, not every
Drive API or an untested resumable upload route.

The final report records whether provider validators changed and provider
versions increased before reusing a genuinely old validator. These checks avoid
calling a fabricated token or an unchanged validator proof of a stale-version CAS.

## Reproduce

```sh
./scripts/check-drive-remote-cas.sh \
  mydrive:path/to/parent "$HOME/.config/rclone/rclone.conf" \
  "$(mktemp -d)/drive-cas"
```

The work directory must not already exist. The script builds from fresh pinned
source and keeps logs and `report.json` there; its private config copy is removed
on exit. Credentials are required only for this opt-in live probe. It is not run
by ordinary CI.

Exit 0 means the capability probe verified CAS for both root and header. Exit 3
means the probe completed and cleaned up, but that CAS capability was not
verified. Build, transport or cleanup failures return another error. The Go
probe's `PASS` means measurement completed; it is **not** a claim that provider
CAS passed. Consult `root_and_header_cas_verified` in the JSON report.

## Supplementary static check

A separate `go vet -p 2 ./backend/drive` did not pass: it reports a lock-value
copy at `drive.go:1523` (`tempF := *f`). PR #1 adds a value `sync.Mutex` for the
provider-ID pool to `Fs`, which makes that existing struct copy trigger
`copylocks`. The warning is in the patched backend, not the new probe. No
production patch was changed in this measurement branch. This warning is separate
from the completed live CAS experiments. The subsequent immutable-checkpoint
change uses a shared mutex pointer and passes the Drive/package vet checks.

## Consequence

The current upload path cannot be made safe against stale remote replacement by
merely assuming that an added `If-Match` header is enforced. A different supported
conditional-write route would need its own contract and tests, or the replication
format must tolerate out-of-order completion using immutable versioned publication
and monotonic recovery selection. Do not clear the current uncertain-root DELETE
hold on the strength of a successful retry or readback alone.
