# Root-ordered persistent writeback

This opt-in mode replicates one authoritative gateway to a delayed backend.
Clients still share the gateway's local conditional S3 writes. The backend root
may lag, but must never expose a checkpoint whose dependencies have not arrived,
or lose objects still needed by an advertised root.

## Run

Stop clients and drain the old VFS writeback queue before switching modes. This
implementation does not migrate a VFS cache. Use a new, private queue directory
on durable local storage; keep it together with its `blobs/` directory across
restarts. Never discard a queue containing acknowledged, unreplicated writes.

With `RCLONE_AUTH_KEY` already configured as in the README:

```sh
install -d -m 0700 "$HOME/.local/state/rclone-s3-gateway/ordered"
./bin/rclone-s3-gateway serve s3 mydrive:path/to/buckets \
  --config "$HOME/.config/rclone/rclone.conf" \
  --addr 127.0.0.1:9000 --force-path-style --etag-hash MD5 \
  --vfs-cache-mode off \
  --ordered-writeback-dir "$HOME/.local/state/rclone-s3-gateway/ordered" \
  --ordered-root bucket-1/simultafs/namespace/root \
  --ordered-root bucket-2/simultafs/namespace/root \
  --ordered-writeback-interval 60s
```

Each root identifies a separate volume. Prefixes must be disjoint and end in
`namespace/root`. The queue identity binds the backend name/path and root set;
changing a remote's configuration to another Drive folder behind the same name
is unsupported. Only one process may open a queue. All writers and GC must go
through this gateway; direct backend changes and independent gateways invalidate
the protocol. Keep the physical backend directory exclusively for this gateway.

Ordered mode supports byte-preserving binary files on **My Drive**, and the local
backend used by tests. Shared Drive and import/conversion modes are rejected.
The wrapper requires MD5 verification; other backends are not validated for
atomic root replacement. Folder shortcuts, duplicate preexisting paths and
out-of-band folder moves/deletion are outside this mode's supported contract.

## What is persisted

Every accepted PUT has an immutable blob, checksum and monotonic sequence in a
bbolt journal. The blob and its directory are synced before the transaction is
committed. Publication happens through the same per-key lock used for S3 CAS,
including multipart completion. Failed CAS candidates are discarded and never
become remote checkpoints. The gateway responds after **local persistence**;
it does not wait for Drive before acknowledging a dependency PUT.

The queue stores the already encrypted filesystem objects without decrypting
them. Paths, lengths, checksums and provider IDs in the journal are not further
encrypted. Protect the directory and its disk accordingly.

All objects other than the configured root are immutable: identical retries
are deduplicated, but changing an existing physical key is rejected. Reusing a
deleted UUID is rejected. `header` is create-only and cannot be deleted; changing
keyslots/header requires a separate offline procedure. Root deletion is also
rejected. Root payloads are limited to 64 KiB.

Uploaded data blobs are evicted after success. Subsequent reads use the backend;
this mode is a durable write queue, not a persistent full read cache. The current
root and header remain pinned locally. Tombstones and provider directory IDs
remain in the journal, so journal metadata grows with historical physical keys.
There is no journal compaction/migration command in this change.

## Publication state machine

For each volume, a publisher freezes the latest locally accepted root and its
sequence barrier. New foreground writes can continue while this fixed checkpoint
is uploaded; they do not keep postponing the deadline.

1. Upload every accepted non-root PUT through the frozen barrier. Objects deleted
   locally in the meantime still upload if a pending checkpoint might need them.
   Up to four dependency uploads run concurrently; batches contain at most 128
   records. Verify remote size and MD5 before removing a successful PUT job.
2. Upload the exact frozen root bytes, then persist the remote committed sequence.
   A new format's header must also have uploaded before its initial root.
3. Send eligible DELETEs. A DELETE records the latest **local** root sequence at
   acceptance, but only becomes eligible when the **remote committed** root has
   reached that sequence or a later one. Tombstones hide objects from local
   GET/LIST immediately, and survive restart.

The client must publish a root that removes references before issuing GC DELETE.
The gateway cannot inspect encrypted roots or repair a client deleting reachable
objects. This protocol orders those already-correct client operations; it does
not decide reachability or retain arbitrary old roots. A long-running external
backend reader is not a pinned snapshot and can race a later checkpoint/GC.
Stop publication or take a backend-consistent copy when extracting a backup.

Failed dependencies prevent their root and subsequent DELETEs from passing.
Completed uploads can be replayed after a crash. Drive file and folder IDs are
reserved and journaled before creates; retries reuse the same identity, including
a stable ID across root versions. This uses Drive's documented
[pre-generated file IDs](https://developers.google.com/workspace/drive/api/guides/create-file#use_a_pre-generated_id_to_upload_files)
to avoid duplicate names after a lost create response.

## Ambiguous root failures: deletion stops conservatively

A timeout or process kill during root publication does not prove the request
failed at Drive. A late old root update could otherwise arrive after a newer
root and after GC deleted its old dependencies. The Drive API integration here
does not provide a verified conditional remote fencing mechanism to exclude that
late request.

Before a root call the journal persists an in-flight marker. An ambiguous error,
a hidden backend retry attempt, or startup with that marker sets a **durable
DELETE hold** for the volume. Root and data uploads continue, but physical
DELETEs remain suspended across subsequent success and restart. Old objects
therefore remain available even if an earlier root completes late. Definitive
4xx rejections, except 408/499, retry without introducing a hold. There is no
unsafe timeout or flag that automatically clears a hold. This favors backup
consistency over space reclamation after an uncertain root outcome.

`ordered/status` (with authenticated rclone RC enabled) reports each volume's
`latest`, `committed`, `active`, `barrier`, `phase`, `holdDeletes`, and aggregate
pending PUT/DELETE counts. `committed >= latest` means the locally accepted root
has been published; pending uncommitted data without a later root can still
exist. Inspect DELETE holds separately. Normal shutdown preserves pending work;
it does not promise a remote drain.

To recover reclamation safely after a hold, stop clients, let uploads catch up,
and capture the authoritative local root through S3. Stop the gateway. Create a
**fresh physical backend folder**, copy all non-root objects/header, and publish
the captured root last. Verify its complete graph before using it. Restart with
a fresh queue against that new folder (keeping the S3 bucket/prefix layout).
Outstanding old Drive requests target the old folder/file IDs and cannot alter
the new copy. Preserve the old queue/folder until recovery is verified; never
clear the hold or replace its journal in place on the old backend. The fresh
queue does not import the old DELETE jobs; copied unreachable objects require
a separate offline reachability sweep before reclaiming their space.

## Verification

```sh
./scripts/build-rclone-gateway.sh --test
python3 scripts/check-ordered-writeback.py \
  --rclone ./bin/rclone-s3-gateway \
  --work-dir "$(mktemp -d)/ordered-probe"
```

Run the local checker as a regular user: it injects filesystem permission errors.
It exercises real signed S3 requests, multipart and ordinary CAS contention,
tombstones, failed PUT/root publication and SIGKILL/restart. An independent reader
traverses the backend graph. Go fault tests check after every backend mutation,
including simulated lost acknowledgements and late old root completion; race
checks cover the queue. These tests model opaque dependency graphs, not an actual
SimultaFS volume mount. They verify process-crash recovery, not hardware power
loss, atomicity guarantees of every possible backend, or arbitrary Drive outages.

An optional credentialed check creates only a new UUID-named Drive folder:

```sh
python3 scripts/check-ordered-writeback.py \
  --rclone ./bin/rclone-s3-gateway \
  --work-dir "$(mktemp -d)/drive-probe" \
  --drive-remote mydrive:path/to/buckets \
  --control-rclone rclone --config "$HOME/.config/rclone/rclone.conf"
```

It reads Drive independently of the queue, interrupts bandwidth-limited data/root
streams and verifies replay and the persistent DELETE hold. On success it purges
only its own UUID folder; on failure it retains that folder and private logs for
diagnosis. Reports contain aggregate results, not credentials.
