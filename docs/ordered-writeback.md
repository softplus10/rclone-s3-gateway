# Immutable ordered writeback (backup layout v2)

Ordered mode keeps S3's logical `namespace/root` and `header` mutable through one
crash-durable conditional endpoint. On the delayed backend it stores **immutable
head versions and immutable completion receipts**. A reader selects the greatest
completed sequence, independent of upload arrival time or file modification time.
The encrypted filesystem's COW trees, logical keys and CAS protocol are unchanged.

Live [Drive CAS measurements](validation/drive-remote-cas-2026-12-09.md) showed that
the existing multipart upload route accepted stale `If-Match` writes. The v2
publisher does not depend on that header or rewrite a canonical backend head.

## Run and transition

Stop clients and drain the previous VFS writeback queue before switching. Start
with a new private queue directory on durable storage. Old experimental ordered
journal schema 1 is rejected; preserve/export it with its original binary before
restoring into a fresh backend. There is no automatic queue migration.

With `RCLONE_AUTH_KEY` configured as in the README:

```sh
install -d -m 0700 "$HOME/.local/state/rclone-s3-gateway/ordered-v2"
./bin/rclone-s3-gateway serve s3 mydrive:path/to/buckets \
  --config "$HOME/.config/rclone/rclone.conf" \
  --addr 127.0.0.1:9000 --force-path-style --etag-hash MD5 \
  --vfs-cache-mode off \
  --ordered-writeback-dir "$HOME/.local/state/rclone-s3-gateway/ordered-v2" \
  --ordered-root bucket-1/simultafs/namespace/root \
  --ordered-root bucket-2/simultafs/namespace/root \
  --ordered-writeback-interval 60s
```

Roots must include the bucket/prefix and end in `namespace/root`; volume prefixes
must be disjoint. All clients and GC use the same gateway/journal. Only one process
can open a journal. Independent gateways, direct backend changes, folder moves,
shortcuts and changing a remote's configuration behind its unchanged name/path are
unsupported. My Drive binary uploads and the local backend are validated; Shared
Drive and import/conversion modes are rejected.

An existing legacy volume can be bootstrapped by reading its canonical heads.
After the first completion, those old physical `namespace/root`/`header` files are
**not the current backup heads**. Always select the completed receipt. A fresh
journal refuses an already populated ordered namespace: losing the old sequence
counter must not allow old in-flight requests to compete with a new writer.
Restore to a fresh backend directory instead.

## Physical layout and publication

For each volume:

```
<volume>/.rclone-ordered/<stream>/versions/root/<sequence>-<blob-id>
<volume>/.rclone-ordered/<stream>/versions/header/<sequence>-<blob-id>
<volume>/.rclone-ordered/<stream>/commits/<20-digit-sequence>.json
```

The stream UUID and increasing sequence counter survive restart in bbolt. A
completion receipt contains the sequence and the exact root/header physical
references, lengths and checksums. The reserved namespace is hidden from S3
GET/LIST and cannot be overwritten by a client, so filesystem GC cannot collect
it as unreferenced application data.

1. Sync each accepted payload and its journal transaction before acknowledging
   S3. Conditional publication, including multipart completion, uses the same
   per-key CAS lock. Failed CAS candidates never become checkpoints.
2. Freeze the current root/header pair and its acceptance barrier in one local
   transaction. Later foreground writes continue independently. Header-only edits
   also schedule a checkpoint. A new format waits for both heads to exist.
3. Upload all dependency PUTs through that barrier, with four concurrent uploads
   in batches of 128. Verify backend length and MD5. Upload the captured root/header
   as immutable versions. An unchanged, already uploaded head is reused.
4. Upload the immutable completion receipt **last**. Only then persist the
   committed sequence locally. Replaying after an unknown result writes identical
   bytes to the same physical key/provider ID; no later checkpoint is overwritten.
5. Send physical DELETEs only when the committed sequence covers both the
   root/header cut at DELETE acceptance and that object's own PUT sequence.
   A PUT accepted after the last head therefore cannot upload after its DELETE
   was already forgotten. Without another head checkpoint, both jobs stay queued.
   Local tombstones hide the object immediately and survive restart. Dependencies of a pending checkpoint are uploaded even if
   they were subsequently deleted locally.

An old root/header version or old receipt completing late has a lower sequence
and a different target from the newest receipt. Greatest-sequence selection keeps
using the newer pair. Unknown upload results no longer establish a permanent
DELETE hold: the persisted frozen checkpoint is retried, then reclamation resumes.
Dependency or completion failures still stop their checkpoint and its DELETEs.

The source filesystem remains responsible for publishing reference removal before
GC DELETE. The gateway cannot inspect encrypted trees or repair a client deleting
reachable objects. A pair is a single gateway acceptance cut; it does not invent
an atomic transaction across two arbitrary client S3 requests.

## Selection, recovery and sequence safety

Selection lists the stream's completion receipts and chooses the greatest numeric
sequence, then validates its identity and head references. Missing/corrupt heads
fail checksum verification. A malformed greatest receipt fails closed: **never
fall back to an older receipt**, because its data may already have been reclaimed.
Multiple streams or duplicate greatest receipt names are rejected.

Receipts are publication records, not retained user snapshots. Old receipts need
not retain their referenced filesystem data. Inspection is proportional to the
retained receipt count; foreground S3 operations do not list backup history.

### Automatic six-month metadata retention

Ordered mode automatically plans cleanup once every 24 hours, first checking
after startup/publication. The cutoff is six **calendar months** before the
gateway's current UTC time, with month-end clamping. It uses the immutable
receipt's gateway-recorded checkpoint modification time, not the client's
root/header timestamp.
Accurate gateway time is required. This is backup-metadata housekeeping; it does
**not** promise six months of recoverable filesystem snapshots or retain data
that filesystem GC has reclaimed.

The greatest completed receipt and its paired heads are always retained, even
when a volume has been idle for years. Cleanup keeps the contiguous sequence
interval beginning at the oldest receipt still within the window (unknown or
future dates also stay). Root/header versions cannot go backwards in sequence,
so the first retained pair supplies conservative lower bounds: only versions
below those bounds can be deleted. A reused, older header or root stays as long
as any retained receipt can refer to it. This avoids fetching every retained
receipt body merely to find shared head references.

The same per-volume publication worker plans cleanup between upload attempts;
foreground S3 acceptance continues. Planning verifies the journal's greatest
completed pair and checksum, then journals a deletion plan. Expired receipt
DELETEs precede their old version DELETEs. Each pass attempts at most 128
metadata deletions; failures preserve jobs for retry, including after restart.
Drive permanently deletes only the expired internal metadata selected by this
plan, avoiding ongoing trash accumulation. Ordinary S3/GC deletes retain their
configured Drive trash behavior; cleanup never empties the account's trash.
Cleanup can still advance if a new checkpoint upload fails because a folder is
full. Frozen/new heads have sequences at or above the protected bounds. An
unknown newer completion prevents a new cleanup plan until publication is
reconciled; already journaled deletion jobs remain safe to drain.

Failed retention plans have an independent persisted retry deadline: one minute
after the first failed scan, doubling to a one-hour maximum. The delay starts
when the failed attempt finishes, even if listing took longer than the publication
interval. During backoff, no retention scan is made and the last error remains
visible. Restart preserves the deadline; a successful plan resets the backoff.
Normal checkpoint publication and ordinary filesystem DELETEs continue. Already
planned metadata DELETE jobs retain their existing per-pass retry behavior.
An old request reappearing after cleanup is harmless to greatest-sequence
selection and can be reconsidered by a later pass.

The daily scan lists the stream's three metadata directories, outside any journal
transaction. It does not scan filesystem packs/pages. Large backlogs can take
multiple publication passes to drain. With one checkpoint per 60 seconds, six
months contains at most about 265,000 receipts and changed root versions, below
My Drive's [500,000 direct-item limit](https://developers.google.com/workspace/drive/api/guides/folder#folder-item_limit).
Shorter publication intervals can still reach the item limit within six months;
this policy is not physical directory sharding. Local queue metadata for ordinary
filesystem keys/tombstones remains separately unbounded.

Recovery assumes complete backend listing and normal read-after-publication
visibility. A live external reader has no filesystem reader lease and can race a
new checkpoint/GC. **Stop clients and publication, and drain pending work before
copying a backup.** The selector cannot compensate for stale/incomplete provider
listings or provider data loss. Do not restore from an arbitrary old receipt.

Inspect the current completed pair without modifying the source:

```sh
./bin/rclone-s3-gateway ordered inspect mydrive:path/to/buckets \
  --config "$HOME/.config/rclone/rclone.conf" \
  --root bucket-1/simultafs/namespace/root
```

Export its verified encrypted heads to a **new local directory**:

```sh
./bin/rclone-s3-gateway ordered export-heads mydrive:path/to/buckets \
  --config "$HOME/.config/rclone/rclone.conf" \
  --root bucket-1/simultafs/namespace/root --output /new/private/heads
```

This exports the pair only. A full restore also needs the immutable data. For
example, with clients/publication stopped and a standard rclone binary available:

```sh
restore_dir=$(mktemp -d)
rclone copy mydrive:path/to/buckets/bucket-1/simultafs \
  "$restore_dir/data/bucket-1/simultafs" \
  --exclude '/.rclone-ordered/**' --exclude '/namespace/root' --exclude '/header'
./bin/rclone-s3-gateway ordered export-heads mydrive:path/to/buckets \
  --root bucket-1/simultafs/namespace/root --output "$restore_dir/heads"
install -d -m 0700 "$restore_dir/data/bucket-1/simultafs/namespace"
install -m 0600 "$restore_dir/heads/bucket-1/simultafs/header" \
  "$restore_dir/data/bucket-1/simultafs/header"
install -m 0600 "$restore_dir/heads/bucket-1/simultafs/namespace/root" \
  "$restore_dir/data/bucket-1/simultafs/namespace/root"
```

Verify the restored volume before use. Serve the fresh `data` directory (or copy
it to a new physical Drive folder) with a fresh journal, retaining the original
bucket/prefix layout. Old requests still target the old backend folder/file IDs.
A new writer never adopts an old ordered stream without its original journal.

## Header administration and cache behavior

Conditional `add-key`, `change-key`, `remove-key`, and overwriting a valid header
backup now follow the same versioned publication rule. Root/header deletion is
forbidden. Root payloads are limited to 64 KiB and headers to 4 MiB. Other physical
keys are immutable; identical retries are deduplicated and deleted UUIDs cannot be
reused. Keyslot changes update the current header but do not erase older header
copies or revoke an already recovered master key; archived headers remain.

The queue stores encrypted filesystem bytes without decrypting them. Journal
paths, lengths, checksums and provider IDs are not additionally encrypted. Protect
the private directory and disk. Current heads remain pinned locally; uploaded
immutable data payloads are evicted and later read through the backend. This is
still a durable write queue, rather than a full persistent read cache. Journal
head/tombstone/provider metadata grows with historical keys.

With authenticated RC enabled, `ordered/status` reports per-volume `latest`,
`committed`, `active`, `barrier`, and `phase`, plus pending PUT/DELETE counts.
`retentionChecked`, `retentionError`, `retentionRetryAt`, `retentionFailures`,
and queue-wide `pendingRetentionDeletes`
expose cleanup progress/failure separately from normal filesystem GC DELETEs.
`committed >= latest` means the accepted head cut was published. Unpublished data
without a subsequent head change can remain pending. Shutdown preserves work;
it does not promise a remote drain. Keep the journal and its blobs together.

## Verification

```sh
./scripts/build-rclone-gateway.sh --test
python3 scripts/check-ordered-writeback.py \
  --rclone ./bin/rclone-s3-gateway --work-dir "$(mktemp -d)/ordered-probe"
```

The signed-S3 checker independently parses backend receipts and checks transitive
object graphs. It covers root/header CAS, frozen pairs, failures, process death,
deferred deletion, late old receipt replay and head export. The Go fault backend
audits after each physical mutation; race and legacy VFS checks also run. These
are process-crash tests, not hardware power-loss tests.

An optional credentialed run creates/purges only its UUID test folder:

```sh
python3 scripts/check-ordered-writeback.py \
  --rclone ./bin/rclone-s3-gateway --work-dir "$(mktemp -d)/drive-probe" \
  --drive-remote mydrive:path/to/parent --control-rclone rclone \
  --config "$HOME/.config/rclone/rclone.conf"
```

It copies the config privately, reads Drive independently, interrupts data/head
version streams, tests header-only changes and replays an old receipt after newer
publication and GC. On failure its own folder is retained for diagnosis.

The optional real-client FUSE/GC/restore test and recorded results are described
in [immutable checkpoint validation](validation/immutable-checkpoints-2026-12-09.md).
