# Immutable checkpoint validation — 2026-12-09

This validates backup layout v2 and journal schema 2 on pinned rclone v1.76.0,
`e982ff36668f5130d94b4f70409babb3d964df42`, with Go 1.27.3 on Linux amd64.
It supersedes the historical v1 ordered-writeback report. No production service,
existing Drive volume, or original OAuth config was changed.

[Live remote CAS measurements](drive-remote-cas-2026-12-09.md) first showed that
stale conditional writes still replaced both root and header through the actual
rclone multipart upload route. The publisher now writes immutable head versions
and a final immutable completion receipt instead of rewriting backend heads.

## Automated checks

A clean `scripts/build-rclone-gateway.sh --test` passed:

- The complete available S3 package suite, including conditional/multipart paths.
- Fourteen ordered-queue tests (one subprocess-only helper skips in the parent).
- Ordered queue race tests and focused VFS race tests.
- VFS cache, downloader, writeback, common and Drive hook tests.
- Go vet for the patched Drive backend, owned libraries, queue and command.

The ordered fault backend audits the selected transitive graph after physical
mutations. Tests cover frozen root/header pairs while foreground writes continue,
header-only checkpoints, independent CAS contention, failed dependencies,
completion failures, crash/restart, reserved-namespace isolation, sequence
identity rejection, and a delayed old completion after newer publication/deletion.
A former Drive `copylocks` warning was fixed by sharing the provider-pool mutex
through a pointer; the clean vet run passes.

## Signed S3 and real Drive

The independent signed-S3 checker passed on an isolated local backend:

- Eight root CAS contenders: one winner, seven precondition conflicts.
- Multipart pack upload and root CAS; header CAS and verified pair export.
- Interrupted data/version publication and SIGKILL/restart recovery.
- Deferred physical DELETE and durable local tombstones.
- Late old completion cannot roll back the selected sequence.
- 1,516 stable graph observations with no dangling references.

A credentialed run repeated graph publication through native rclone My Drive
uploads in a fresh UUID folder. It interrupted a 512 KiB dependency stream and a
head-version stream, restarted the gateway, completed normal DELETEs, published a
header-only change, and replayed an old receipt after newer publication/GC. All
six stable graph observations passed. Selected heads exported with matching
bytes/checksums, and no canonical mutable backend heads were written. Its owned
Drive fixture was purged after success; a private config copy handled refreshes.

The existing VFS checker also passed unchanged behavior: growth/shrink replacement,
crash recovery, eight-way CAS (one winner), and maximum dirty age. During 38
continuous replacements it observed two backend versions; first flush was 2.155 s
with the checker's short timers. These are regression checks, not a production
throughput benchmark.

## Actual encrypted filesystem and restore

The optional filesystem checker uses unmodified SimultaFS PR #14 source at
`78fd7f4107b23d6c594e7041833840dddafea214` (header v10). On an isolated local backend
it formatted a volume, added/changed/removed keys, restored a header with CAS,
mounted through FUSE, fsynced a small file and a 192 KiB file, and exercised
hardlink/rename/unlink and byte readback. Online GC and read-only fsck passed.

After publication and shutdown, it independently selected/exported the encrypted
head pair, copied immutable data to a fresh backend, started a fresh journal,
ran fsck, mounted the recovered volume, and verified both files' contents.
Both fsck runs reported four live inodes and zero issues. The online GC invocation
deleted ten control/history objects with zero pack candidates; this is not a
measurement of data-pack space reclamation. Both FUSE sessions exited normally.

The same actual-client scenario also passed with **real Drive as the source
backend**: format, all key/header commands, FUSE I/O, online GC, independent
head export, immutable-data copy from Drive to a fresh local backend, fsck and
remounted byte readback. The fresh Drive fixture was purged after success. No
original configuration or production data was used as a destination.

Reproduce with a compatible prebuilt client (FUSE access required):

```sh
python3 scripts/check-simultafs-checkpoints.py \
  --rclone ./bin/rclone-s3-gateway --simultafs /path/to/simultafs \
  --work-dir "$(mktemp -d)/filesystem-check"
```

Add `--drive-remote mydrive:path/to/parent --control-rclone rclone --config /path/to/rclone.conf`
for an opt-in credentialed source-Drive run. It creates only its own UUID fixture.

## Scope and limits

These checks exercise process failure and replay, not hardware power loss or a
provider internally finishing an already-received timed-out request. The late
request tests explicitly schedule old arrivals/replays after newer publication.
Immutable targets remove reliance on content-update CAS in this case.

Recovery assumes complete provider listing and normal read-after-publication
visibility. Export/restore requires stopped publication and clients. Old receipts
are publication history, not user snapshots, and can refer to reclaimed data;
selection fails closed on a malformed greatest receipt rather than falling back.
A missing journal cannot adopt an old stream. Restore to a fresh backend instead.

At the measured revision (`b87a3ff`), head versions/receipts and journal metadata
had no compactor. A subsequent change adds automatic six-month checkpoint
metadata retention; see the current operating contract. Uploaded
data is evicted locally and later read through Drive; no full read cache is added.
Older header versions retain their keyslots. The legacy VFS mode remains opt-in
separate from ordered mode. See [operating contract](../ordered-writeback.md).

[Aggregate report](immutable-checkpoints-2026-12-09.json) contains no credentials,
provider file IDs, or raw OAuth/HTTP validators.
