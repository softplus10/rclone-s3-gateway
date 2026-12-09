# rclone S3 gateway

A pinned rclone build with persistent VFS cache fixes for conditional S3 writes,
a maximum dirty-age deadline for continuously replaced objects, and an opt-in
root-ordered persistent write queue for consistent delayed backend copies. It supports
Drive, local and memory backends and the `serve s3`, `rc`, `purge` and `version`
commands.

The build uses rclone **v1.76.0**, commit
`e982ff36668f5130d94b4f70409babb3d964df42`, and applies the three patches in this
repository. It has no SimultaFS source or build dependency. Upgrading the pinned
upstream requires reviewing and testing all patches and the owned queue packages.

## Build and verify

Requirements: Linux, Git, Go 1.26 or newer, Python 3, and a C compiler for the
optional Go race-detector check.

```sh
./scripts/build-rclone-gateway.sh --test
python3 scripts/check-rclone-writeback.py \
  --rclone ./bin/rclone-s3-gateway \
  --work-dir "$(mktemp -d)/gateway-probe"
```

Omit `--test` for a build without the Go tests. An optional output-path argument
selects where to write the executable. Building does not read a Drive config,
install a system service, replace an existing executable or migrate a cache.

The checker generates credentials and creates its own local backend and cache.
It checks eight-way conditional-write contention, GET/HEAD/ETag consistency,
replacement growth/shrink, process-crash recovery and exact final backend bytes.
It also verifies that the backend advances while replacements continue faster
than the idle writeback timer. The JSON report remains in the work directory;
the checker removes its backend/cache after success. Diagnostic logs stay local.
Recorded results: [extraction validation](docs/validation-2026-12-09.md) and
[historical v1 validation](docs/ordered-validation-2026-12-09.md).
Current results: [immutable checkpoint validation](docs/validation/immutable-checkpoints-2026-12-09.md)
and [six-month retention validation](docs/validation/checkpoint-retention-2026-12-09.md).
Further regressions: [DELETE ordering and retention retry backoff](docs/validation/delete-order-and-retention-backoff-2026-12-09.md).

## Ordered replication

For SimultaFS volumes requiring a consistent delayed Drive copy, use
[ordered writeback](docs/ordered-writeback.md). It persists dependency PUTs, freezes
a root/header pair, uploads immutable versions and a completion receipt, and delays
physical GC DELETEs until the required checkpoint is committed remotely. It uses its own queue with
`--vfs-cache-mode off`; the VFS configuration below does not order objects.
Unknown outcomes retry the same immutable targets; the greatest completed
sequence remains authoritative, so late old uploads cannot roll it back. Automatic
cleanup retains six calendar months of checkpoint metadata and always protects
the newest pair and reused heads. Read the supported contracts and recovery
procedure before enabling it.

## Existing VFS mode

Configure the desired remote using the regular rclone CLI. Supply the gateway's
S3 credentials through `RCLONE_AUTH_KEY`, a JSON string containing
`access-key,secret-key`. For example, with that variable already set:

```sh
./bin/rclone-s3-gateway serve s3 mydrive:path/to/buckets \
  --config "$HOME/.config/rclone/rclone.conf" \
  --addr 127.0.0.1:9000 \
  --cache-dir "$HOME/.local/state/rclone-s3-gateway/cache" \
  --vfs-cache-mode full \
  --vfs-write-back 60s \
  --vfs-write-back-max-age 5m \
  --etag-hash MD5 \
  --force-path-style
```

The cache directory must survive restarts. `--vfs-write-back-max-age` defaults
to five minutes; zero disables the bound. An overdue closed cached replacement
flushes before another replacement can cancel it. Backend failures can delay
upload and apply backpressure. See [maximum dirty age](docs/maximum-dirty-age.md).

Keep Drive's natural `PartialUploads=false` capability. The local-backend checker
forces this capability to exercise Drive's publication path; omit that override
when running a real Drive gateway.

All clients sharing a namespace must use one gateway with a durable cache.
An acknowledged cached S3 write can precede backend upload. The tests verify
process-crash recovery; they do not establish host power-loss durability or
consistency between independently cached gateways.

## Source and license

This project was extracted from SimultaFS PR #14 so gateway fixes, builds and
release checks can evolve independently of the filesystem. The original local
operational configuration and reports were not copied into this repository.

See [NOTICE](NOTICE) for provenance and the included licenses.
