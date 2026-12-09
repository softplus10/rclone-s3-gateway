# Maximum dirty age

An idle-only writeback timer restarts on each replacement. A mutable root updated
every 30 seconds can therefore remain dirty indefinitely with a 60-second idle
delay.

The second patch adds `--vfs-write-back-max-age` (default five minutes; zero
disables the bound). It persists the first unflushed modification time in cache
metadata and preserves that time across S3 temporary-file replacements and cache
recovery. Queue deadlines are capped to that original timestamp plus the bound.
An overdue destination flushes synchronously before the next replacement is
installed. Closing an overdue in-place write also flushes it. New replacements
cannot keep cancelling the overdue flush.

The first patch keeps dirty replacements authoritative across directory refresh,
preserves their remote base during recovery, saves complete cache metadata
atomically and serializes S3 GET/HEAD with publication for the same key. Read ETag,
length and body describe one publication. Other keys remain independent.

Upload failures are returned and queued for retry. A maximum age does not ensure
backend availability. Select it for the desired backup delay and acceptable
backpressure. A local durable acknowledgement can precede backend durability.

The standalone probe uses a local backend, a 10-second idle delay, a two-second
maximum age and replacements every 150 ms. It requires at least two backend
versions while writes continue, restarts while dirty and compares final bytes.
These checks cover gateway mechanics and process crashes, not Drive availability,
host power loss or independently cached gateways.
