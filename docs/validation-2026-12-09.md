# Extraction validation — 2026-12-09

Built from this standalone repository on Linux amd64 with Go 1.27.3, using
pinned rclone v1.76.0 commit `e982ff36668f5130d94b4f70409babb3d964df42`.
Both patches match the previously validated SimultaFS PR sources byte for byte.
The new executable reports `v1.76.0-rclone-s3-gateway`.

Commands:

```sh
./scripts/build-rclone-gateway.sh --test
python3 scripts/check-rclone-writeback.py \
  --rclone ./bin/rclone-s3-gateway \
  --work-dir "$(mktemp -d)/gateway-probe"
```

| Check | Result |
| --- | --- |
| `vfs/vfscache` | Passed, 20.418 s |
| `vfs/vfscache/downloaders` | Passed, 11.195 s |
| `vfs/vfscache/writeback` | Passed, 1.634 s |
| `vfs/vfscommon` | Passed, 0.020 s |
| Maximum-dirty-age regression with `-race` | Passed, 1.229 s |
| Eight concurrent conditional writers | One winner, seven conflicts |
| Existing-object growth/shrink and directory expiry | Passed |
| Dirty replacement recovery after process crash | Passed |
| Backend flush and exact final bytes | Passed |
| Owned backend/cache cleanup | Passed |

With a ten-second idle delay, two-second maximum dirty age and replacements
every 150 ms, the probe performed 38 writes. The backend advanced twice while
replacements continued; the first observed flush was at 2.155 seconds. The probe
restarted while dirty and verified the final backend bytes.

These checks use a disposable local backend and generated credentials. They do
not read Drive configuration, test Google Drive availability, establish host
power-loss durability or establish consistency between independently cached
gateways. No production service, cache or data was changed.
