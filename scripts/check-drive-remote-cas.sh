#!/usr/bin/env bash
# An explicit live Drive capability probe; never starts/reconfigures a gateway.
set -euo pipefail
if [[ $# != 3 ]]; then
  echo 'Usage: check-drive-remote-cas.sh <Drive-remote:parent> <config-file> <new-work-dir>' >&2
  exit 2
fi
probe_remote=$1
probe_config=$2
probe_work=$3
probe_repo=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
if [[ -e "$probe_work" ]]; then
  echo 'Refusing an existing work directory.' >&2
  exit 2
fi
umask 077
mkdir -p -- "$probe_work"
probe_work=$(cd -- "$probe_work" && pwd)
install -m 0600 -- "$probe_config" "$probe_work/rclone.conf"
# OAuth token refresh writes only this private copy, never the original config.
probe_cleanup() {
  python3 - "$probe_work/rclone.conf" <<'PY_CLEAN'
from pathlib import Path
import sys
Path(sys.argv[1]).unlink(missing_ok=True)
PY_CLEAN
}
trap probe_cleanup EXIT
probe_base=e982ff36668f5130d94b4f70409babb3d964df42
git clone --quiet --depth 1 --branch v1.76.0 https://github.com/rclone/rclone.git "$probe_work/src" >"$probe_work/build.log" 2>&1
if [[ $(git -C "$probe_work/src" rev-parse HEAD) != "$probe_base" ]]; then
  echo 'Unexpected pinned source revision.' >&2
  exit 1
fi
for probe_patch in rclone-v1.76.0-writeback.patch rclone-v1.76.0-max-dirty-age.patch rclone-v1.76.0-ordered-writeback.patch; do
  git -C "$probe_work/src" apply --check "$probe_repo/patches/$probe_patch"
  git -C "$probe_work/src" apply "$probe_repo/patches/$probe_patch"
done
mkdir -p -- "$probe_work/src/cmd/serve/s3/ordered" "$probe_work/src/lib/orderedpublication"
cp -- "$probe_repo"/internal/ordered/*.go "$probe_work/src/cmd/serve/s3/ordered/"
cp -- "$probe_repo"/internal/publication/*.go "$probe_work/src/lib/orderedpublication/"
cp -- "$probe_repo/probes/drive-remote-cas/probe_test.go" "$probe_work/src/backend/drive/codex_remote_cas_probe_test.go"
(
  cd -- "$probe_work/src"
  go test -p 2 -c -o "$probe_work/probe.test" ./backend/drive >>"$probe_work/build.log" 2>&1
)
RCLONE_CAS_PROBE_PARENT="$probe_remote" \
RCLONE_CAS_PROBE_CONFIG="$probe_work/rclone.conf" \
RCLONE_CAS_PROBE_REPORT="$probe_work/report.json" \
  "$probe_work/probe.test" -test.run '^TestLiveDriveRemoteCASProbe$' -test.v -test.timeout 12m >"$probe_work/probe.log" 2>&1
python3 - "$probe_work/report.json" <<'PY'
import json,sys
report=json.load(open(sys.argv[1]))
print(json.dumps(report,indent=2))
if not report.get('probe_completed') or not report.get('owned_fixture_deleted'):
    sys.exit(1)
# Exit 3 reports an unavailable/unverified CAS capability, not a failed build.
if not report.get('root_and_header_cas_verified'):
    sys.exit(3)
PY
