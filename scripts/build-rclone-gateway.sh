#!/usr/bin/env bash
# Build a pinned gateway; installation and service management are separate.
set -euo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
repo_dir=$(cd -- "$script_dir/.." && pwd)
run_tests=false
if [[ ${1:-} == --test ]]; then
  run_tests=true
  shift
fi
if [[ ${1:-} == --help ]]; then
  echo 'Usage: build-rclone-gateway.sh [--test] [output-path]'
  exit 0
fi
if [[ $# -gt 1 ]]; then
  echo 'Usage: build-rclone-gateway.sh [--test] [output-path]' >&2
  exit 2
fi
output=${1:-"$repo_dir/bin/rclone-s3-gateway"}
case "$output" in /*) ;; *) output="$PWD/$output" ;; esac
build_dir=$(mktemp -d "${TMPDIR:-/tmp}/rclone-s3-gateway-build.XXXXXXXX")
trap 'rm -rf -- "$build_dir"' EXIT
base=e982ff36668f5130d94b4f70409babb3d964df42
git clone --quiet --depth 1 --branch v1.76.0 https://github.com/rclone/rclone.git "$build_dir/src"
if [[ $(git -C "$build_dir/src" rev-parse HEAD) != "$base" ]]; then
  echo 'Unexpected rclone source revision; refusing to build.' >&2
  exit 1
fi
for patch in rclone-v1.76.0-writeback.patch rclone-v1.76.0-max-dirty-age.patch rclone-v1.76.0-ordered-writeback.patch; do
  git -C "$build_dir/src" apply --check "$repo_dir/patches/$patch"
  git -C "$build_dir/src" apply "$repo_dir/patches/$patch"
done
mkdir -p -- "$build_dir/src/cmd/serve/s3/ordered"
cp -- "$repo_dir"/internal/ordered/*.go "$build_dir/src/cmd/serve/s3/ordered/"
mkdir -p -- "$build_dir/src/lib/orderedpublication"
cp -- "$repo_dir"/internal/publication/*.go "$build_dir/src/lib/orderedpublication/"
mkdir -p -- "$build_dir/src/cmd/ordered"
cp -- "$repo_dir"/internal/orderedcmd/*.go "$build_dir/src/cmd/ordered/"
cp -- "$repo_dir/cmd/rclone-s3-gateway/main.go" "$build_dir/src/gateway-main.go"
mkdir -p -- "$(dirname -- "$output")"
(
  cd -- "$build_dir/src"
  if "$run_tests"; then
    go test -p 2 ./cmd/serve/s3 ./cmd/serve/s3/ordered ./vfs/vfscache/... ./vfs/vfscommon
    go vet -p 2 ./backend/drive ./cmd/serve/s3/ordered ./cmd/ordered
    go test -p 2 ./backend/drive -run '^TestOrderedRoot'
    go test -race -p 2 ./cmd/serve/s3/ordered
    go test -race -p 2 ./vfs/vfscache -run '^TestCacheMaximumDirtyAgeSurvivesReplacementAndMetadataReload$'
  fi
  go build -p 2 -trimpath \
    -ldflags '-X github.com/rclone/rclone/fs.Version=v1.76.0-rclone-s3-gateway' \
    -o "$build_dir/gateway" ./gateway-main.go
)
install -m 0755 -- "$build_dir/gateway" "$output"
"$output" version
