#!/usr/bin/env bash
# Regenerates pb/ (core, api, p2p, gotron/v1) from java-tron + proto/gotron/v1.
#
# Upstream source, in priority order:
#   1. $JAVATRON_DIR if set
#   2. GitHub tarball of the pinned java-tron commit
#
# The three upstream trees are staged into one buf input mirroring their
# import paths (core/, api/, p2p/), so that:
#   - api/*.proto and gotron/v1/stream.proto resolve import "core/Tron.proto"
#   - p2p/Discover.proto (package p2p, -> pb/p2p) never overwrites
#     core/Discover.proto (-> pb/core): they are distinct proto paths.
# In the staged copy only, p2p's bare import "Discover.proto" is rewritten
# to "p2p/Discover.proto"; upstream files are never modified.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

PINNED_JAVATRON_COMMIT=7eef75b2bad93c41cf5ffb1df90f376cf29b781a
BUF_VERSION=v1.66.1

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# --- locate java-tron -------------------------------------------------------
JAVATRON_DIR="${JAVATRON_DIR:-}"
if [ -z "$JAVATRON_DIR" ]; then
  mkdir -p "$tmp/java-tron"
  tarball="https://github.com/tronprotocol/java-tron/archive/$PINNED_JAVATRON_COMMIT.tar.gz"
  echo "proto-gen: fetching $tarball" >&2
  curl -fsSL "$tarball" | tar -xz -C "$tmp/java-tron" --strip-components=1
  JAVATRON_DIR="$tmp/java-tron"
fi
test -f "$JAVATRON_DIR/protocol/src/main/protos/core/Tron.proto"
test -f "$JAVATRON_DIR/p2p/src/main/proto/Connect.proto"

actual_commit=$(git -C "$JAVATRON_DIR" rev-parse HEAD 2>/dev/null || true)
if [ -n "$actual_commit" ] && [ "$actual_commit" != "$PINNED_JAVATRON_COMMIT" ]; then
  echo "proto-gen: warning: JAVATRON_DIR is at $actual_commit, pinned is $PINNED_JAVATRON_COMMIT" >&2
fi

# --- stage one combined input tree ------------------------------------------
src="$tmp/src"
mkdir -p "$src/p2p" "$src/gotron"
cp -R "$JAVATRON_DIR/protocol/src/main/protos/core" "$src/core"
cp -R "$JAVATRON_DIR/protocol/src/main/protos/api" "$src/api"
cp "$JAVATRON_DIR"/p2p/src/main/proto/*.proto "$src/p2p/"
# p2p Connect.proto imports bare "Discover.proto"; stage it under the
# p2p/ prefix so both Discover.proto files coexist as distinct paths.
sed -i 's#import "Discover.proto"#import "p2p/Discover.proto"#' "$src/p2p/Connect.proto"
cp -R proto/gotron/v1 "$src/gotron/v1"

# --- buf ---------------------------------------------------------------------
if command -v buf >/dev/null 2>&1; then
  buf=(buf)
elif [ -x "$HOME/go/bin/buf" ]; then
  buf=("$HOME/go/bin/buf")
else
  buf=(go run "github.com/bufbuild/buf/cmd/buf@$BUF_VERSION")
fi

mkdir -p "$tmp/gen"
"${buf[@]}" generate --template buf.gen.yaml -o "$tmp/gen" "$src"

# --- verify, then swap pb/ atomically ---------------------------------------
for f in \
  pb/core/Tron.pb.go \
  pb/core/Discover.pb.go \
  pb/api/api_grpc.pb.go \
  pb/api/zksnark_grpc.pb.go \
  pb/p2p/Connect.pb.go \
  pb/p2p/Discover.pb.go \
  pb/gotron/v1/stream_grpc.pb.go \
  pb/gotron/v1/admin_grpc.pb.go; do
  test -s "$tmp/gen/$f"
done
test -s "$tmp/gen/pb/core/account_contract.pb.go"

# Swap via renames on the repo filesystem (never leave a missing pb/).
newpb=".pb.new.$$"
oldpb=".pb.old.$$"
trap 'rm -rf "$tmp" "$newpb"' EXIT
mv "$tmp/gen/pb" "$newpb"
if [ -e pb ]; then
  mv pb "$oldpb"
fi
if ! mv "$newpb" pb; then
  [ -e "$oldpb" ] && mv "$oldpb" pb
  exit 1
fi
rm -rf "$oldpb"
echo "proto-gen: regenerated pb/{core,api,p2p,gotron/v1} from $JAVATRON_DIR"
