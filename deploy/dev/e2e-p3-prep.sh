#!/usr/bin/env bash
# Installs what the vite and acme stages of e2e-p3.sh need on a THROWAWAY VM
# that has the rest (Go, curl, jq, Postgres, QEMU, garage), then runs the command
# given as arguments with the matching environment and ~/bin on PATH:
#
#   bash deploy/dev/e2e-p3-prep.sh bash deploy/dev/e2e-p3.sh
#
# Everything goes under $HOME and is pinned; what is already there in the right
# version is kept, so a second run is quick:
#
#   ~/bin/pebble, ~/bin/pebble-challtestsrv   the test ACME authority
#   ~/pebble/test                             its CA, configuration, certificates
#   ~/vite-cache/node_modules                 Vite, for a guest without a registry
#   ~/.cache/e2e-p3-node                      the guest image's Node, only when the
#                                             VM has no Node that Vite supports
#
# The guest image is not built here: the image stage of e2e-p3.sh does that.
set -euo pipefail

pebble_version=v2.10.3
vite_version=8.4.2
pebble_dir=$HOME/pebble
vite_cache=$HOME/vite-cache

die() {
  printf 'e2e-p3-prep: %s\n' "$*" >&2
  exit 1
}

# The command finds its tools there too. Last, so ~/bin replaces no system tool.
export PATH=$PATH:$HOME/bin

[ -f images/pins.sh ] && [ -f go.mod ] || die "run it from the repository root"
for tool in go curl jq tar xz sha256sum; do
  command -v "$tool" >/dev/null 2>&1 || die "required program '$tool' is not installed"
done
command -v garage >/dev/null 2>&1 ||
  die "garage, the object store e2e-p3.sh starts, is neither on PATH nor in $HOME/bin; this script does not install it"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# prep_tool_ok NAME: ~/bin/NAME is built from the pinned pebble module.
prep_tool_ok() {
  local info
  info=$(go version -m "$HOME/bin/$1" 2>/dev/null) || return 1
  awk -v v="$pebble_version" \
    '$1 == "mod" && $2 == "github.com/letsencrypt/pebble/v2" && $3 == v { ok = 1 } END { exit !ok }' <<<"$info"
}

prep_pebble() {
  local cmd src
  mkdir -p "$HOME/bin"
  for cmd in pebble pebble-challtestsrv; do
    prep_tool_ok "$cmd" ||
      GOFLAGS='' GOBIN="$HOME/bin" go install "github.com/letsencrypt/pebble/v2/cmd/$cmd@$pebble_version"
    prep_tool_ok "$cmd" || die "$cmd is not $pebble_version after its installation"
  done
  # The test directory comes from the same, checksummed module.
  src=$(cd "$tmp" && GOFLAGS='' go mod download -json "github.com/letsencrypt/pebble/v2@$pebble_version" | jq -er .Dir)
  mkdir -p "$pebble_dir"
  rm -rf "$pebble_dir/test"
  cp -r "$src/test" "$pebble_dir/"
  chmod -R u+w "$pebble_dir/test"
  [ -s "$pebble_dir/test/certs/localhost/cert.pem" ] || die "pebble's module has no test certificate"
}

# prep_node_ok: node and npm are there, and Vite 8 supports this Node
# (^20.19.0 || >=22.12.0). npm skips Vite's native packages on an older one
# without an error, and the dev server then fails in the guest.
prep_node_ok() {
  command -v npm >/dev/null 2>&1 || return 1
  node -e 'const [a, b] = process.versions.node.split(".").map(Number);
    process.exit((a === 20 && b >= 19) || (a === 22 && b >= 12) || a > 22 ? 0 : 1)' 2>/dev/null
}

# prep_node puts the guest image's pinned Node first on PATH.
prep_node() {
  local url sha version dir
  # shellcheck source=images/pins.sh
  version=$(source images/pins.sh && printf %s "$NODE_VERSION")
  # shellcheck source=images/pins.sh
  url=$(source images/pins.sh && printf %s "$NODE_URL")
  # shellcheck source=images/pins.sh
  sha=$(source images/pins.sh && printf %s "$NODE_SHA256")
  dir=$HOME/.cache/e2e-p3-node/$version
  if [ ! -x "$dir/bin/node" ]; then
    curl -fsSL --retry 5 -o "$tmp/node.tar.xz" "$url"
    printf '%s  %s\n' "$sha" "$tmp/node.tar.xz" | sha256sum -c --status || die "Node's archive has the wrong checksum"
    rm -rf "$dir"
    mkdir -p "$dir"
    tar -C "$dir" --strip-components=1 -xJf "$tmp/node.tar.xz"
  fi
  PATH=$dir/bin:$PATH
  prep_node_ok || die "the pinned Node $version does not run"
}

# prep_vite_ok: the cache holds the pinned Vite and its native parts load.
prep_vite_ok() {
  [ "$(jq -r '.version // empty' "$vite_cache/node_modules/vite/package.json" 2>/dev/null)" = "$vite_version" ] &&
    (cd "$vite_cache" && node -e 'import("vite").then(() => process.exit(0), () => process.exit(1))')
}

prep_vite() {
  prep_node_ok || prep_node
  if ! prep_vite_ok; then
    rm -rf "$vite_cache"
    mkdir -p "$vite_cache"
    printf '{"private": true}\n' >"$vite_cache/package.json"
    (cd "$vite_cache" && npm install --no-audit --no-fund --no-progress --ignore-scripts "vite@$vite_version" >"$tmp/npm.log" 2>&1) ||
      { tail -n 30 "$tmp/npm.log" >&2; die "npm could not install vite $vite_version"; }
    prep_vite_ok || die "vite $vite_version was installed but does not load"
  fi
}

# The subshell keeps a Node installed for npm out of the command's PATH.
prep_pebble
echo "e2e-p3-prep: pebble $pebble_version ready after ${SECONDS}s"
(prep_vite)
echo "e2e-p3-prep: vite $vite_version ready after ${SECONDS}s"

rm -rf "$tmp"
trap - EXIT
[ "$#" -gt 0 ] || exit 0
export BBRAFT_TEST_PEBBLE_DIR=$pebble_dir
export BBRAFT_TEST_VITE_VERSION=$vite_version
export BBRAFT_TEST_VITE_CACHE=$vite_cache
exec "$@"
