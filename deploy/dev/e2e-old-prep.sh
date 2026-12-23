#!/usr/bin/env bash
# Builds what the "old" stages of e2e-p4.sh need, on a THROWAWAY KVM VM that has
# what images/build.sh and the Go toolchain need (network included), then runs
# the command given as arguments with the matching environment:
#
#   bash deploy/dev/e2e-old-prep.sh bash deploy/dev/e2e-p4.sh
#
# It takes a git archive (tar) of an older commit, the one before the guest took
# ApplyEnvironment (images/version v2), extracts it to a temporary directory and
# builds there:
#
#   <cache>/<commit>/image/ubuntu-24.04-v2   the old guest image (about 7 minutes)
#   <cache>/<commit>/bbraft-node             the old node, from the same tree
#
# and exports
#
#   E2E_OLD_IMAGE=<cache>/<commit>/image/ubuntu-24.04-v2   (env-old-guest)
#   E2E_OLD_NODE=<cache>/<commit>/bbraft-node              (env-old-node)
#
# The image is built with BBRAFT_IMAGE_OUT and BBRAFT_IMAGE_CACHE of its own, so
# images/out and images/.cache of the tree under test are not touched. Machines
# have no git history, so the archive is a file:
#
#   E2E_OLD_TAR    the archive (default .x1-old/<commit>.tar in the repository
#                  root; never committed)
#   E2E_OLD_COMMIT its commit id, only a name (default ccd8a53)
#   E2E_OLD_CACHE  where the results go (default ~/.cache/e2e-old); a second run
#                  with both results in place builds nothing
#
# That the node is old is shown, not assumed: its tree has no ApplyEnvironment
# (proto and sources), the binary has no such string, while the binary built from
# the tree under test does when it is there (bin/bbraft-node); e2e-p4.sh then
# proves it again on the wire (the node does not report the environment feature).
set -euo pipefail

commit=${E2E_OLD_COMMIT:-ccd8a53}
cache=${E2E_OLD_CACHE:-$HOME/.cache/e2e-old}
old_version=ubuntu-24.04-v2

die() {
  printf 'e2e-old-prep: %s\n' "$*" >&2
  exit 1
}

[ -f images/pins.sh ] && [ -f go.mod ] || die "run it from the repository root"
repo=$PWD
tar_file=${E2E_OLD_TAR:-$repo/.x1-old/$commit.tar}
for tool in go tar grep sha256sum; do
  command -v "$tool" >/dev/null 2>&1 || die "required program '$tool' is not installed"
done

dest=$cache/$commit
image=$dest/image/$old_version
node=$dest/bbraft-node

tmp=$(mktemp -d)
# rm_tree DIR removes a tree whose files Go made read-only (its module cache, in
# the image build's cache) and never fails the run: a leftover is not a result.
rm_tree() {
  chmod -R u+w -- "$@" 2>/dev/null || true
  rm -rf -- "$@" 2>/dev/null || true
}
trap 'rm_tree "$tmp"' EXIT

# old_node_ok: the node is there, runs, and has no ApplyEnvironment in it.
old_node_ok() {
  [ -x "$node" ] || return 1
  ! grep -aq ApplyEnvironment "$node"
}

if [ -d "$image" ] && old_node_ok; then
  echo "e2e-old-prep: $commit already built in $dest"
else
  [ -f "$tar_file" ] || die "the archive of $commit is not at $tar_file (set E2E_OLD_TAR)"
  src=$tmp/src
  mkdir -p "$src"
  tar -C "$src" -xf "$tar_file" || die "cannot extract $tar_file"
  [ -f "$src/images/build.sh" ] && [ -f "$src/go.mod" ] || die "$tar_file is not a tree of this repository"
  [ "$(tr -d '[:space:]' <"$src/images/version")" = "$old_version" ] ||
    die "the archive's images/version is not $old_version"
  # The tree is old: nothing in it knows ApplyEnvironment.
  if grep -rIlq ApplyEnvironment "$src/proto" "$src/internal" "$src/cmd" 2>/dev/null; then
    die "the archive already has ApplyEnvironment: it is not older than the environment feature"
  fi

  rm_tree "$dest"
  mkdir -p "$dest/image" "$tmp/image-cache"
  echo "e2e-old-prep: building the guest image of $commit"
  (cd "$src/images" && BBRAFT_IMAGE_OUT=$dest/image BBRAFT_IMAGE_CACHE=$tmp/image-cache bash ./build.sh) >"$tmp/image-build.log" 2>&1 ||
    { tail -n 40 "$tmp/image-build.log" >&2; die "the old guest image did not build"; }
  [ -d "$image" ] || die "$image is missing after the build"
  echo "e2e-old-prep: image $old_version ready after ${SECONDS}s"

  (cd "$src" && GOFLAGS=-modcacherw CGO_ENABLED=0 go build -o "$node" ./cmd/bbraft-node) >"$tmp/node-build.log" 2>&1 ||
    { tail -n 40 "$tmp/node-build.log" >&2; die "the old node did not build"; }
  old_node_ok || die "the old node is not old: it has ApplyEnvironment in it"
  echo "e2e-old-prep: bbraft-node of $commit ready after ${SECONDS}s"
fi

# The current node has it, when it is built: that the check means something.
if [ -x "$repo/bin/bbraft-node" ] && ! grep -aq ApplyEnvironment "$repo/bin/bbraft-node"; then
  echo "e2e-old-prep: warning: bin/bbraft-node has no ApplyEnvironment either, so the string check cannot tell old from new (the wire check of env-old-node still does)" >&2
fi

rm_tree "$tmp"
trap - EXIT
[ "$#" -gt 0 ] || exit 0
export E2E_OLD_IMAGE=$image
export E2E_OLD_NODE=$node
exec "$@"
