#!/bin/sh
# Installs Mistral Vibe into the sandbox user's home, checks that it runs and
# prints its version. Run by `bbraft-agents install mistral` (the provider is
# "mistral"; the harness is called Vibe).
#
# THIS SCRIPT DOWNLOADS AND INSTALLS THE REAL mistral-vibe. It is only an
# install definition: image builds copy it and never run it, and no test,
# check or e2e script calls it with the network (tests/agents_test.sh runs it
# against stand-ins for curl and uv).
#
# EVERY BYTE IS PINNED:
#   - uv 0.14.0 (the release tarball, its sha256 in sums/uv.txt), installed as
#     $HOME/.local/bin/uv; no installer script is run;
#   - Python $VIBE_PYTHON: the python-build-standalone build $PYTHON_BUILD,
#     which THIS SCRIPT downloads and checks against sums/python.txt (uv is not
#     trusted to check what it downloads). uv is then given a committed
#     python-downloads JSON (locks/mistral/python-downloads-<cpu>.json) that
#     lists only that build, with its sha256, so uv cannot pick a build or a
#     URL of its own, a file:// UV_PYTHON_INSTALL_MIRROR that holds only the
#     file the script downloaded (the mirror layout of the first KVM run, which
#     worked) and UV_PYTHON_DOWNLOADS=manual. It is installed with --no-bin
#     (nothing named python3.14 lands in ~/.local/bin);
#   - mistral-vibe 3.2.4 and its 96 dependencies from
#     locks/mistral/requirements-<cpu>.txt, the output of
#     `uv pip compile --generate-hashes`, installed with
#     `uv pip install --require-hashes --no-deps --only-binary :all:` into a
#     venv in $HOME/.local/share/bbraft-agents/mistral.d/<new> (staged, run,
#     then linked in as .../mistral; a venv is never moved), so every wheel is
#     checked against its sha256. $HOME/.local/bin/vibe links to the venv's.
#
# Every UV_*, PIP_* and npm_config_* variable of the environment is dropped
# (lib/common.sh) and uv reads no configuration file. An install of this
# version that is not ours (it does not resolve into .../mistral, or the
# requirements recorded there differ from the committed ones, as with an
# install by `uv tool install`) is replaced.
VIBE_VERSION=3.2.4
VIBE_PYTHON=3.14.11
PYTHON_BUILD=20261215

set -eu
here=$(cd "$(dirname "$0")" && pwd)
. "$here/lib/common.sh"

bin=$AGENTS_BIN/vibe
PATH=$AGENTS_BIN:$PATH
export PATH

# current BIN prints the version of that vibe, or nothing: the first word of
# the output of `vibe --version` that starts with a digit after an optional
# "v", as the agent server reads it.
current() {
	[ -x "$1" ] || return 0
	"$1" --version 2>/dev/null | awk '
		NR == 1 {
			for (i = 1; i <= NF; i++) {
				v = $i
				sub(/^[vV]+/, "", v)
				if (v ~ /^[0-9]/) { print v; exit }
			}
		}'
}

case $(uname -m) in
x86_64 | amd64) cpu=x86_64 ;;
aarch64 | arm64) cpu=aarch64 ;;
*) agents_die vibe "no requirements are recorded for $(uname -m)" ;;
esac
req=$here/locks/mistral/requirements-$cpu.txt
[ -f "$req" ] || agents_die vibe "$req is missing"

if [ "$(current "$bin")" = "$VIBE_VERSION" ] && agents_resolves_under "$bin" "$AGENTS_STATE/mistral" &&
	cmp -s "$req" "$AGENTS_STATE/mistral/requirements.txt"; then
	echo "vibe $VIBE_VERSION is already installed (ours, verified)"
	exit 0
fi

agents_need vibe curl tar sha256sum
echo "vibe install: uv $UV_VERSION, Python $VIBE_PYTHON, mistral-vibe $VIBE_VERSION"
agents_install_uv vibe

# The pinned Python build, checked before uv sees it. 33 MB: 300 s.
pyfile=cpython-$VIBE_PYTHON+$PYTHON_BUILD-$cpu-unknown-linux-gnu-install_only_stripped.tar.gz
pyurl=https://releases.astral.sh/github/python-build-standalone/releases/download/$PYTHON_BUILD/cpython-$VIBE_PYTHON%2B$PYTHON_BUILD-$cpu-unknown-linux-gnu-install_only_stripped.tar.gz
echo "vibe install: $pyfile (checked against sums/python.txt)"
agents_fetch_verified vibe "$pyurl" "$here/sums/python.txt" "$AGENTS_TMP" "$pyfile" 300
dl=$here/locks/mistral/python-downloads-$cpu.json
[ -f "$dl" ] || agents_die vibe "$dl is missing"
# the mirror: uv asks it for <build>/<name> and for the percent-encoded name
mirror=$AGENTS_TMP/mirror
mkdir -p "$mirror/$PYTHON_BUILD"
cp "$AGENTS_TMP/$pyfile" "$mirror/$PYTHON_BUILD/$pyfile"
ln -s "$pyfile" "$mirror/$PYTHON_BUILD/cpython-$VIBE_PYTHON%2B$PYTHON_BUILD-$cpu-unknown-linux-gnu-install_only_stripped.tar.gz"

# uv: no configuration file, Python only from the JSON and the mirror above, nothing downloaded on its own.
UV_NO_CONFIG=1
UV_PYTHON_PREFERENCE=only-managed
UV_PYTHON_DOWNLOADS=manual
UV_PYTHON_DOWNLOADS_JSON_URL=file://$dl
UV_PYTHON_INSTALL_MIRROR=file://$mirror
UV_PYTHON_INSTALL_DIR=$AGENTS_STATE/python
export UV_NO_CONFIG UV_PYTHON_PREFERENCE UV_PYTHON_DOWNLOADS UV_PYTHON_DOWNLOADS_JSON_URL UV_PYTHON_INSTALL_MIRROR UV_PYTHON_INSTALL_DIR
uv python install --no-bin "$VIBE_PYTHON" || agents_die vibe "uv could not install the pinned Python $VIBE_PYTHON"

new=$AGENTS_STATE/mistral.d/new.$$
mkdir -p "$AGENTS_STATE/mistral.d" "$AGENTS_BIN"
if ! uv venv --python "$VIBE_PYTHON" "$new"; then
	rm -rf "${new:?}"
	agents_die vibe "uv could not create a Python $VIBE_PYTHON environment"
fi
if ! uv pip install --python "$new/bin/python" --require-hashes --no-deps --only-binary :all: -r "$req"; then
	rm -rf "${new:?}"
	agents_die vibe "uv pip install failed (a hash mismatch is reported above); nothing was installed"
fi
cp "$req" "$new/requirements.txt"
if [ ! -x "$new/bin/vibe" ]; then
	rm -rf "${new:?}"
	agents_die vibe "$new/bin/vibe is missing after the install"
fi
staged=$(current "$new/bin/vibe")
if [ "$staged" != "$VIBE_VERSION" ]; then
	rm -rf "${new:?}"
	agents_die vibe "the staged program says '${staged:-nothing}', wanted $VIBE_VERSION"
fi
agents_swap_dir mistral "$new"
agents_link_bin mistral bin/vibe vibe

version=$(current "$bin")
if [ "$version" != "$VIBE_VERSION" ]; then
	agents_remove_install mistral vibe
	agents_die vibe "installed '${version:-nothing}', wanted $VIBE_VERSION"
fi
echo "vibe $version"
