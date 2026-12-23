# Shared by the install scripts of images/agents (sourced, never run on its own).
#
# THE RULE: a harness install fetches exact artifacts and checks a sum recorded
# in this repository (sums/<name>.txt, sha256sum format, or the integrity fields
# of a committed npm lockfile in locks/<name>/); a mismatch fails the install
# before anything is unpacked or run. No vendor install script is executed.
# What is installed is verified twice: before it is put in place (the new
# install is staged, checked and only then swapped in, so a failure keeps a
# working old install), and again by every later run ("installed" means
# "installed by us and verified", never just "a program of that version is
# there": see agents_stamp_ok and agents_npm_ok).
#
# The caller sets `here` (the directory of its own script, where sums/, locks/
# and lib/ are) before sourcing this file. Nothing here reads a version, a
# prefix or a directory from the environment; the environment is cleaned of the
# variables that steer uv, pip and npm.

# AGENTS_TMP is this install's scratch directory; it is removed when the script
# ends, however it ends. dash runs no EXIT trap on a signal, hence the second
# trap: a signal ends the script with status 1, which runs the first.
AGENTS_TMP=$(mktemp -d)
trap 'rm -rf "${AGENTS_TMP:?}"' EXIT
trap 'exit 1' INT TERM HUP

# Everything installed is under these (HOME is the sandbox user's).
AGENTS_STATE=$HOME/.local/share/bbraft-agents
AGENTS_BIN=$HOME/.local/bin

# A user's or a process's uv, pip or npm settings (indexes, mirrors, caches,
# python downloads) must not change what is installed.
for _ce_v in $(env | sed -n 's/^\(\(UV\|PIP\|NPM_CONFIG\|npm_config\)_[A-Za-z0-9_]*\)=.*/\1/p'); do
	unset "$_ce_v"
done

# The pinned uv (sums/uv.txt). Set after the loop above, which drops every UV_*.
UV_VERSION=0.14.0

# agents_die NAME MESSAGE: the install failed.
agents_die() {
	echo "$1 install: $2" >&2
	exit 1
}

# agents_arch prints the CPU name the harness vendors use: x64 or arm64.
agents_arch() {
	case $(uname -m) in
	x86_64 | amd64) echo x64 ;;
	aarch64 | arm64) echo arm64 ;;
	*) return 1 ;;
	esac
}

# agents_need NAME TOOL...: every tool is on the PATH.
agents_need() {
	_need_name=$1
	shift
	for _need_tool in "$@"; do
		command -v "$_need_tool" >/dev/null 2>&1 || agents_die "$_need_name" "$_need_tool is not installed"
	done
}

# agents_sum_line SUMS FILE prints the line of the sums file that names FILE.
agents_sum_line() {
	awk -v f="$2" '$2 == f || $2 == "*" f { print; exit }' "$1"
}

# agents_check NAME SUMS DIR FILE: DIR/FILE against the line of the sums file
# SUMS that names FILE. Exits with the checksum message when the file has no
# recorded sum or the sum differs; the file is removed first, so nothing
# unverified stays behind.
agents_check() {
	_ck_name=$1 _ck_sums=$2 _ck_dir=$3 _ck_file=$4
	[ -f "$_ck_sums" ] || agents_die "$_ck_name" "the sums file $_ck_sums is missing"
	_ck_line=$(agents_sum_line "$_ck_sums" "$_ck_file")
	if [ -z "$_ck_line" ]; then
		rm -f "${_ck_dir:?}/$_ck_file"
		agents_die "$_ck_name" "checksum: no recorded sum for $_ck_file in $_ck_sums (a version that is not pinned in this image is not installed)"
	fi
	printf '%s\n' "$_ck_line" >"$_ck_dir/$_ck_file.sum"
	if ! (cd "$_ck_dir" && sha256sum -c "$_ck_file.sum") >/dev/null 2>&1; then
		_ck_got=$(sha256sum "$_ck_dir/$_ck_file" 2>/dev/null | cut -d' ' -f1)
		rm -f "${_ck_dir:?}/$_ck_file"
		agents_die "$_ck_name" "checksum mismatch for $_ck_file: recorded ${_ck_line%% *}, got ${_ck_got:-nothing}; nothing was installed"
	fi
}

# agents_fetch_verified NAME URL SUMS DIR FILE MAXSECS: downloads URL to
# DIR/FILE (https only, TLS 1.2 or later, no curlrc, 30 s to connect, MAXSECS
# for the whole transfer, 2 retries), then agents_check. MAXSECS is sized per
# artifact by the caller (about 1 MB/s of its size, at least 300).
agents_fetch_verified() {
	_fv_name=$1 _fv_url=$2 _fv_sums=$3 _fv_dir=$4 _fv_file=$5 _fv_max=${6:-300}
	if ! curl -q -fsSL --proto '=https' --tlsv1.2 --connect-timeout 30 --max-time "$_fv_max" --retry 2 -o "$_fv_dir/$_fv_file" "$_fv_url"; then
		rm -f "${_fv_dir:?}/$_fv_file"
		agents_die "$_fv_name" "could not download $_fv_url"
	fi
	agents_check "$_fv_name" "$_fv_sums" "$_fv_dir" "$_fv_file"
}

# agents_stamp_ok NAME SUMS FILE: this install was made by us from the archive
# FILE whose committed sum is still the recorded one. The stamp is written by
# agents_stamp_write after a verified install; an install by an older installer
# or a vendor script has none.
agents_stamp_ok() {
	_so_line=$(agents_sum_line "$2" "$3")
	[ -n "$_so_line" ] && [ -f "$AGENTS_STATE/stamps/$1" ] && [ "$(cat "$AGENTS_STATE/stamps/$1")" = "$_so_line" ]
}

# agents_stamp_write NAME SUMS FILE: records the committed sum line of FILE.
agents_stamp_write() {
	mkdir -p "$AGENTS_STATE/stamps"
	agents_sum_line "$2" "$3" >"$AGENTS_STATE/stamps/$1"
}

# agents_resolves_under PATH DIR: PATH, with every link followed, is inside DIR.
agents_resolves_under() {
	_ru_p=$(readlink -f "$1" 2>/dev/null) || return 1
	_ru_d=$(readlink -f "$2" 2>/dev/null) || return 1
	case $_ru_p in
	"$_ru_d"/*) return 0 ;;
	esac
	return 1
}

# agents_swap_dir NAME DIR: makes $AGENTS_STATE/NAME a link to DIR (which is
# $AGENTS_STATE/NAME.d/<something>, checked by the caller) and removes the
# other directories of NAME.d. Paths inside a Python venv are absolute, so a
# directory is never moved: only this link is.
agents_swap_dir() {
	_sw_link=$AGENTS_STATE/$1
	if [ -d "$_sw_link" ] && [ ! -L "$_sw_link" ]; then
		# an install by an earlier layout: a real directory
		mv "$_sw_link" "$AGENTS_STATE/$1.d/legacy.$$"
	fi
	ln -s "$2" "$_sw_link.new.$$"
	mv -T "$_sw_link.new.$$" "$_sw_link"
	for _sw_d in "$AGENTS_STATE/$1.d"/*; do
		[ -e "$_sw_d" ] || continue
		[ "$_sw_d" = "$2" ] || rm -rf "${_sw_d:?}"
	done
}

# agents_link_bin NAME REL LINK: $AGENTS_BIN/LINK -> $AGENTS_STATE/NAME/REL.
agents_link_bin() {
	mkdir -p "$AGENTS_BIN"
	ln -sfn "$AGENTS_STATE/$1/$2" "$AGENTS_BIN/$3"
}

# agents_remove_install NAME LINK: takes an install that failed its check away.
agents_remove_install() {
	rm -f "${AGENTS_BIN:?}/$2" "${AGENTS_STATE:?}/stamps/$1" "${AGENTS_STATE:?}/$1"
	rm -rf "${AGENTS_STATE:?}/$1.d"
}

# agents_npm_ok NAME BIN: BIN in $AGENTS_BIN is the npm install of locks/NAME/
# made by us: it resolves into $AGENTS_STATE/NAME and the lockfile and
# package.json there are byte-equal to the committed ones.
agents_npm_ok() {
	_no_lock=$here/locks/$1
	agents_resolves_under "$AGENTS_BIN/$2" "$AGENTS_STATE/$1" &&
		cmp -s "$_no_lock/package-lock.json" "$AGENTS_STATE/$1/package-lock.json" &&
		cmp -s "$_no_lock/package.json" "$AGENTS_STATE/$1/package.json"
}

# agents_npm_stage NAME BIN: installs the npm package of locks/NAME/ (its
# package.json and package-lock.json, every package with its integrity) with
# `npm ci --ignore-scripts` into a new directory, away from the current
# install. Sets AGENTS_STAGED to the directory, whose node_modules/.bin/BIN the
# caller checks before agents_npm_commit. npm reads no user or global config,
# uses the public registry and keeps optional dependencies (codex's platform
# binary is one).
agents_npm_stage() {
	_nl_name=$1 _nl_bin=$2
	_nl_lock=$here/locks/$_nl_name
	[ -f "$_nl_lock/package.json" ] && [ -f "$_nl_lock/package-lock.json" ] ||
		agents_die "$_nl_name" "the lockfile $_nl_lock/package-lock.json is missing"
	agents_need "$_nl_name" npm
	AGENTS_STAGED=$AGENTS_STATE/$_nl_name.d/new.$$
	mkdir -p "$AGENTS_STAGED"
	# two empty config files, different ones: npm refuses the same file as user and global config
	: >"$AGENTS_TMP/npmrc-user"
	: >"$AGENTS_TMP/npmrc-global"
	cp "$_nl_lock/package.json" "$_nl_lock/package-lock.json" "$AGENTS_STAGED/"
	echo "$_nl_name install: npm ci from the committed lockfile (every package checked against its integrity)"
	if ! (cd "$AGENTS_STAGED" && npm ci --ignore-scripts --include=optional --userconfig "$AGENTS_TMP/npmrc-user" --globalconfig "$AGENTS_TMP/npmrc-global" \
		--registry https://registry.npmjs.org/ --no-fund --no-audit --loglevel=error); then
		rm -rf "${AGENTS_STAGED:?}"
		agents_die "$_nl_name" "npm ci failed (an integrity mismatch is reported as EINTEGRITY above); nothing was installed"
	fi
	if [ ! -x "$AGENTS_STAGED/node_modules/.bin/$_nl_bin" ]; then
		rm -rf "${AGENTS_STAGED:?}"
		agents_die "$_nl_name" "node_modules/.bin/$_nl_bin is missing after npm ci"
	fi
}

# agents_npm_commit NAME BIN: the staged install becomes the install, and BIN
# links to it.
agents_npm_commit() {
	agents_swap_dir "$1" "$AGENTS_STAGED"
	agents_link_bin "$1" "node_modules/.bin/$2" "$2"
}

# agents_install_uv NAME: installs the pinned uv (sums/uv.txt) as
# $AGENTS_BIN/uv and uvx, staged and checked before it replaces anything. An
# earlier uv is kept only when it is the one we installed from that archive
# (its stamp matches the committed sum); astral's own installer leaves a uv of
# the same version, and that one is replaced.
agents_install_uv() {
	_uv_name=$1
	case $(uname -m) in
	x86_64 | amd64) _uv_cpu=x86_64 ;;
	aarch64 | arm64) _uv_cpu=aarch64 ;;
	*) agents_die "$_uv_name" "uv has no build for $(uname -m)" ;;
	esac
	_uv_file=uv-$UV_VERSION-$_uv_cpu-unknown-linux-gnu.tar.gz
	if agents_stamp_ok uv "$here/sums/uv.txt" "$_uv_file" && [ -x "$AGENTS_BIN/uv" ] &&
		[ "$("$AGENTS_BIN/uv" --version 2>/dev/null | awk '{ print $2; exit }')" = "$UV_VERSION" ]; then
		return 0
	fi
	agents_need "$_uv_name" curl tar sha256sum
	_uv_tmp=$AGENTS_TMP/uv
	mkdir -p "$_uv_tmp/x" "$AGENTS_BIN"
	# the URL's file name has no version; the sums file (and the local name) has
	agents_fetch_verified "$_uv_name" "https://github.com/astral-sh/uv/releases/download/$UV_VERSION/uv-$_uv_cpu-unknown-linux-gnu.tar.gz" \
		"$here/sums/uv.txt" "$_uv_tmp" "$_uv_file" 300
	tar -xzf "$_uv_tmp/$_uv_file" -C "$_uv_tmp/x" --strip-components=1 ||
		agents_die "$_uv_name" "could not unpack $_uv_file"
	[ "$("$_uv_tmp/x/uv" --version 2>/dev/null | awk '{ print $2; exit }')" = "$UV_VERSION" ] ||
		agents_die "$_uv_name" "the uv in $_uv_file does not say $UV_VERSION"
	install -m 0755 "$_uv_tmp/x/uv" "$AGENTS_BIN/.uv.new.$$"
	mv -f "$AGENTS_BIN/.uv.new.$$" "$AGENTS_BIN/uv"
	if [ -f "$_uv_tmp/x/uvx" ]; then
		install -m 0755 "$_uv_tmp/x/uvx" "$AGENTS_BIN/.uvx.new.$$"
		mv -f "$AGENTS_BIN/.uvx.new.$$" "$AGENTS_BIN/uvx"
	fi
	agents_stamp_write uv "$here/sums/uv.txt" "$_uv_file"
}
