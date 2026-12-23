#!/usr/bin/env bash
# Regression for agents/bbraft-agents (the dispatcher of the harness install
# scripts) with stand-in install scripts: it never runs a real installer.
#
# Covers: a known provider runs its script, an unknown one and a bad command
# line exit 2, and a provider listed in BBRAFT_AGENTS_DENY (aliases, any case,
# spaces; claude, codex, kimi, mistral, opencode, pi and prime) exits 3 without running its script while
# others still run. The stand-in scripts replace the real ones (agents/*.sh),
# which are never run here.
#
# Second part: the REAL install scripts run against stand-ins for curl, npm and
# uv that serve fixed bytes from a directory, so no network is used and no
# harness is installed: with matching sums every install completes (the
# binary is in its place, the version is printed), and with one sum changed,
# or the served bytes changed, it fails with the checksum message and the
# binary is not there. Also checked: the committed lockfiles hold an integrity
# for every package, the committed sum files name every artifact the scripts
# fetch, and claude (npm ci from its lock, then only its own install script) is
# checked like codex and pi, with a stand-in whose claude does not run until
# that one `npm rebuild` has run.
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
dispatcher="$script_dir/agents/bbraft-agents"
tmp=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-agents-test.XXXXXX")
trap 'rm -rf "$tmp"' EXIT

failures=0
pass() { printf 'PASS %s\n' "$*"; }
fail() {
	printf 'FAIL %s\n' "$*" >&2
	failures=$((failures + 1))
}

mkdir "$tmp/agents"
for p in claude codex kimi mistral opencode pi prime; do
	printf '#!/bin/sh\necho "stand-in install of %s" >> "$BBRAFT_AGENTS_TEST_LOG"\n' "$p" >"$tmp/agents/$p.sh"
done
export BBRAFT_AGENTS_DIR="$tmp/agents"
export BBRAFT_AGENTS_TEST_LOG="$tmp/log"
: >"$tmp/log"

# run <deny> <args...>: prints the exit status; the dispatcher's stderr goes to
# $tmp/err.
run() {
	local deny=$1
	shift
	set +e
	BBRAFT_AGENTS_DENY="$deny" "$dispatcher" "$@" 2>"$tmp/err"
	local status=$?
	set -e
	echo "$status"
}

expect() {
	local name=$1 want=$2 got=$3
	if [ "$got" = "$want" ]; then
		pass "$name"
	else
		fail "$name: exit $got, want $want"
	fi
}

expect "known provider runs" 0 "$(run "" install claude)"
if [ "$(wc -l <"$tmp/log")" = 1 ]; then pass "its script ran once"; else fail "its script did not run once"; fi
expect "unknown provider" 2 "$(run "" install nosuch)"
expect "no arguments" 2 "$(run "")"
expect "wrong verb" 2 "$(run "" remove claude)"
expect "bad name" 2 "$(run "" install ../claude)"

: >"$tmp/log"
expect "denied provider" 3 "$(run "claude" install claude)"
if grep -q 'disabled in this sandbox' "$tmp/err"; then pass "denied provider says why"; else fail "denied provider says nothing"; fi
expect "denied alias, case, spaces" 3 "$(run "pi, Claude-Code ,x" install claude)"
expect "other provider is not denied" 0 "$(run "claude" install codex)"
expect "unrelated list" 0 "$(run "pi,kimi" install claude)"
expect "denied opencode, case, spaces" 3 "$(run "pi, OpenCode " install opencode)"
expect "claude denied does not deny opencode" 0 "$(run "claude" install opencode)"
expect "denied codex, case, spaces" 3 "$(run " CODEX ,pi" install codex)"
expect "opencode denied does not deny codex" 0 "$(run "opencode" install codex)"
expect "denied pi, case, spaces" 3 "$(run " PI ,x" install pi)"
expect "denied prime by its canonical name" 3 "$(run "prime-agent" install prime)"
expect "denied prime by its alias, case, spaces" 3 "$(run "x, Prime " install prime)"
expect "prime denied does not deny pi" 0 "$(run "prime" install pi)"
expect "pi denied does not deny prime" 0 "$(run "pi" install prime)"
expect "denied mistral, case, spaces" 3 "$(run "x, Mistral " install mistral)"
expect "pi denied does not deny mistral" 0 "$(run "pi" install mistral)"
expect "denied kimi by its canonical name" 3 "$(run "kimi" install kimi)"
expect "denied kimi by its alias, case, spaces" 3 "$(run "x, Kimi-Code " install kimi)"
expect "kimi denied does not deny mistral" 0 "$(run "kimi" install mistral)"
expect "pi denied does not deny kimi" 0 "$(run "pi" install kimi)"
if [ "$(wc -l <"$tmp/log")" = 9 ] && [ "$(grep -c 'install of claude' "$tmp/log")" = 1 ] &&
	[ "$(grep -c 'install of codex' "$tmp/log")" = 2 ] && [ "$(grep -c 'install of opencode' "$tmp/log")" = 1 ] &&
	[ "$(grep -c 'install of pi' "$tmp/log")" = 1 ] && [ "$(grep -c 'install of prime' "$tmp/log")" = 1 ] &&
	[ "$(grep -c 'install of mistral' "$tmp/log")" = 2 ] && [ "$(grep -c 'install of kimi' "$tmp/log")" = 1 ]; then
	pass "denied installs did not run their script"
else
	fail "unexpected install log: $(cat "$tmp/log")"
fi

# Aliases and canonical names reach their script (the deny check and the lookup use the same names).
: >"$tmp/log"
expect "canonical name prime-agent installs (prime.sh)" 0 "$(run "" install prime-agent)"
expect "alias kimi-code installs (kimi.sh)" 0 "$(run "" install kimi-code)"
expect "alias claude-code installs (claude.sh)" 0 "$(run "" install claude-code)"
expect "alias prime installs" 0 "$(run "" install prime)"
if [ "$(grep -c 'install of prime$' "$tmp/log")" = 2 ] && [ "$(grep -c 'install of kimi$' "$tmp/log")" = 1 ] && [ "$(grep -c 'install of claude$' "$tmp/log")" = 1 ]; then pass "each name ran its own script"; else fail "unexpected install log: $(cat "$tmp/log")"; fi
expect "antigravity has no script" 2 "$(run "" install antigravity)"
expect "its alias agy has none either" 2 "$(run "" install agy)"
if grep -q 'unknown provider' "$tmp/err"; then pass "an unknown script says unknown provider"; else fail "no unknown provider message"; fi
: >"$tmp/log"
expect "denied alias kimi-code, installed by its alias" 3 "$(run "kimi" install kimi-code)"
expect "denied canonical prime-agent, installed by its alias prime" 3 "$(run "prime-agent" install prime)"
expect "denied alias prime, installed by the canonical name" 3 "$(run "prime" install prime-agent)"
expect "denied claude-code, installed by claude" 3 "$(run "claude-code" install claude)"
if [ ! -s "$tmp/log" ]; then pass "no denied install ran its script"; else fail "a denied install ran: $(cat "$tmp/log")"; fi

# ---------------------------------------------------------------------------
# The pinned installers against stand-ins.
# ---------------------------------------------------------------------------
: "${tmp:?}"
agents_src="$script_dir/agents"
fx="$tmp/fixtures"
stand="$tmp/standins"
mkdir -p "$fx" "$stand"

# version_of SCRIPT VAR: the pinned version a script sets.
version_of() { sed -n "s/^$2=\([0-9][0-9.]*\)\$/\1/p" "$1" | head -n 1; }
oc_ver=$(version_of "$agents_src/opencode.sh" OPENCODE_VERSION)
kimi_ver=$(version_of "$agents_src/kimi.sh" KIMI_VERSION)
prime_ver=$(version_of "$agents_src/prime.sh" PRIME_VERSION)
codex_ver=$(version_of "$agents_src/codex.sh" CODEX_VERSION)
pi_ver=$(version_of "$agents_src/pi.sh" PI_VERSION)
claude_ver=$(version_of "$agents_src/claude.sh" CLAUDE_VERSION)
vibe_ver=$(version_of "$agents_src/mistral.sh" VIBE_VERSION)
py_ver=$(version_of "$agents_src/mistral.sh" VIBE_PYTHON)
py_build=$(sed -n 's/^PYTHON_BUILD=\([0-9]*\)$/\1/p' "$agents_src/mistral.sh")
uv_ver=$(sed -n 's/^UV_VERSION=\(.*\)$/\1/p' "$agents_src/lib/common.sh")
for v in "$oc_ver" "$kimi_ver" "$prime_ver" "$codex_ver" "$pi_ver" "$claude_ver" "$vibe_ver" "$py_ver" "$py_build" "$uv_ver"; do
	[ -n "$v" ] || {
		fail "a pinned version could not be read from the install scripts"
		break
	}
done

# mk_prog FILE NAME VERSION [NOTE]: a program that prints its own version.
mk_prog() {
	printf '#!/bin/sh\necho "%s %s %s"\n' "$2" "$3" "${4:-}" >"$1"
	chmod 0755 "$1"
}
# mk_fixtures DIR [VERSION]: the archives of every download. Their programs say the pinned versions, or VERSION for
# all of them when a case wants a program that says another one.
mk_fixtures() {
	local out=$1 t c d vo=$oc_ver vk=$kimi_ver vp=$prime_ver vv=$vibe_ver
	if [ -n "${2:-}" ]; then vo=$2 vk=$2 vp=$2 vv=$2; fi
	mkdir -p "$out"
	for t in linux-x64 linux-x64-baseline linux-arm64; do
		d="${tmp:?}/mk-oc-$t"
		rm -rf "$d"
		mkdir -p "$d/package/bin"
		mk_prog "$d/package/bin/opencode" opencode "$vo"
		tar -czf "$out/cli-$t-$oc_ver.tgz" -C "$d" package
	done
	for t in x64 arm64; do
		d="${tmp:?}/mk-kimi-$t"
		mkdir -p "$d"
		mk_prog "$d/kimi" kimi "$vk"
		tar -czf "$out/kimi-code-linux-$t-$kimi_ver.tar.gz" -C "$d" kimi
		cp "$out/kimi-code-linux-$t-$kimi_ver.tar.gz" "$out/kimi-code-linux-$t.tar.gz" # the URL has no version in its name
		d="${tmp:?}/mk-prime-$t"
		mkdir -p "$d"
		mk_prog "$d/prime-agent" prime-agent "$vp"
		tar -czf "$out/prime-agent-$prime_ver-linux-$t.tar.gz" -C "$d" prime-agent
	done
	for c in x86_64 aarch64; do
		printf 'stand-in python %s\n' "$c" >"$out/cpython-$py_ver+$py_build-$c-unknown-linux-gnu-install_only_stripped.tar.gz"
		cp "$out/cpython-$py_ver+$py_build-$c-unknown-linux-gnu-install_only_stripped.tar.gz" "$out/cpython-$py_ver%2B$py_build-$c-unknown-linux-gnu-install_only_stripped.tar.gz"
		d="${tmp:?}/mk-uv-$c/uv-$c-unknown-linux-gnu"
		rm -rf "${tmp:?}/mk-uv-$c"
		mkdir -p "$d"
		cat >"$d/uv" <<EOF
#!/bin/sh
# stand-in uv: records what it was asked (and the settings in its environment), fails only the step FAKE_UV_FAIL names,
# creates a venv holding a vibe stand-in
echo "uv \$* [mirror=\${UV_PYTHON_INSTALL_MIRROR:-} json=\${UV_PYTHON_DOWNLOADS_JSON_URL:-} downloads=\${UV_PYTHON_DOWNLOADS:-} noconfig=\${UV_NO_CONFIG:-} index=\${UV_INDEX_URL:-}]" >>"\$BBRAFT_AGENTS_TEST_LOG"
case "\$1" in
--version) echo "uv $uv_ver (stand-in)" ;;
python)
	[ "\${FAKE_UV_FAIL:-}" != python ] || exit 1
	[ -f "\${UV_PYTHON_INSTALL_MIRROR#file://}/$py_build/cpython-$py_ver+$py_build-$c-unknown-linux-gnu-install_only_stripped.tar.gz" ] || exit 1
	;;
venv)
	[ "\${FAKE_UV_FAIL:-}" != venv ] || exit 1
	for last; do :; done
	mkdir -p "\$last/bin"
	printf '#!/bin/sh\necho "vibe $vv"\n' >"\$last/bin/vibe"
	chmod 0755 "\$last/bin/vibe"
	;;
pip) [ "\${FAKE_UV_FAIL:-}" != pip ] || { echo "error: hash mismatch (stand-in uv)" >&2; exit 1; } ;;
esac
EOF
		chmod 0755 "$d/uv"
		tar -czf "$out/uv-$uv_ver-$c-unknown-linux-gnu.tar.gz" -C "${tmp:?}/mk-uv-$c" "uv-$c-unknown-linux-gnu"
		cp "$out/uv-$uv_ver-$c-unknown-linux-gnu.tar.gz" "$out/uv-$c-unknown-linux-gnu.tar.gz" # the URL has no version in its name
	done
}
mk_fixtures "$fx"
# fixtures whose programs say a version that is not the pinned one, with sums that match them (agents_copy "$tmp/fx-wrong")
mk_fixtures "$tmp/fx-wrong" 9.9.9

# curl: serves the file named like the last element of the URL from $FAKE_SERVE and logs the URL with its timeouts. The
# options the real installers must use are required: -q first (no curlrc), https only, TLS 1.2 or later, a connect
# timeout of 30 s, a whole-transfer limit, 2 retries.
cat >"$stand/curl" <<'EOF'
#!/bin/sh
first=$1
out="" url="" https=no tls=no connect="" max="" retry=""
while [ $# -gt 0 ]; do
	case $1 in
	-o) out=$2; shift ;;
	--proto) [ "$2" = '=https' ] && https=yes; shift ;;
	--tlsv1.2) tls=yes ;;
	--connect-timeout) connect=$2; shift ;;
	--max-time) max=$2; shift ;;
	--retry) retry=$2; shift ;;
	-*) ;;
	*) url=$1 ;;
	esac
	shift
done
echo "curl $url connect=$connect max=$max retry=$retry" >>"$BBRAFT_AGENTS_TEST_LOG"
[ "$first" = -q ] && [ "$https" = yes ] && [ "$tls" = yes ] && [ "$connect" = 30 ] && [ "$retry" = 2 ] && [ -n "$max" ] ||
	{ echo "stand-in curl: the install must use -q --proto =https --tlsv1.2 --connect-timeout 30 --max-time N --retry 2" >&2; exit 2; }
if [ -n "${FAKE_CURL_KILL:-}" ]; then
	kill -TERM "$PPID"
	sleep 2
	exit 1
fi
f=$FAKE_SERVE/${url##*/}
[ -f "$f" ] || { echo "stand-in curl: no fixture for $url" >&2; exit 22; }
cp "$f" "$out"
EOF
# npm: `npm ci` must run with the flags that keep user config out, --ignore-scripts and optional dependencies, in a
# directory holding the lock, with no npm_config_* variable set; FAKE_NPM_FAIL fails only `ci`. `npm install` always
# works, so that a fallback to it would produce an install (and be caught by the test).
cat >"$stand/npm" <<'EOF'
#!/bin/sh
echo "npm $*" >>"$BBRAFT_AGENTS_TEST_LOG"
make_bin() {
	name=$(sed -n 's/.*"name": *"bbraft-agent-\([a-z]*\)".*/\1/p' package.json 2>/dev/null | head -n 1)
	[ -n "$name" ] || return 0
	mkdir -p node_modules/.bin
	if [ "$name" = claude ] && [ "${1:-}" != rebuilt ]; then
		# after ci --ignore-scripts the launcher is a placeholder that does not run
		printf '#!/bin/sh\nexit 1\n' >"node_modules/.bin/$name"
	else
		if [ "$name" = claude ]; then
			# the real one prints "<version> (Claude Code)"
			printf '#!/bin/sh\necho "%s (Claude Code)"\n' "$FAKE_NPM_VERSION" >"node_modules/.bin/$name"
		else
			printf '#!/bin/sh\necho "%s %s"\n' "$name" "$FAKE_NPM_VERSION" >"node_modules/.bin/$name"
		fi
	fi
	chmod 0755 "node_modules/.bin/$name"
}
case "$1" in
ci)
	for want in --ignore-scripts --include=optional --userconfig --globalconfig https://registry.npmjs.org/; do
		case " $* " in *" $want "*) ;; *) echo "stand-in npm: ci without $want" >&2; exit 2 ;; esac
	done
	# real npm refuses one file as both configs ("double-loading config"), and needs both to exist
	u="" g=""
	for a in "$@"; do
		[ "$prev" = --userconfig ] && u=$a
		[ "$prev" = --globalconfig ] && g=$a
		prev=$a
	done
	[ -n "$u" ] && [ -n "$g" ] && [ "$u" != "$g" ] && [ -f "$u" ] && [ -f "$g" ] || { echo "stand-in npm: double-loading config: userconfig and globalconfig must be different existing files" >&2; exit 2; }
	if env | grep -q -i '^npm_config_'; then echo "stand-in npm: an npm_config variable reached npm" >&2; exit 2; fi
	[ -f package-lock.json ] && [ -f package.json ] || { echo "stand-in npm: no lock in $PWD" >&2; exit 2; }
	[ -z "${FAKE_NPM_FAIL:-}" ] || { echo "npm error code EINTEGRITY" >&2; exit 1; }
	make_bin
	;;
rebuild)
	# only the launcher's own install script, with the same config files as ci, and nothing else named
	[ "$2" = @anthropic-ai/claude-code ] || { echo "stand-in npm: rebuild must name only @anthropic-ai/claude-code" >&2; exit 2; }
	for want in --userconfig --globalconfig; do
		case " $* " in *" $want "*) ;; *) echo "stand-in npm: rebuild without $want" >&2; exit 2 ;; esac
	done
	case " $* " in *" --ignore-scripts "*) echo "stand-in npm: rebuild with --ignore-scripts runs nothing" >&2; exit 2 ;; esac
	[ -z "${FAKE_REBUILD_FAIL:-}" ] || { echo "npm error install script failed" >&2; exit 1; }
	make_bin rebuilt
	;;
install)
	prefix=""
	while [ $# -gt 0 ]; do
		[ "$1" = --prefix ] && prefix=$2
		shift
	done
	if [ -n "$prefix" ]; then
		mkdir -p "$prefix/bin"
		printf '#!/bin/sh\necho "claude (stand-in)"\n' >"$prefix/bin/claude"
		chmod 0755 "$prefix/bin/claude"
	else
		make_bin
	fi
	;;
esac
EOF
chmod 0755 "$stand/curl" "$stand/npm"

# agents_copy [FIXTURES]: a copy of the agents directory at $tmp/agents-copy whose sums name the fixtures of FIXTURES
# (default: the pinned ones).
agents_copy() {
	local from=${1:-$fx}
	rm -rf "${tmp:?}/agents-copy"
	cp -r "$agents_src" "$tmp/agents-copy"
	(
		cd "$from"
		for f in cli-linux-*-"$oc_ver".tgz; do sha256sum "$f"; done >"$tmp/agents-copy/sums/opencode.txt"
		for f in kimi-code-linux-*-"$kimi_ver".tar.gz; do sha256sum "$f"; done >"$tmp/agents-copy/sums/kimi.txt"
		for t in x64 arm64; do
			tar -xzOf "kimi-code-linux-$t-$kimi_ver.tar.gz" kimi | sha256sum | sed "s/-\$/kimi-linux-$t-$kimi_ver/"
		done >"$tmp/agents-copy/sums/kimi-binary.txt"
		for f in prime-agent-"$prime_ver"-linux-*.tar.gz; do sha256sum "$f"; done >"$tmp/agents-copy/sums/prime.txt"
		for f in uv-"$uv_ver"-*.tar.gz; do sha256sum "$f"; done >"$tmp/agents-copy/sums/uv.txt"
		for f in cpython-*+*.tar.gz; do sha256sum "$f"; done >"$tmp/agents-copy/sums/python.txt"
	)
	# the committed python-downloads JSON carries the sums of the real builds; the copy's carry those of the fixtures
	for c in x86_64 aarch64; do
		sum=$(awk -v n="cpython-$py_ver+$py_build-$c-unknown-linux-gnu-install_only_stripped.tar.gz" '$2 == n { print $1 }' "$tmp/agents-copy/sums/python.txt")
		sed -i -E "s/\"sha256\": \"[0-9a-f]{64}\"/\"sha256\": \"$sum\"/" "$tmp/agents-copy/locks/mistral/python-downloads-$c.json"
	done
}

# install_run PROVIDER [ENV=VALUE...]: `bbraft-agents install PROVIDER` with the agents copy. The home is new unless
# KEEP_HOME is set; PRESEED is shell code that runs once the home exists. Prints the exit status; the output is in
# $tmp/out, the fetch log in $tmp/log, the home is $tmp/home.
install_run() {
	local provider=$1 status ver=$pi_ver
	shift
	[ "$provider" != codex ] || ver=$codex_ver
	[ "$provider" != claude ] || ver=$claude_ver
	if [ -z "${KEEP_HOME:-}" ]; then
		rm -rf "${tmp:?}/home"
		mkdir -p "$tmp/home"
		[ -z "${PRESEED:-}" ] || eval "$PRESEED"
	fi
	: >"$tmp/log"
	set +e
	env -i HOME="$tmp/home" PATH="$stand:/usr/local/bin:/usr/bin:/bin" TMPDIR="$tmp" FAKE_SERVE="$fx" \
		BBRAFT_AGENTS_TEST_LOG="$tmp/log" BBRAFT_AGENTS_DIR="$tmp/agents-copy" FAKE_NPM_VERSION="$ver" "$@" \
		"$dispatcher" install "$provider" >"$tmp/out" 2>&1
	status=$?
	set -e
	# A fixture the stand-in curl does not have is a gap in this test, never an install result.
	# (Status 99 fails every expectation; this runs in a command substitution, so it cannot count a failure itself.)
	if grep -q 'stand-in curl: no fixture' "$tmp/out"; then
		grep 'stand-in curl' "$tmp/out" >&2
		status=99
	fi
	echo "$status"
}

# tamper FILE: changes the first character of every sum of a sums file (whichever CPU the test runs on).
tamper() {
	sed -i -e 's/^0/1/;t' -e 's/^./0/' "$1"
}

# old_prog PATH NAME VERSION: an install of the pinned version that is not ours (what an earlier installer or a vendor
# script left): a program that says the right version, with no stamp and nothing in bbraft-agents.
old_prog() {
	mkdir -p "$(dirname "$1")"
	if [ "$2" = claude ]; then
		printf '#!/bin/sh\necho "%s (Claude Code) OLD-UNVERIFIED"\n' "$3" >"$1"
	else
		printf '#!/bin/sh\necho "%s %s OLD-UNVERIFIED"\n' "$2" "$3" >"$1"
	fi
	chmod 0755 "$1"
}

home=$tmp/home
agents_copy
declare -A bins=([opencode]=.opencode/bin/opencode [kimi]=.kimi-code/bin/kimi [prime]=.local/bin/prime-agent [codex]=.local/bin/codex [pi]=.local/bin/pi [claude]=.local/bin/claude [mistral]=.local/bin/vibe)
declare -A vers=([opencode]=$oc_ver [kimi]=$kimi_ver [prime]=$prime_ver [codex]=$codex_ver [pi]=$pi_ver [claude]=$claude_ver [mistral]=$vibe_ver)
declare -A names=([opencode]=opencode [kimi]=kimi [prime]=prime-agent [codex]=codex [pi]=pi [claude]=claude [mistral]=vibe)

# --- opencode, kimi, prime: the sum passes; one sum changed fails; no sum fails; every served archive changed fails.
for p in opencode kimi prime; do
	agents_copy
	expect "$p installs with the recorded sums" 0 "$(install_run "$p")"
	if [ -x "$home/${bins[$p]}" ] && grep -q "${vers[$p]}" "$tmp/out"; then pass "$p: binary in place, version printed"; else fail "$p: binary or version missing: $(cat "$tmp/out")"; fi
	if grep -q '^curl https://' "$tmp/log" && ! grep '^curl ' "$tmp/log" | grep -qv '^curl https://'; then pass "$p: only https URLs were fetched"; else fail "$p: fetched something that is not https: $(cat "$tmp/log")"; fi
	if ! grep '^curl ' "$tmp/log" | grep -qv -E ' connect=30 max=[0-9]+ retry=2$'; then pass "$p: every download has a connect timeout, a time limit and retries"; else fail "$p: a download without its timeouts: $(cat "$tmp/log")"; fi
	agents_copy
	tamper "$tmp/agents-copy/sums/$p.txt"
	expect "$p fails with one sum changed" 1 "$(install_run "$p")"
	if [ ! -e "$home/${bins[$p]}" ] && grep -q 'checksum mismatch' "$tmp/out"; then pass "$p: checksum mismatch, no binary"; else fail "$p: no checksum message, or the binary is there: $(cat "$tmp/out")"; fi
	agents_copy
	: >"$tmp/agents-copy/sums/$p.txt"
	expect "$p fails with no recorded sum" 1 "$(install_run "$p")"
	if grep -q 'no recorded sum' "$tmp/out" && [ ! -e "$home/${bins[$p]}" ]; then pass "$p: no sum, no install"; else fail "$p: installed without a recorded sum: $(cat "$tmp/out")"; fi
done
# kimi: the binary inside the tarball has a sum of its own (the vendor's), and a change there is refused too.
agents_copy
tamper "$tmp/agents-copy/sums/kimi-binary.txt"
expect "kimi fails with the sum of the binary inside changed" 1 "$(install_run kimi)"
if grep -q 'checksum mismatch' "$tmp/out" && [ ! -e "$home/.kimi-code/bin/kimi" ]; then pass "kimi: the inner binary is checked"; else fail "kimi: inner sum: $(cat "$tmp/out")"; fi

# --- the served bytes differ from the recorded sum, for every downloaded artifact (a plain curl with no check would pass).
for tc in opencode:'cli-linux-*.tgz':.opencode/bin/opencode kimi:'kimi-code-linux-*.tar.gz':.kimi-code/bin/kimi \
	prime:'prime-agent-*-linux-*.tar.gz':.local/bin/prime-agent mistral:'uv-*-unknown-linux-gnu.tar.gz':.local/bin/uv \
	mistral:'cpython-*':.local/bin/vibe; do
	p=${tc%%:*}
	rest=${tc#*:}
	glob=${rest%:*}
	bin=${rest##*:}
	agents_copy
	rm -rf "${tmp:?}/fx-bad"
	mkdir -p "$tmp/fx-bad"
	cp "$fx"/* "$tmp/fx-bad/"
	for f in "$tmp"/fx-bad/$glob; do printf 'x' >>"$f"; done
	expect "$p fails when the served $glob change" 1 "$(install_run "$p" FAKE_SERVE="$tmp/fx-bad")"
	if grep -q 'checksum mismatch' "$tmp/out" && [ ! -e "$home/$bin" ]; then pass "$p: changed bytes of $glob are refused"; else fail "$p: changed $glob: $(cat "$tmp/out")"; fi
done

# --- prime and the uv it needs: uv first, so a failing uv leaves nothing of prime.
agents_copy
install_run prime >/dev/null
if [ -x "$home/.local/bin/uv" ] && [ -x "$home/.local/share/prime-agent/prime-agent" ] && ! grep -q -- '--prime-agent-bootstrap' "$tmp/log"; then pass "prime: payload and pinned uv in place, no bootstrap run"; else fail "prime: payload or uv missing, or the bootstrap ran"; fi
agents_copy
tamper "$tmp/agents-copy/sums/uv.txt"
expect "prime fails with the uv sum changed" 1 "$(install_run prime)"
if grep -q 'checksum mismatch' "$tmp/out" && [ ! -e "$home/.local/bin/prime-agent" ] && [ ! -e "$home/.local/share/prime-agent" ] && [ ! -e "$home/.local/bin/uv" ]; then pass "prime: a bad uv leaves nothing of prime"; else fail "prime: bad uv: $(cat "$tmp/out")"; fi

# --- codex and pi: npm ci from the committed lock and nothing else; a failing npm leaves nothing.
for p in codex pi; do
	agents_copy
	expect "$p installs with npm ci" 0 "$(install_run "$p")"
	if [ "$(grep -c '^npm ' "$tmp/log")" = 1 ] && grep -q '^npm ci --ignore-scripts --include=optional --userconfig ' "$tmp/log" && [ -x "$home/.local/bin/$p" ]; then pass "$p: one npm ci --ignore-scripts --include=optional, binary linked"; else fail "$p: $(cat "$tmp/log") $(cat "$tmp/out")"; fi
	if cmp -s "$home/.local/share/bbraft-agents/$p/package-lock.json" "$agents_src/locks/$p/package-lock.json"; then pass "$p: npm ran on the committed lockfile"; else fail "$p: the lockfile npm saw is not the committed one"; fi
	expect "$p fails when npm reports an integrity error" 1 "$(install_run "$p" FAKE_NPM_FAIL=1)"
	if [ ! -e "$home/.local/bin/$p" ] && [ ! -e "$home/.local/share/bbraft-agents/$p" ] && ! grep '^npm ' "$tmp/log" | grep -qv '^npm ci '; then pass "$p: nothing left after an integrity error, and no npm fallback"; else fail "$p: left files, or npm was called with something but ci: $(cat "$tmp/log")"; fi
done

# --- mistral (vibe): uv, the pinned Python, the hash-checked install; each uv step fails on its own.
agents_copy
expect "mistral installs with the recorded sums" 0 "$(install_run mistral)"
if grep -q 'python install --no-bin 3\.' "$tmp/log" && grep -q 'mirror=file://.* json=file://.*/python-downloads-.*\.json downloads=manual noconfig=1 index=\]' "$tmp/log" &&
	grep -q 'pip install.*--require-hashes' "$tmp/log" && grep -q -- '--no-deps' "$tmp/log" && grep -q -- '--only-binary :all:' "$tmp/log" &&
	grep -q 'venv --python 3\.[0-9]*\.[0-9]*' "$tmp/log" && grep -q "vibe $vibe_ver" "$tmp/out"; then
	pass "mistral: --no-bin Python from the committed JSON and the mirror, --require-hashes --no-deps --only-binary, version printed"
else
	fail "mistral: unexpected uv calls: $(cat "$tmp/log")"
fi
agents_copy
tamper "$tmp/agents-copy/sums/uv.txt"
expect "mistral fails with the uv sum changed" 1 "$(install_run mistral)"
if grep -q 'checksum mismatch' "$tmp/out" && [ ! -e "$home/.local/bin/uv" ] && [ ! -e "$home/.local/bin/vibe" ]; then pass "mistral: a changed uv sum stops before uv is installed"; else fail "mistral: changed uv sum: $(cat "$tmp/out")"; fi
agents_copy
tamper "$tmp/agents-copy/sums/python.txt"
expect "mistral fails with the Python sum changed" 1 "$(install_run mistral)"
if grep -q 'checksum mismatch' "$tmp/out" && ! grep -q 'python install' "$tmp/log" && [ ! -e "$home/.local/bin/vibe" ]; then pass "mistral: a changed Python sum stops before uv is asked for Python"; else fail "mistral: changed Python sum: $(cat "$tmp/out")"; fi
for step in python venv pip; do
	agents_copy
	expect "mistral fails when uv fails at $step" 1 "$(install_run mistral FAKE_UV_FAIL=$step)"
	if [ ! -e "$home/.local/bin/vibe" ] && [ ! -e "$home/.local/share/bbraft-agents/mistral" ] && ! ls -d "$home"/.local/share/bbraft-agents/mistral.d/new.* >/dev/null 2>&1 &&
		grep -q 'mistral-vibe\|uv could not\|uv pip install failed\|vibe install' "$tmp/out"; then
		pass "mistral: nothing left when uv fails at $step"
	else
		fail "mistral: left files after a failure at $step: $(cat "$tmp/out")"
	fi
done
if grep -q 'uv pip install failed' "$tmp/out"; then pass "mistral: the uv pip install failure (hash mismatch) is its own branch"; else fail "mistral: the pip step failure was not reported as such: $(cat "$tmp/out")"; fi

# --- the committed Python JSON and the sums agree, and uv reads no steering from the environment.
for c in x86_64 aarch64; do
	if python3 -I - "$agents_src/locks/mistral/python-downloads-$c.json" "$agents_src/sums/python.txt" "$c" "$py_ver" "$py_build" <<'PYEOF'; then
import json, sys, urllib.parse
j = json.load(open(sys.argv[1]))
sums = {l.split()[1]: l.split()[0] for l in open(sys.argv[2]) if l.strip()}
c, v, b = sys.argv[3:6]
assert len(j) == 1, "only the pinned build"
k, e = next(iter(j.items()))
name = "cpython-%s+%s-%s-unknown-linux-gnu-install_only_stripped.tar.gz" % (v, b, c)
assert urllib.parse.unquote(e["url"].rsplit("/", 1)[1]) == name, e["url"]
assert e["sha256"] == sums[name], "sha256 of the JSON is not the one of sums/python.txt"
assert e["url"].startswith("https://"), e["url"]
PYEOF
		pass "python-downloads-$c.json: one build, its url and sha256 are the ones of sums/python.txt"
	else
		fail "python-downloads-$c.json does not match sums/python.txt"
	fi
done
# the JSON urls are in the form uv rewrites with a mirror (its github.com prefix), or uv refuses the mirror
for c in x86_64 aarch64; do
	if grep -q '"url": "https://github.com/astral-sh/python-build-standalone/releases/download/' "$agents_src/locks/mistral/python-downloads-$c.json"; then pass "python-downloads-$c.json: url has the prefix uv replaces with the mirror"; else fail "python-downloads-$c.json: url does not start with the github.com python-build-standalone prefix"; fi
done
agents_copy
steer="OPENCODE_VERSION=9.9.9 KIMI_VERSION=9.9.9 PRIME_VERSION=9.9.9 CODEX_VERSION=9.9.9 PI_VERSION=9.9.9 VIBE_VERSION=9.9.9 UV_VERSION=9.9.9 CLAUDE_VERSION=9.9.9 AGENTS_HOME=/nonexistent/steer UV_INDEX_URL=http://steer.invalid UV_PYTHON_INSTALL_MIRROR=file:///steer UV_PYTHON_DOWNLOADS=automatic npm_config_registry=http://steer.invalid NPM_CONFIG_USERCONFIG=/steer PIP_INDEX_URL=http://steer.invalid"
for p in opencode kimi prime codex pi claude mistral; do
	# shellcheck disable=SC2086 # the words are the point
	expect "$p ignores versions, prefixes and uv, pip and npm settings of the environment" 0 "$(install_run "$p" $steer)"
	if [ -x "$home/${bins[$p]}" ] && ! grep -q -E '9\.9\.9|steer' "$tmp/log" && [ ! -e /nonexistent ]; then pass "$p: the environment did not steer the install"; else fail "$p: the environment steered the install: $(cat "$tmp/log") $(cat "$tmp/out")"; fi
done

# --- "installed" means ours and verified.
for p in opencode kimi prime codex pi claude mistral; do
	agents_copy
	case $p in
	mistral) PRESEED="old_prog \"\$tmp/home/.local/bin/vibe\" vibe $vibe_ver; old_prog \"\$tmp/home/.local/bin/uv\" uv $uv_ver" ;;
	prime) PRESEED="old_prog \"\$tmp/home/.local/bin/prime-agent\" prime-agent $prime_ver; old_prog \"\$tmp/home/.local/bin/uv\" uv $uv_ver" ;;
	*) PRESEED="old_prog \"\$tmp/home/${bins[$p]}\" ${names[$p]} ${vers[$p]}" ;;
	esac
	expect "$p replaces an install of its version that is not ours" 0 "$(install_run "$p")"
	if ! grep -q OLD-UNVERIFIED "$home/${bins[$p]}" && grep -q "${vers[$p]}" "$tmp/out" && grep -q '^curl \|^npm ci' "$tmp/log"; then pass "$p: an unverified install of the same version is replaced"; else fail "$p: kept the unverified install: $(cat "$tmp/out")"; fi
	if [ "$p" = mistral ] || [ "$p" = prime ]; then
		if ! grep -q OLD-UNVERIFIED "$home/.local/bin/uv"; then pass "$p: an unverified uv of the pinned version is replaced"; else fail "$p: kept the unverified uv"; fi
	fi
	PRESEED=""
	# a second run on the same home: ours and verified, nothing is fetched
	KEEP_HOME=1
	st=$(install_run "$p")
	unset KEEP_HOME
	expect "$p: the second install" 0 "$st"
	if grep -q 'already installed (ours, verified)' "$tmp/out" && ! grep -q '^curl \|^npm ' "$tmp/log"; then pass "$p: the second install fetches nothing"; else fail "$p: the second install fetched, or did not say so: $(cat "$tmp/log") $(cat "$tmp/out")"; fi
done

# --- a failure keeps the old working install.
for p in opencode kimi prime codex claude; do
	agents_copy
	expect "$p first install" 0 "$(install_run "$p")"
	case $p in
	kimi) tamper "$tmp/agents-copy/sums/kimi-binary.txt" ;;
	codex | claude) printf '\n' >>"$tmp/agents-copy/locks/$p/package-lock.json" ;;
	*) tamper "$tmp/agents-copy/sums/$p.txt" ;;
	esac
	KEEP_HOME=1
	st=$(install_run "$p" FAKE_NPM_FAIL=1)
	unset KEEP_HOME
	expect "$p: the install after a changed pin fails" 1 "$st"
	if [ -x "$home/${bins[$p]}" ] && "$home/${bins[$p]}" --version 2>&1 | grep -q "${vers[$p]}"; then pass "$p: the old install still works after a failed one"; else fail "$p: the failed install broke the old one: $(cat "$tmp/out")"; fi
done
# a program that does not say the pinned version is refused before it replaces anything, and nothing is left
agents_copy "$tmp/fx-wrong"
for p in opencode kimi prime; do
	expect "$p refuses a program that says another version" 1 "$(install_run "$p" FAKE_SERVE="$tmp/fx-wrong")"
	if [ ! -e "$home/${bins[$p]}" ] && grep -q 'wanted' "$tmp/out"; then pass "$p: a wrong-version program is not installed"; else fail "$p: wrong version: $(cat "$tmp/out")"; fi
done

# --- a signal ends the install and removes its scratch directory (dash runs no EXIT trap on a signal).
agents_copy
rm -rf "${tmp:?}"/tmp.*
install_run opencode FAKE_CURL_KILL=1 >/dev/null
if ! ls -d "$tmp"/tmp.* >/dev/null 2>&1 && [ ! -e "$home/.opencode/bin/opencode" ]; then pass "a killed install leaves no scratch directory and no binary"; else fail "a killed install left $(ls -d "$tmp"/tmp.* 2>/dev/null)"; fi

# --- claude: npm ci --ignore-scripts from the committed lock, then `npm rebuild` of the launcher package only (its
# install script makes the placeholder a program that runs); nothing here runs the real claude.
agents_copy
expect "claude installs with npm ci and the one rebuild" 0 "$(install_run claude)"
if [ "$(grep -c '^npm ' "$tmp/log")" = 2 ] && grep -q '^npm ci --ignore-scripts --include=optional --userconfig ' "$tmp/log" &&
	grep -q '^npm rebuild @anthropic-ai/claude-code --userconfig ' "$tmp/log" && [ -x "$home/.local/bin/claude" ] && grep -q "claude $claude_ver" "$tmp/out"; then
	pass "claude: one npm ci --ignore-scripts, then the rebuild of the launcher only, binary linked, version printed"
else
	fail "claude: $(cat "$tmp/log") $(cat "$tmp/out")"
fi
if grep -q '^npm ci ' "$tmp/log" && [ "$(grep -n '^npm ' "$tmp/log" | head -n 1 | cut -d: -f2- | cut -c1-6)" = "npm ci" ]; then pass "claude: the rebuild comes after ci"; else fail "claude: order of npm calls: $(cat "$tmp/log")"; fi
if cmp -s "$home/.local/share/bbraft-agents/claude/package-lock.json" "$agents_src/locks/claude/package-lock.json"; then pass "claude: npm ran on the committed lockfile"; else fail "claude: the lockfile npm saw is not the committed one"; fi
expect "claude fails when npm reports an integrity error" 1 "$(install_run claude FAKE_NPM_FAIL=1)"
if [ ! -e "$home/.local/bin/claude" ] && [ ! -e "$home/.local/share/bbraft-agents/claude" ] && ! grep '^npm ' "$tmp/log" | grep -qv '^npm ci '; then pass "claude: nothing left after an integrity error, no rebuild, no npm fallback"; else fail "claude: left files or ran more than ci: $(cat "$tmp/log")"; fi
expect "claude fails when its install script fails" 1 "$(install_run claude FAKE_REBUILD_FAIL=1)"
if [ ! -e "$home/.local/bin/claude" ] && [ ! -e "$home/.local/share/bbraft-agents/claude" ] && ! ls -d "$home"/.local/share/bbraft-agents/claude.d/new.* >/dev/null 2>&1; then pass "claude: nothing left after a failed install script"; else fail "claude: left files after a failed install script"; fi
if ! grep -q 'NOT VERIFIED' "$agents_src/claude.sh" && ! grep -q 'TODO' "$agents_src/claude.sh" && [ -f "$agents_src/locks/claude/package-lock.json" ]; then pass "claude: pinned, no NOT VERIFIED path and no TODO left"; else fail "claude.sh still has a NOT VERIFIED path or a TODO"; fi

# --- the committed pins: every locked package has an integrity, every artifact the scripts fetch has a recorded sum.
for p in codex pi claude; do
	if python3 -I - "$agents_src/locks/$p/package-lock.json" <<'PYEOF'; then
import json, sys
pk = json.load(open(sys.argv[1]))["packages"]
bad = [k for k, v in pk.items() if k and not str(v.get("integrity", "")).startswith("sha512-")]
bad += [k for k, v in pk.items() if k and not str(v.get("resolved", "")).startswith("https://registry.npmjs.org/")]
sys.exit(1 if bad or len(pk) < 2 else 0)
PYEOF
		pass "$p lockfile: every package has a sha512 integrity and a registry URL"
	else
		fail "$p lockfile: a package has no integrity or a foreign URL"
	fi
done
if python3 -I - "$agents_src/locks/mistral" <<'PYEOF'; then
import re, sys
for cpu in ("x86_64", "aarch64"):
    text = open("%s/requirements-%s.txt" % (sys.argv[1], cpu)).read()
    reqs = [b for b in re.split(r"\n(?=\S)", text) if re.match(r"^[A-Za-z0-9_.-]+==", b)]
    if len(reqs) < 2 or any("--hash=sha256:" not in b for b in reqs) or not any(b.startswith("mistral-vibe==") for b in reqs):
        sys.exit(1)
PYEOF
	pass "mistral requirements: every package has a sha256 hash, both CPUs"
else
	fail "mistral requirements: a package has no hash"
fi
sums_missing=""
for t in linux-x64 linux-x64-baseline linux-arm64; do grep -q "  cli-$t-$oc_ver.tgz\$" "$agents_src/sums/opencode.txt" 2>/dev/null || sums_missing="$sums_missing opencode:$t"; done
for t in x64 arm64; do
	grep -q "  kimi-code-linux-$t-$kimi_ver.tar.gz\$" "$agents_src/sums/kimi.txt" 2>/dev/null || sums_missing="$sums_missing kimi:$t"
	grep -q "  kimi-linux-$t-$kimi_ver\$" "$agents_src/sums/kimi-binary.txt" 2>/dev/null || sums_missing="$sums_missing kimi-binary:$t"
	grep -q "  prime-agent-$prime_ver-linux-$t.tar.gz\$" "$agents_src/sums/prime.txt" 2>/dev/null || sums_missing="$sums_missing prime:$t"
done
for c in x86_64 aarch64; do
	grep -q "  cpython-$py_ver+$py_build-$c-unknown-linux-gnu-install_only_stripped.tar.gz\$" "$agents_src/sums/python.txt" 2>/dev/null || sums_missing="$sums_missing python:$c"
	grep -q "  uv-$uv_ver-$c-unknown-linux-gnu.tar.gz\$" "$agents_src/sums/uv.txt" 2>/dev/null || sums_missing="$sums_missing uv:$c"
done
if [ -z "$sums_missing" ]; then pass "the committed sum files name every artifact the scripts fetch"; else fail "no committed sum for:$sums_missing"; fi
if ! grep -v -h -E '^[0-9a-f]{64}  [A-Za-z0-9._+-]+$' "$agents_src"/sums/*.txt | grep -q .; then pass "the sum files are in sha256sum format"; else fail "a sum file has a malformed line"; fi
if ! grep -n -E 'sh "\$[A-Za-z_]*/install\.sh"|\| *(ba)?sh( |$)' "$agents_src"/*.sh | grep -v '^[^:]*:[0-9]*:#' >/dev/null; then pass "no install script runs a downloaded script"; else fail "an install script runs a downloaded script"; fi
if ! grep -n -E '\$\{(AGENTS_HOME|[A-Z_]+_VERSION|[A-Z_]+_PREFIX):?-' "$agents_src"/*.sh "$agents_src/lib/common.sh" | grep -v '^[^:]*:[0-9]*:#' | grep -q .; then pass "no install script reads a version or a prefix from the environment"; else fail "an install script reads a version or prefix from the environment"; fi

if [ "$failures" -ne 0 ]; then
	printf '%d failure(s)\n' "$failures" >&2
	exit 1
fi
