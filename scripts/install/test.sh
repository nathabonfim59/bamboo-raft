#!/bin/sh
# Tests for install.sh (and install.ps1 when pwsh or podman is available)
# against a fake release served from a local HTTP server. Nothing is
# downloaded from GitHub and nothing outside a temporary directory is changed.
#
#   sh scripts/install/test.sh
#
# Needs go, python3 and tar. With podman, install.sh also runs in Alpine
# (busybox sh and wget) and install.ps1 in the PowerShell image; set
# BBRAFT_TEST_INSTALL_CONTAINERS=0 to skip them.
set -eu

here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
work=$(mktemp -d)
pid=
cleanup() {
	[ -z "$pid" ] || kill "$pid" 2>/dev/null || true
	rm -rf "$work"
}
trap cleanup EXIT INT TERM

pass=0
ok() { pass=$((pass + 1)); printf 'ok   %s\n' "$*"; }
fail() { printf 'FAIL %s\n' "$*" >&2; exit 1; }

# --- fake release -----------------------------------------------------------
# v0.3.1: a real CLI build for this machine plus a fake Windows zip.
# v0.3.0: an "old" release with no Linux tar.gz (packages only).
# v0.3.2: an archive that does not match checksums.txt.
case $(uname -m) in x86_64) arch=amd64 ;; aarch64) arch=arm64 ;; *) fail "unsupported test machine $(uname -m)" ;; esac
rel=$work/releases
mkrel() { # mkrel VERSION
	d=$rel/download/v$1
	mkdir -p "$d" "$work/b$1"
	(cd "$repo" && CGO_ENABLED=0 go build -trimpath \
		-ldflags "-X github.com/nathabonfim59/bamboo-raft/internal/version.Version=$1" \
		-o "$work/b$1/bbraft" ./cmd/bbraft)
	tar -czf "$d/bbraft_$1_linux_$arch.tar.gz" -C "$work/b$1" bbraft
	python3 - "$d/bbraft_$1_windows_amd64.zip" "$1" <<'PY'
import sys, zipfile
info = zipfile.ZipInfo("bbraft.exe")
info.external_attr = 0o100755 << 16  # a script standing in for the .exe
with zipfile.ZipFile(sys.argv[1], "w") as z:
    z.writestr(info, "#!/bin/sh\necho bbraft version %s\n" % sys.argv[2])
PY
	(cd "$d" && sha256sum bbraft_* | sed 's/ \*/  /' >checksums.txt)
}
mkrel 0.3.1
mkrel 0.3.2
printf garbage >>"$rel/download/v0.3.2/bbraft_0.3.2_linux_$arch.tar.gz"
printf garbage >>"$rel/download/v0.3.2/bbraft_0.3.2_windows_amd64.zip"
mkdir -p "$rel/download/v0.3.0"
echo "$(printf x | sha256sum | cut -d' ' -f1)  bbraft_0.3.0_amd64.deb" >"$rel/download/v0.3.0/checksums.txt"
mkdir -p "$rel/latest"
cp -r "$rel/download/v0.3.1" "$rel/latest/download"

port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
python3 -m http.server --bind 127.0.0.1 --directory "$work" "$port" >"$work/http.log" 2>&1 &
pid=$!
base=http://127.0.0.1:$port/releases
for _ in $(seq 50); do
	curl -fsS "$base/latest/download/checksums.txt" >/dev/null 2>&1 && break
	sleep 0.1
done

# --- install.sh on this machine ---------------------------------------------
run() { # run DIR [ARGS...]: install into DIR; output in $work/out
	d=$1; shift
	BBRAFT_INSTALL_BASE=$base BBRAFT_INSTALL_DIR=$d sh "$here/install.sh" "$@" >"$work/out" 2>&1
}

run "$work/a"
"$work/a/bbraft" --version | grep -q 'version 0.3.1' || fail "latest: wrong binary"
grep -q 'is not in PATH' "$work/out" || fail "latest: no PATH note"
grep -q 'bbraft login' "$work/out" || fail "latest: no next step"
ok "latest release into a new directory"

run "$work/a" --version 0.3.2 && fail "tampered archive installed"
grep -q 'does not match checksums.txt' "$work/out" || fail "tampered: wrong message: $(cat "$work/out")"
"$work/a/bbraft" --version | grep -q 'version 0.3.1' || fail "tampered: existing binary changed"
[ ! -e "$work/a/.bbraft.new" ] || fail "tampered: temp file left"
ok "checksum mismatch installs nothing and keeps the old binary"

run "$work/a" --version v0.3.1
ok "--version with a leading v"

run "$work/a" --version 0.3.0 && fail "old release installed"
grep -q 'needs v0.3.1 or later' "$work/out" || fail "old release: wrong message: $(cat "$work/out")"
ok "a release without the archive is refused with advice"

run "$work/a" --version 9.9.9 && fail "missing release installed"
grep -q 'is v9.9.9 a release' "$work/out" || fail "missing release: wrong message"
ok "a missing release is refused"

run "$work/a" --version '1.0;rm' && fail "bad version accepted"
run "$work/a" --bogus && fail "unknown option accepted"
grep -q 'unknown option' "$work/out" || fail "unknown option: wrong message"
ok "bad --version and unknown options are refused"

mkdir "$work/ro" && chmod 555 "$work/ro"
if [ "$(id -u)" != 0 ]; then
	run "$work/ro" && fail "unwritable dir accepted"
	grep -q 'cannot write to' "$work/out" || fail "unwritable: wrong message"
	ok "an unwritable directory is refused"
fi

PATH=$work/a:$PATH run "$work/a"
grep -q 'not in PATH' "$work/out" && fail "PATH note although dir is in PATH"
ok "no PATH note when the directory is in PATH"

HOME=$work/home BBRAFT_INSTALL_BASE=$base sh "$here/install.sh" >"$work/out" 2>&1
[ -x "$work/home/.local/bin/bbraft" ] || fail "default dir: not in ~/.local/bin"
ok "default directory ~/.local/bin"

# --- containers ---------------------------------------------------------------
if [ "${BBRAFT_TEST_INSTALL_CONTAINERS:-1}" != 0 ] && command -v podman >/dev/null 2>&1; then
	podman run --rm --network host -v "$here:/src:ro" -e BBRAFT_INSTALL_BASE="$base" \
		docker.io/library/alpine:3 sh -c '
			set -e
			command -v curl && exit 9
			sh /src/install.sh --dir /opt/bin
			/opt/bin/bbraft --version | grep -q "version 0.3.1"
			if sh /src/install.sh --dir /opt/bin --version 0.3.2; then exit 1; fi
			id -u | grep -qx 0 && HOME=/nowhere sh /src/install.sh >/dev/null 2>&1 && test -x /usr/local/bin/bbraft
		' >"$work/out" 2>&1 || fail "alpine (busybox sh, wget): $(cat "$work/out")"
	ok "install.sh in Alpine (busybox sh and wget, root default /usr/local/bin)"

	podman run --rm --network host -v "$here:/src:ro" -e BBRAFT_INSTALL_BASE="$base" \
		-e BBRAFT_INSTALL_DIR=/opt/bbraft -e BBRAFT_INSTALL_ARCH=amd64 \
		mcr.microsoft.com/powershell:latest pwsh -NoProfile -Command '
			$ErrorActionPreference = "Stop"
			Get-Content -Raw /src/install.ps1 | Invoke-Expression
			if (-not ((& /opt/bbraft/bbraft.exe --version) -match "0.3.1")) { exit 1 }
			$env:BBRAFT_VERSION = "0.3.2"
			try { Get-Content -Raw /src/install.ps1 | Invoke-Expression; exit 2 } catch { if ("$_" -notmatch "does not match") { Write-Host "$_"; exit 3 } }
			$env:BBRAFT_VERSION = "0.3.0"
			try { Get-Content -Raw /src/install.ps1 | Invoke-Expression; exit 4 } catch { if ("$_" -notmatch "has no bbraft") { Write-Host "$_"; exit 5 } }
			$env:BBRAFT_VERSION = "1;x"
			try { Get-Content -Raw /src/install.ps1 | Invoke-Expression; exit 6 } catch { }
			if (-not ((& /opt/bbraft/bbraft.exe --version) -match "0.3.1")) { exit 7 }
		' >"$work/out" 2>&1 || fail "pwsh: $(cat "$work/out")"
	ok "install.ps1 in PowerShell (download, checksum, refusals)"
else
	echo "skip container cases (no podman, or BBRAFT_TEST_INSTALL_CONTAINERS=0)"
fi

echo "install tests passed ($pass cases)"
