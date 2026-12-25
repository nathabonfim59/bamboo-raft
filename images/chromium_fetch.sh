#!/usr/bin/env bash
# chromium_fetch.sh: the pinned Chromium .debs of images/chromium/sums.txt.
#
#   chromium_fetch.sh pin PACKAGE...        print the sums.txt lines for the
#                                           archive's current PACKAGEs (run once
#                                           on a build machine, review, commit)
#   chromium_fetch.sh mirror DIR            put a copy of every pinned .deb into DIR,
#                                           named as MIRROR wants it
#   chromium_fetch.sh install ROOT CACHE    verify and unpack into ROOT/opt/chromium
#
# What is unpacked is always the file whose sha256 sums.txt pins; where the bytes
# come from only decides whether they are available. In order: CACHE; the mirror
# (MIRROR in sums.txt, or CHROMIUM_MIRROR), a directory that holds
# <sha256>.deb; the archive. The archive keeps only its newest build, so a pin
# outlives it only through a copy.
#
# The chain of the archive, every step fail-closed: the archive key must have
# the pinned fingerprint; Release must verify against it; Release must name the
# Packages index (and its hash must match the download); the index's entry for
# each pinned package must agree with sums.txt; the .deb's sha256 must equal
# the pinned one. Only then dpkg-deb -x unpacks the payload. No maintainer
# script is run, no apt source is added to the image.
set -euo pipefail

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
lock=${CHROMIUM_SUMS:-$script_dir/chromium/sums.txt}

die() {
	printf 'chromium_fetch: %s\n' "$*" >&2
	exit 1
}

key() { sed -n "s/^$1=//p" "$lock" | head -n 1; }

repo=$(key REPO)
suite=$(key SUITE)
component=$(key COMPONENT)
key_url=$(key KEY_URL)
key_fpr=$(key KEY_FPR)
mirror=${CHROMIUM_MIRROR:-$(key MIRROR)}
for v in repo suite component; do
	[ -n "${!v}" ] || die "$lock has no ${v^^}="
done
if [ -z "$key_url" ] || [ -z "$key_fpr" ]; then
	die "$lock has no KEY_URL/KEY_FPR (no recorded archive key: run 'chromium_fetch.sh pin' to see the key and record it)"
fi
case "$key_fpr" in
*[!0-9A-Fa-f]* | '') die "KEY_FPR is not hex" ;;
esac
[ "${#key_fpr}" -eq 40 ] || die "KEY_FPR is not 40 hex digits"

work=
cleanup() { [ -z "$work" ] || rm -rf "$work"; }
trap cleanup EXIT
trap 'exit 1' INT TERM HUP

fetch() { # URL FILE
	curl -fsSL --retry 3 --connect-timeout 20 --max-time 900 -o "$2" "$1" || die "download failed: $1"
}

# verify_archive DIR: leaves DIR/Packages (the verified index) behind.
verify_archive() {
	local d=$1 got gh=$1/gnupg
	# gpg gets a home of its own. The caller's may say use-keyboxd (new homes of
	# recent GnuPG do), and then the key goes to that daemon instead of pin.kbx.
	mkdir -m 700 "$gh" || die "cannot create $gh"
	: >"$gh/common.conf" || die "cannot write $gh/common.conf"
	fetch "$key_url" "$d/key.bin"
	GNUPGHOME=$gh gpg --batch --no-default-keyring --keyring "$d/pin.kbx" --import "$d/key.bin" 2>"$d/import.log" ||
		die "the archive key does not import: $(tr '\n' ' ' <"$d/import.log")"
	got=$(GNUPGHOME=$gh gpg --batch --no-default-keyring --keyring "$d/pin.kbx" --list-keys --with-colons 2>/dev/null |
		awk -F: '$1 == "fpr" { print toupper($10) }')
	GNUPGHOME=$gh gpgconf --kill all 2>/dev/null || :
	printf '%s\n' "$got" | grep -qx "${key_fpr^^}" ||
		die "the archive key's fingerprint is not the pinned ${key_fpr^^} (got: $(printf '%s' "$got" | tr '\n' ' '))"
	fetch "$repo/dists/$suite/Release" "$d/Release"
	fetch "$repo/dists/$suite/Release.gpg" "$d/Release.gpg"
	gpgv --keyring "$d/pin.kbx" "$d/Release.gpg" "$d/Release" 2>"$d/gpgv.log" ||
		die "Release does not verify against the pinned key: $(tr '\n' ' ' <"$d/gpgv.log")"
	local idx=$component/binary-amd64/Packages.xz want
	want=$(awk -v p="$idx" '/^SHA256:/ { s = 1; next } /^[A-Za-z]/ { s = 0 } s && $3 == p { print $1; exit }' "$d/Release")
	[ -n "$want" ] || die "Release does not list $idx"
	fetch "$repo/dists/$suite/$idx" "$d/Packages.xz"
	printf '%s  %s\n' "$want" "$d/Packages.xz" | sha256sum -c --status ||
		die "Packages.xz does not match Release"
	xz -dc "$d/Packages.xz" >"$d/Packages"
}

# entry PACKAGE [VERSION]: the stanza of the index, newest first when no
# version is given.
entry() {
	awk -v pkg="$1" -v ver="${2:-}" 'BEGIN { RS = ""; FS = "\n" }
		{ p = ""; v = ""
		  for (i = 1; i <= NF; i++) { if ($i ~ /^Package: /) p = substr($i, 10); if ($i ~ /^Version: /) v = substr($i, 10) }
		  if (p == pkg && (ver == "" || v == ver)) { print; print ""; if (ver != "") exit } }' "$work/Packages"
}
field() { sed -n "s/^$1: //p" | head -n 1; } # one field of one stanza on stdin

is_pinned() { # FILE SHA256
	[ -f "$1" ] && printf '%s  %s\n' "$2" "$1" | sha256sum -c --status
}

# from_mirror SHA256 DEB: the mirror's copy, when it has the pinned bytes.
# Anything else is a notice and the archive is asked.
from_mirror() {
	local url=${mirror%/}/$1.deb
	[ -n "$mirror" ] || return 1
	if ! curl -fsSL --retry 3 --connect-timeout 20 --max-time 900 -o "$2.part" "$url"; then
		printf 'chromium_fetch: the mirror has no %s; asking the archive\n' "$url" >&2
	elif ! is_pinned "$2.part" "$1"; then
		printf 'chromium_fetch: %s is not the pinned file; asking the archive\n' "$url" >&2
	else
		mv -f "$2.part" "$2"
		return 0
	fi
	rm -f "$2.part"
	return 1
}

# from_archive NAME VERSION FILENAME SHA256 DEB: the signed archive's file.
from_archive() {
	local stanza
	[ -f "$work/Packages" ] || verify_archive "$work"
	stanza=$(entry "$1" "$2")
	[ -n "$stanza" ] || die "the pinned $1 $2 is gone from the archive; run chromium_fetch.sh pin $1 and review, or set CHROMIUM_MIRROR to a directory or URL that holds $4.deb"
	[ "$(printf '%s\n' "$stanza" | field Filename)" = "$3" ] || die "DEB $1: Filename differs from the index"
	[ "$(printf '%s\n' "$stanza" | field SHA256)" = "$4" ] || die "DEB $1: the pinned sha256 differs from the signed index"
	fetch "$repo/$3" "$5.part"
	is_pinned "$5.part" "$4" || {
		rm -f "$5.part"
		die "sha256 mismatch for $3 (want $4); nothing was installed"
	}
	mv -f "$5.part" "$5"
}

# obtain NAME VERSION FILENAME SHA256 DEB: DEB is the pinned file afterwards.
obtain() {
	if [ -z "$4" ] || [ "${#4}" -ne 64 ]; then
		die "DEB $1: no recorded sha256"
	fi
	is_pinned "$5" "$4" || from_mirror "$4" "$5" || from_archive "$@"
}

mode=${1:-}
shift || :
work=$(mktemp -d)

case "$mode" in
pin)
	[ $# -ge 1 ] || die "usage: chromium_fetch.sh pin PACKAGE..."
	# The key is not pinned yet on a first run: show it instead of failing.
	if [ -z "$key_url" ] || [ -z "$key_fpr" ]; then
		die "fill KEY_URL in sums.txt, run 'gpg --show-keys' on it, compare the fingerprint with the one Mint publishes, then set KEY_FPR"
	fi
	verify_archive "$work"
	echo "# archive $repo suite $suite component $component: Release verified with $key_fpr"
	for p in "$@"; do
		stanza=$(entry "$p" | awk 'BEGIN { RS = ""; FS = "\n" } NR == 1')
		[ -n "$stanza" ] || die "no package $p in the index"
		v=$(printf '%s\n' "$stanza" | field Version)
		f=$(printf '%s\n' "$stanza" | field Filename)
		fetch "$repo/$f" "$work/p.deb"
		s=$(sha256sum "$work/p.deb" | cut -d' ' -f1)
		idx=$(printf '%s\n' "$stanza" | field SHA256)
		[ "$s" = "$idx" ] || die "$p: the downloaded .deb ($s) differs from the index entry ($idx)"
		printf 'DEB=%s %s %s %s\n' "$p" "$v" "$f" "$s"
		printf '# %s Depends: %s\n' "$p" "$(printf '%s\n' "$stanza" | field Depends)"
		printf '# %s Pre-Depends: %s\n' "$p" "$(printf '%s\n' "$stanza" | field Pre-Depends)"
		printf '# %s license: %s\n' "$p" "$(dpkg-deb -c "$work/p.deb" | awk '/copyright$/ { print $6 }' | tr '\n' ' ')"
		# the package's own launcher script: read it for settings ours must keep
		if dpkg-deb --fsys-tarfile "$work/p.deb" | tar -xO ./usr/bin/chromium >"$work/launcher" 2>/dev/null; then
			printf '# %s /usr/bin/chromium (replaced by images/mkosi.extra/usr/local/bin/chromium):\n' "$p"
			sed 's/^/#     /' "$work/launcher"
		fi
		mkdir "$work/ctl"
		dpkg-deb -e "$work/p.deb" "$work/ctl"
		for sc in preinst postinst prerm postrm; do
			if [ -f "$work/ctl/$sc" ]; then
				printf '# %s maintainer script %s:\n' "$p" "$sc"
				sed 's/^/#     /' "$work/ctl/$sc"
			fi
		done
		rm -rf "$work/ctl" "$work/p.deb"
	done
	;;
mirror)
	[ $# -eq 1 ] || die "usage: chromium_fetch.sh mirror DIR"
	debs=$(sed -n 's/^DEB=//p' "$lock")
	[ -n "$debs" ] || die "$lock pins no .deb (no DEB= line)"
	mkdir -p "$1"
	while read -r name version filename sum; do
		obtain "$name" "$version" "$filename" "$sum" "$1/$sum.deb"
		printf '%s  %s\n' "$sum" "$sum.deb"
	done <<<"$debs"
	;;
install)
	[ $# -eq 2 ] || die "usage: chromium_fetch.sh install ROOT CACHE"
	root=$1
	cache=$2
	debs=$(sed -n 's/^DEB=//p' "$lock")
	[ -n "$debs" ] || die "$lock pins no .deb (no DEB= line): run 'chromium_fetch.sh pin' on a build machine and commit the lines"
	# Every file is here and verified before the image root is touched.
	mkdir -p "$cache"
	while read -r name version filename sum; do
		obtain "$name" "$version" "$filename" "$sum" "$cache/$(basename -- "$filename")"
	done <<<"$debs"
	dest=$root/opt/chromium
	rm -rf "${dest:?}"
	install -d -m 0755 "$dest"
	while read -r name version filename sum; do
		deb=$cache/$(basename -- "$filename")
		mkdir "$work/ctl"
		dpkg-deb -e "$deb" "$work/ctl"
		for sc in preinst postinst prerm postrm; do
			if [ -f "$work/ctl/$sc" ] && [ "$(key MAINTAINER_SCRIPTS)" != reviewed ]; then
				die "DEB $name has a $sc script and sums.txt MAINTAINER_SCRIPTS is not 'reviewed'"
			fi
		done
		dpkg-deb -f "$deb" Depends >>"$work/depends"
		printf '%s\n' "$name" >>"$work/own"
		rm -rf "$work/ctl"
		dpkg-deb -x "$deb" "$dest"
	done <<<"$debs"
	# The library list is driven by the packages' Depends: every group needs an
	# alternative that the image has (or a virtual package it provides), or is
	# one of the pinned .debs. A miss fails the build with the list to add to
	# mkosi.conf.
	# shellcheck disable=SC2016 # the ${...} are dpkg-query fields, not shell expansions
	have=$(chroot "$root" dpkg-query -W -f='${db:Status-Status} ${Package} ${Provides}\n' |
		awk '$1 == "installed" { for (i = 2; i <= NF; i++) { gsub(/,/, "", $i); print $i } }' | sort -u)
	missing=
	while IFS= read -r group; do
		[ -n "$group" ] || continue
		ok=0
		IFS='|' read -ra alts <<<"$group"
		for a in "${alts[@]}"; do
			a=$(printf '%s' "$a" | sed 's/([^)]*)//; s/\[[^]]*\]//; s/<[^>]*>//; s/^ *//; s/ *$//; s/:any$//')
			if printf '%s\n' "$have" | grep -qxF -- "$a" || grep -qxF -- "$a" "$work/own"; then
				ok=1
				break
			fi
		done
		[ "$ok" = 1 ] || missing="$missing
	$group"
	done < <(tr ',' '\n' <"$work/depends" | sed 's/^ *//; s/ *$//' | sort -u)
	[ -z "$missing" ] ||
		die "the image has none of these Depends of the Chromium packages; add each to mkosi.conf (or re-pin):$missing"
	[ -x "$dest/usr/lib/chromium/chromium" ] ||
		die "usr/lib/chromium/chromium is not in the payload (the AppArmor profile, the wrapper and the tests name /opt/chromium/usr/lib/chromium/chromium)"
	# No setuid-root helper in the image: the package's postinst would make
	# chrome-sandbox setuid (4555); we remove it, so Chromium cannot fall back to
	# it and uses the user-namespace sandbox the AppArmor profile allows.
	rm -f "$dest/usr/lib/chromium/chrome-sandbox"
	if [ -n "$(find "$dest" -type f \( -perm -4000 -o -perm -2000 \) -print -quit)" ]; then
		die "the payload has a setuid or setgid file: $(find "$dest" -type f \( -perm -4000 -o -perm -2000 \) -print | head -n 3 | tr '\n' ' ')"
	fi
	# The libraries are proven, not guessed: every binary and library of the
	# browser must resolve inside the image root.
	notfound=$(find "$dest/usr/lib/chromium" -maxdepth 1 -type f \( -name chromium -o -name 'chrome_crashpad_handler' -o -name '*.so' -o -name '*.so.*' \) |
		while read -r f; do
			chroot "$root" ldd "${f#"$root"}" 2>&1 | sed -n 's/^[[:space:]]*\(.*\) => not found.*/\1/p'
		done | sort -u)
	[ -z "$notfound" ] ||
		die "the browser needs libraries the image does not have; add the packages that provide them to mkosi.conf: $(printf '%s' "$notfound" | tr '\n' ' ')"
	# The licence ships where dpkg puts it; the full third-party credits are in
	# the browser at chrome://credits.
	[ -f "$dest/usr/share/doc/chromium/copyright" ] ||
		die "the .deb carries no usr/share/doc/chromium/copyright; the image must ship the browser's licence"
	install -D -m 0644 "$dest/usr/share/doc/chromium/copyright" "$root/usr/share/doc/chromium/copyright"
	;;
*)
	die "usage: chromium_fetch.sh pin PACKAGE... | mirror DIR | install ROOT CACHE"
	;;
esac
