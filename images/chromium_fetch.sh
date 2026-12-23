#!/usr/bin/env bash
# chromium_fetch.sh: the pinned Chromium .debs of images/chromium/sums.txt.
#
#   chromium_fetch.sh pin PACKAGE...        print the sums.txt lines for the
#                                           archive's current PACKAGEs (run once
#                                           on a build machine, review, commit)
#   chromium_fetch.sh install ROOT CACHE    verify and unpack into ROOT/opt/chromium
#
# The chain, every step fail-closed: the archive key must have the pinned
# fingerprint; Release must verify against it; Release must name the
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
	local d=$1 got
	fetch "$key_url" "$d/key.bin"
	gpg --batch --no-default-keyring --keyring "$d/pin.kbx" --import "$d/key.bin" 2>/dev/null ||
		die "the archive key does not import"
	got=$(gpg --batch --no-default-keyring --keyring "$d/pin.kbx" --list-keys --with-colons 2>/dev/null |
		awk -F: '$1 == "fpr" { print toupper($10) }')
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
install)
	[ $# -eq 2 ] || die "usage: chromium_fetch.sh install ROOT CACHE"
	root=$1
	cache=$2
	debs=$(sed -n 's/^DEB=//p' "$lock")
	[ -n "$debs" ] || die "$lock pins no .deb (no DEB= line): run 'chromium_fetch.sh pin' on a build machine and commit the lines"
	verify_archive "$work"
	dest=$root/opt/chromium
	rm -rf "${dest:?}"
	install -d -m 0755 "$dest"
	mkdir -p "$cache"
	while read -r name version filename sum; do
		if [ -z "$sum" ] || [ "${#sum}" -ne 64 ]; then
			die "DEB $name: no recorded sha256"
		fi
		stanza=$(entry "$name" "$version")
		[ -n "$stanza" ] || die "the pinned $name $version is gone from the archive; run chromium_fetch.sh pin $name and review"
		[ "$(printf '%s\n' "$stanza" | field Filename)" = "$filename" ] || die "DEB $name: Filename differs from the index"
		[ "$(printf '%s\n' "$stanza" | field SHA256)" = "$sum" ] || die "DEB $name: the pinned sha256 differs from the signed index"
		deb=$cache/$(basename -- "$filename")
		if ! { [ -f "$deb" ] && printf '%s  %s\n' "$sum" "$deb" | sha256sum -c --status; }; then
			fetch "$repo/$filename" "$deb.part"
			printf '%s  %s\n' "$sum" "$deb.part" | sha256sum -c --status || {
				rm -f "$deb.part"
				die "sha256 mismatch for $filename (want $sum); nothing was installed"
			}
			mv -f "$deb.part" "$deb"
		fi
		mkdir "$work/ctl"
		dpkg-deb -e "$deb" "$work/ctl"
		for sc in preinst postinst prerm postrm; do
			if [ -f "$work/ctl/$sc" ] && [ "$(key MAINTAINER_SCRIPTS)" != reviewed ]; then
				die "DEB $name has a $sc script and sums.txt MAINTAINER_SCRIPTS is not 'reviewed'"
			fi
		done
		printf '%s\n' "$stanza" | field Depends >>"$work/depends"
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
	die "usage: chromium_fetch.sh pin PACKAGE... | install ROOT CACHE"
	;;
esac
