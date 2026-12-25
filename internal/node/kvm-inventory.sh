#!/usr/bin/env bash
# KVM test inventory: every KVM test of the KVM packages against the -run
# pattern of every stage of the KVM round scripts. Run from the repository root.
# It compiles one test binary per package and only lists their tests
# (-test.list), so it needs no KVM, no image and no root.
#
#   bash internal/node/kvm-inventory.sh
#
# KVM_INV_SOURCE=1: names from the sources instead of binaries (a dry run that
# compiles nothing).
#
# A KVM test: named TestKVM*, or gated on KVM (its body, or a helper it calls,
# calls requireKVM or reads BBRAFT_TEST_KVM or a KVM gate constant; a mention
# of the name alone does not count, and helper-process variables do not gate).
#
# Output, one line each, fields separated by one space:
#   KVM-INVENTORY <pkg> <test> gate=<kvm|none> p5=<stages|-> optin=<stages|-> older=<script:stage,...|->
#   KVM-INVENTORY-NONE <pkg> <test>        no stage of any round script runs it
#   KVM-INVENTORY-DEAD <script> <stage> <pattern>    a pattern matching no test
#   KVM-INVENTORY-SUMMARY tests=N default=A optin=B older=C pure=D none=E
# A stage marked "~" runs only some subtests of the test (its pattern has a /).
# default: in a stage of phase5-kvm-round.sh's default list; optin: only in a
# phase5 stage someone has to name; older: only in an older round script;
# pure: not gated, in no stage, so make check runs it.
# Exit 1 when a KVM test is in no stage (a NONE line) or the inventory itself
# cannot be trusted.
set -uo pipefail

pkgs="internal/node internal/node/memhelper internal/node/nbd internal/node/storage internal/guest"
p5=internal/node/phase5-kvm-round.sh
older="internal/node/phase4-kvm-round.sh internal/node/phase3-kvm-round.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

# gated DIR: the functions of DIR's test files that are gated on KVM.
gated() {
	awk '
		FNR == 1 { fn = "" }
		/^[[:space:]]*\/\// { next }
		/^func / {
			line = $0
			sub(/^func /, "", line)
			sub(/^\([^)]*\) /, "", line)
			match(line, /^[A-Za-z0-9_]+/)
			fn = substr(line, 1, RLENGTH)
			body[fn] = body[fn] "\n" substr(line, RLENGTH + 1)
			next
		}
		/^(var|const|type)[ (]/ { fn = "" }
		fn != "" { body[fn] = body[fn] "\n" $0 }
		END {
			for (f in body)
				if (body[f] ~ /requireKVM\(|Getenv\(("BBRAFT_TEST_KVM"|jailKVMGateEnv|jailKVMUnitsEnv|kvmNetGateEnv)\)/) g[f] = 1
			do {
				more = 0
				for (f in body) {
					if (f in g) continue
					for (h in g)
						if (body[f] ~ ("(^|[^A-Za-z0-9_.])" h "\\(")) { g[f] = 1; more = 1; break }
				}
			} while (more)
			for (f in g) print f
		}' "$1"/*_test.go
}

# patterns SCRIPT: "<stage> <pattern>" for every -run pattern, by the
# "if want STAGE" block it stands in. scan_stage holds the pattern of the scan
# and scanmut stages.
patterns() {
	awk -v q="'" '
		/^if want [a-z0-9-]+; then/ { stage = $3; sub(/;$/, "", stage); next }
		/^scan_stage\(\)/ { stage = "scan" }
		/^fi$/ || (/^}$/ && stage == "scan") { stage = "" }
		stage != "" && /nodecmd |rootcmd |-run |-test\.run / {
			line = $0
			re = q "\\^[^" q "]*" q
			while (match(line, re)) {
				print stage, substr(line, RSTART + 1, RLENGTH - 2)
				line = substr(line, RSTART + RLENGTH)
			}
		}' "$1"
}

# list KEY REGEXP: the top-level tests of package KEY that REGEXP selects.
list() {
	if [ "${KVM_INV_SOURCE:-}" = 1 ]; then
		grep -E -- "$2" "$tmp/$1.all"
	else
		"$tmp/$1.test" -test.list "$2" | grep -E '^(Test|Fuzz)'
	fi
}

keys=()
for p in $pkgs; do
	key=${p//\//_}
	keys+=("$key")
	if [ "${KVM_INV_SOURCE:-}" = 1 ]; then
		sed -n -E 's/^func ((Test|Fuzz)[A-Za-z0-9_]*)\(.*\*testing\.[TF]\).*/\1/p' "$p"/*_test.go | sort -u >"$tmp/$key.all"
	else
		go test -c -o "$tmp/$key.test" "./$p" || exit 1
		"$tmp/$key.test" -test.list . | grep -E '^(Test|Fuzz)' >"$tmp/$key.all" || exit 1
	fi
	gated "$p" | sort -u >"$tmp/$key.gated"
	# The KVM tests of the package.
	{ grep '^TestKVM' "$tmp/$key.all"; grep -Fxf "$tmp/$key.gated" "$tmp/$key.all"; } | sort -u >"$tmp/$key.kvm"
done

# The stage blocks of phase5 must all give a pattern, or the list below lies.
read -r default_stages < <(sed -n -E 's/^stages=\$\{P5_KVM_STAGES:-(.*)\}$/\1/p' "$p5")
[ -n "$default_stages" ] || { echo "KVM-INVENTORY-ERROR no default stage list in $p5"; exit 1; }
patterns "$p5" >"$tmp/p5"
for s in $(sed -n -E 's/^if want ([a-z0-9-]+); then.*/\1/p' "$p5" | sort -u); do
	case $s in image | check | scanmut) continue ;; esac
	grep -q "^$s " "$tmp/p5" || { echo "KVM-INVENTORY-ERROR stage $s of $p5 gives no pattern"; exit 1; }
done

# hits: "<key> <test> <script> <stage>" for every pattern that selects a test.
: >"$tmp/hits"
for script in $p5 $older; do
	name=$(basename "$script" -kvm-round.sh)
	while read -r stage pattern; do
		mark=
		case $pattern in */*) mark='~' ;; esac
		found=0
		for key in "${keys[@]}"; do
			while IFS= read -r t; do
				echo "$key $t $name $stage$mark" >>"$tmp/hits"
				found=1
			done < <(list "$key" "${pattern%%/*}")
		done
		# Other patterns are of packages not listed here (netns, guest, units).
		case $pattern in
		*KVM* | *MemHelper*) [ "$found" = 1 ] || echo "KVM-INVENTORY-DEAD $name $stage $pattern" ;;
		esac
	done < <(patterns "$script")
done

total=0 n_default=0 n_optin=0 n_older=0 n_pure=0 n_none=0
for key in "${keys[@]}"; do
	while IFS= read -r t; do
		def= opt= old=
		while read -r name stage; do
			if [ "$name" != phase5 ]; then
				old+="${old:+,}$name:$stage"
				continue
			fi
			# scan_stage serves the scanmut stage too, which is in the default list.
			case " $default_stages " in
			*" ${stage%\~} "*) def+="${def:+,}$stage" ;;
			*) opt+="${opt:+,}$stage" ;;
			esac
		done < <(awk -v k="$key" -v t="$t" '$1 == k && $2 == t && !seen[$3 " " $4]++ { print $3, $4 }' "$tmp/hits")
		gate=none
		grep -qx "$t" "$tmp/$key.gated" && gate=kvm
		total=$((total + 1))
		pkg=${key//_//}
		echo "KVM-INVENTORY $pkg $t gate=$gate p5=${def:--} optin=${opt:--} older=${old:--}"
		if [ -n "$def" ]; then
			n_default=$((n_default + 1))
		elif [ -n "$opt" ]; then
			n_optin=$((n_optin + 1))
		elif [ -n "$old" ]; then
			n_older=$((n_older + 1))
		elif [ "$gate" = none ]; then
			n_pure=$((n_pure + 1))
		else
			n_none=$((n_none + 1))
			echo "KVM-INVENTORY-NONE $pkg $t"
		fi
	done <"$tmp/$key.kvm"
done
echo "KVM-INVENTORY-SUMMARY tests=$total default=$n_default optin=$n_optin older=$n_older pure=$n_pure none=$n_none"
[ "$n_none" -eq 0 ]
