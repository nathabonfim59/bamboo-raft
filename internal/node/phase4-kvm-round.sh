#!/usr/bin/env bash
# Phase 4 node KVM round: builds the image from this tree, then runs the
# Phase 4 part A exit run of the node's KVM tests in bounded stages: the
# output and environment tests, the jailed acceptance and the network
# acceptance with every Phase 4 group, and the unit tests the exit names.
#
# Throwaway test VM only, never a workstation or a node. Run it from the
# repository root as the normal VM user with passwordless sudo; only the setup
# scripts and the already-built test binaries run as root:
#
#   bash internal/node/phase4-kvm-round.sh
#
# Needs what internal/node/jail-acceptance.sh and phase3-kvm-round.sh need:
# /dev/kvm, /dev/vhost-vsock, /dev/vhost-net, /dev/net/tun, QEMU, systemd >= 254
# on cgroup v2, mise with ansible, the image build's tools, and sshd for the
# guest session tests. The environment and network stages also need what
# internal/node/network-test-setup.sh sets up (ssh, scp, sftp, ip, nft,
# unshare, setpriv), and the environment stage git, qemu-img and the older
# image of images/out (see below). The jail stage needs what
# jail-acceptance.sh needs (the pinned garage binary on PATH, nsenter). The
# units stage needs parkana 1.2.2 named by BBRAFT_TEST_PARKANA in the
# environment of the script (the test machine's base image sets it for login
# shells); without it TestParkana fails the stage, it never skips. The host crash case needs unprivileged user and mount namespaces
# (unshare); Ubuntu 24.04 may forbid them by default
# (kernel.apparmor_restrict_unprivileged_userns=0 lifts that, and the nodeproc
# stage does it, see below): without them that case fails by itself, with
# BBRAFT_TEST_REQUIRE_ALL=1 (which the stages set).
#
# Stages, each with its own time bound; a failed stage does not stop the
# later ones, and the script exits non-zero when any stage failed:
#
#   image        make -C images image (skipped when images/out/<version>
#                exists); prints the size of every image in images/out
#   guestroot    ./internal/guest TestRootEnviron* as root
#                (BBRAFT_TEST_FILES_ROOT=1; TestRootEnvironNotWritable and
#                TestRootEnvironStuckLink must pass)
#   guestsession the sshd tests of the session wrapper as the normal user
#                (they skip as root): cmd/bbraft-guest TestSessionSSH,
#                TestSessionZsh, TestSessionFacts, TestSessionKeys and
#                TestSessionUserEnvironment must pass, TestAuthorizedKeys* run.
#                They need newuidmap (package uidmap) and entries of the
#                normal user in /etc/subuid and /etc/subgid; when one is
#                missing the stage fails with a line saying so
#   conform      TestKVMConformanceDirect and TestKVMConformanceLink: the whole
#                suite with the Output and Environment groups, the node
#                restarted in process
#   output       TestKVMOutputExact, TestKVMOutputNodeKill (20 SIGKILLs of the
#                node, the seed is logged), TestKVMOutputQEMUKilled and
#                TestKVMOutputOverhead (the medians and spreads are in the log)
#   freezereport TestKVMFreezeReport (a real Freeze whose Thaw is never answered
#                must explain itself: agent goroutines, blocked tasks and kernel
#                stacks, console end, QEMU state) and TestKVMFreezeReportTiming
#                (SaveSnapshot with and without the report wrapper, 5 runs each)
#   nodeproc     TestKVMOutputNodeProcess, the suite's Output group against a
#                node process of its own: SIGKILL restarts and the host crash
#   jail         TestKVMJailAcceptance (Link and Direct) through
#                jail-acceptance.sh: the jailed production unit, tap network,
#                Garage, the whole suite with every Phase 4 group and all five
#                Phase 4 hooks (the node restarted by SIGKILL of the unit's
#                main; the host crashed: the whole unit killed, journals cut,
#                another boot id), every Output and Environment case,
#                Processes and Erase must pass. It runs the jailed Output
#                group with NodeRestart and HostCrash
#   network      TestKVMNetworkAcceptance (Direct and Link on a real tap
#                network, the suite's Phase 1, Phase 3 and Phase 4 groups with
#                SSH dialled through the real ingress), TestKVMPortThroughput
#                and TestKVMPortStreams, as root through sudo. Its node
#                helper has no restart, crash or guest-call hook: the Output
#                cases NodeRestart and HostCrash and the GuestCalls group
#                skip there, on the allowed list, and the jail stage proves
#                them
#   processes    optional, never in the default list: only the suite's
#                Processes case of TestKVMNetworkAcceptance, Direct and Link,
#                5 times each (-test.count=5), with the network stage's setup
#                and environment. Every run must pass, so each Processes case
#                must show 5 PASS lines. It repeats the case whose command_id
#                once came too late (once in about 29 runs). Bound 15 minutes:
#                one Direct or Link pass of the network stage spends about 15 s
#                outside its suite and 11 s in Processes, so 5 runs of both are
#                about 5 minutes; three times that leaves room for a slow
#                machine
#   units        the unit tests of the exit run, with -v so that each shows
#                its PASS line: TestRecoverEveryCut and FuzzRecover (its seed
#                corpus) of internal/node/outjournal, TestDropDuringFetch of
#                internal/node/chunkcache, TestCaptureLogChanged (every case)
#                of internal/node, TestParkana (a real parkana 1.2.2) and
#                TestSinkDown of internal/logsink
#   environment  the environment tests on a real tap network, as root through
#                sudo (the node and QEMU run as the normal user): TestKVMEnvSSH,
#                TestKVMEnvNotOnDisk, TestKVMGitCredential, TestKVMOldGuest,
#                TestKVMEnvFullDisk and the suite's Environment/HoldIngress
#                (TestKVMEnvHold). TestKVMOldGuest needs the older image
#                ubuntu-24.04-v2 (P4_KVM_OLD_IMAGE) in images/out; a missing
#                one fails the stage. Its node reads that image from a cold
#                disk (it is never warmed: a fresh node does the same), so
#                its helper gets 6 minutes to be ready; the log shows the
#                time it took, the image's size and the node's
#                "image verified" lines. Before the stage a disk baseline
#                ("== disk baseline: ...") times a 1 GiB direct read of the
#                image directory's block device, far from its start and never
#                of the image files, to compare with; it is bounded to 60 s
#                and its failure is a printed line, not a failed round
#   netns        TestNetnsIngressHold and TestNetnsRawPorts of
#                internal/node/net as root, with BBRAFT_TEST_NET=1
#   erase        TestKVMEraseKeepsCopies: the erase of a sandbox with a saved
#                snapshot, a fork and a planted orphan answers 0; the fork
#                boots again and a new VM from the snapshot reads its file
#   check        make check
#
# A SKIP is a failure, in every stage, unless it is on the allowed list
# below with its reason; and a -run pattern that matches nothing fails, because
# every stage names the tests that must have passed.
#
# Environment overrides:
#   P4_KVM_BUDGET_MINUTES  whole-run budget (default 110); a stage that needs
#                          more than what is left is skipped, and reported as
#                          a failure
#   P4_KVM_STAGES          space-separated subset of the stages above; the
#                          default is every stage but processes
#   P4_KVM_OLD_IMAGE       the image of images/out that predates the
#                          environment (default ubuntu-24.04-v2)
#
# The machine of a round lives at most 120 minutes (8 CPUs, 16 GB), so the
# round is run in four parts, each on a machine of its own with a budget of
# 110 minutes (P4_KVM_BUDGET_MINUTES). The stage bounds of the parts add up
# to 35+10+10+45+45 = 145, 35+65+10+25 = 135, 35+60+15 = 110 and
# 35+30+55+10+10 = 140 minutes. Where they exceed the budget, the part relies
# on the image build taking about a minute in practice (the image is built
# once and reused, or the stage is skipped), and on the stages ending well
# within their bounds. A stage whose bound no longer fits in what is left of
# the budget is refused, and a refused stage fails the round, so a part that
# runs long fails loudly instead of overrunning the machine:
#
#   P4_KVM_STAGES='image guestroot guestsession conform output'  bash internal/node/phase4-kvm-round.sh
#   P4_KVM_STAGES='image jail units check'                       bash internal/node/phase4-kvm-round.sh
#   P4_KVM_STAGES='image network freezereport'                   bash internal/node/phase4-kvm-round.sh
#   P4_KVM_STAGES='image nodeproc environment netns erase'       bash internal/node/phase4-kvm-round.sh
#
# The optional processes stage (15 minutes) goes on a part with room for it,
# or on its own: P4_KVM_STAGES='image processes'.
#
# guestsession and nodeproc run with the AppArmor restriction on
# unprivileged user namespaces lifted (Ubuntu 24.04 sets it); see with_userns.
# The value is put back after each, and by the EXIT trap, and the log shows it
# around them and at the start of conform, jail, network, units and check,
# which run under the default.
set -uo pipefail

budget=${P4_KVM_BUDGET_MINUTES:-110}
stages=${P4_KVM_STAGES:-image guestroot guestsession conform output freezereport nodeproc jail network environment netns erase units check}
start=$(date +%s)

if [ "$(id -u)" = 0 ]; then
	echo "phase4-kvm-round: run as the normal user; only test binaries run under sudo" >&2
	exit 2
fi
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root" || exit 1
[ -f go.mod ] && [ -d images ] || {
	echo "phase4-kvm-round: $root is not the repository root" >&2
	exit 1
}

version=$(tr -d '[:space:]' <images/version)
image=$root/images/out/$version
# The tests pick the lowest image id of a collection, and a test VM may hold
# older published images in images/out: they get a collection holding only
# this tree's image (hard links beside images/out, a copy across filesystems).
collection=$root/images/out-round
work=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-p4-kvm.XXXXXX")
logs=$work/logs
mkdir -p "$logs" "$work/bin"
# Registered before anything starts: the binaries go with the script, and a
# sysctl value that with_userns changed is put back. Every process a stage
# starts is bounded by timeout and ends with its stage.
userns_key=kernel.apparmor_restrict_unprivileged_userns
userns_saved=
restore_userns() {
	if [ -n "$userns_saved" ]; then
		sudo sysctl -q -w "$userns_key=$userns_saved" >/dev/null 2>&1
		userns_saved=
	fi
}
trap 'rm -rf "$work/bin"; restore_userns' EXIT

declare -a results=()
failed=0

# Skips that are allowed, each with the reason: "regexp of the test name :: why".
# The names are those of "--- SKIP: name" lines of go test -v.
allowed_skips=(
	'^TestKVMConformanceDirect/Output/(NodeRestart|HostCrash)$ :: an in-process node over bufconn cannot be restarted or crashed; TestKVMOutputNodeProcess covers both'
	'^TestKVMConformanceLink/Output/HostCrash$ :: the in-process node cannot lose its host; TestKVMOutputNodeProcess covers it'
	'^TestKVMNetworkAcceptance/(Direct|Link)/AllPhase1/Output/(NodeRestart|HostCrash)$ :: the network acceptance has no restart or crash of its node helper; the jail stage (TestKVMJailAcceptance, the jailed unit) and the nodeproc stage prove both'
	'^TestKVMNetworkAcceptance/(Direct|Link)/AllPhase1/GuestCalls$ :: the network acceptance has no guest-call hook in its node helper (never had, since Phase 3); the jail stage (TestKVMJailAcceptance) proves GuestCalls on Link and Direct'
	'^TestKVMNetworkAcceptance/(Direct|Link)/AllPhase1/Phase6/DesktopView/OldNode$ :: the real node honours desktop_views; OldNode is for a node that does not (nodefake with OldDesktopViews, internal/nodefake tests)'
)

# The cases of the suite's Output group (internal/nodetest/phase4_output.go).
# Every one must show --- PASS, so that a case the suite leaves out without a
# word (Stop and Reset need their options) fails the round. NodeRestart and
# HostCrash are separate: some runs skip them, with the allow-list above.
output_cases=(Binary Endings NotCaptured Repeated Cap ReadErrors JournalFirst Detached
	Redelivery Superseded Window Discard ShortenedLog Stop Delete Reset)

# The cases of the suite's Environment group (internal/nodetest/phase4_env.go;
# NotWritable is the guest's full-disk case). Direct and Link run all of them:
# both nodes have Stop, Reset and a store, so none is left out.
environment_cases=(Apply Revisions Paths Scrub Largest Errors NotInSnapshot
	EndsWithStop EndsWithReset HoldIngress NotWritable)

# envcases PREFIX: PREFIX/Environment/<case> for every Environment case.
envcases() {
	local prefix=$1 c
	echo "$prefix/Environment"
	for c in "${environment_cases[@]}"; do
		echo "$prefix/Environment/$c"
	done
}

# cases PREFIX [CASE...]: PREFIX/Output/<case> for every Output case and the
# extra cases named.
cases() {
	local prefix=$1 c
	shift
	echo "$prefix/Output"
	for c in "${output_cases[@]}" "$@"; do
		echo "$prefix/Output/$c"
	done
}

want() { case " $stages " in *" $1 "*) return 0 ;; esac; return 1; }
left() { echo $((budget - ($(date +%s) - start) / 60)); }

# check_log LOG TEST...: prints a line for each problem found in a go test -v
# log and returns non-zero if there is one: a SKIP that is not allowed, a test
# that did not pass (a -run pattern that matched nothing is the same thing),
# and go test's own warning that nothing ran.
check_log() {
	local log=$1 bad=0 name quoted entry want_re why allowed
	shift
	while IFS= read -r name; do
		allowed=
		for entry in "${allowed_skips[@]}"; do
			want_re=${entry%% :: *}
			why=${entry#* :: }
			if [[ $name =~ $want_re ]]; then
				allowed=$why
				break
			fi
		done
		if [ -n "$allowed" ]; then
			echo "   allowed skip: $name ($allowed)"
		else
			echo "-- UNEXPECTED SKIP: $name"
			bad=1
		fi
	done < <(sed -n -E 's/^ *--- SKIP: ([^ ]+).*/\1/p' "$log")
	if grep -q 'no tests to run' "$log"; then
		echo "-- the -run pattern matched nothing"
		bad=1
	fi
	for name in "$@"; do
		quoted=$(printf '%s' "$name" | sed 's/[][\\.*^$+?(){}|]/\\&/g')
		if ! grep -Eq "^ *--- PASS: ${quoted}( |$)" "$log"; then
			echo "-- NOT PASSED: $name"
			bad=1
		fi
	done
	return "$bad"
}

# stage NAME MINUTES [-- TEST...] -- CMD...: runs CMD bounded to MINUTES, full
# output in $logs/NAME.log, test verdict lines and the tail on stdout. The
# TESTs before the second -- are the tests that must show --- PASS in the log
# (see check_log); without them only the exit code counts.
stage() {
	local name=$1 minutes=$2 t0 rc=0 chk=0
	shift 2
	local -a must=()
	if [ "${1:-}" = "--" ]; then
		shift
		while [ "$#" -gt 0 ] && [ "$1" != "--" ]; do
			must+=("$1")
			shift
		done
		shift
	fi
	if [ "$(left)" -lt "$minutes" ]; then
		echo "== $name: only $(left)m of the budget left, needs ${minutes}m"
		results+=("FAIL $name (skipped: no budget)")
		failed=1
		return
	fi
	t0=$(date +%s)
	echo "== $name (bound ${minutes}m, $(left)m of the budget left)"
	timeout --kill-after=120s "${minutes}m" "$@" >"$logs/$name.log" 2>&1
	rc=$?
	grep -E '^ *(--- (PASS|FAIL|SKIP)|ok |FAIL|panic:)|seed|median|MiB/s|selected .*image|memory pressure|image verified|ready after|root\.qcow2 is' "$logs/$name.log" | tail -n 200
	if [ "${#must[@]}" -gt 0 ] || grep -q -- '--- SKIP' "$logs/$name.log"; then
		check_log "$logs/$name.log" "${must[@]}" || chk=1
	fi
	if [ "$rc" -ne 0 ]; then
		# Every assertion message (file.go:line: ...) with its continuation
		# lines, so a failure deep in a long run is not lost to the tail.
		echo "-- $name: assertion lines"
		awk '/^ +[A-Za-z0-9_]+\.go:[0-9]+: /{n=6} n>0{print; n--}' "$logs/$name.log" | head -n 400
		echo "-- $name: last 40 lines"
		tail -n 40 "$logs/$name.log"
	fi
	if [ "$rc" -ne 0 ] || [ "$chk" -ne 0 ]; then
		failed=1
		results+=("FAIL $name (exit $rc, checks $([ "$chk" -eq 0 ] && echo ok || echo failed), $(( ($(date +%s) - t0) / 60 ))m)")
	else
		results+=("PASS $name ($(( ($(date +%s) - t0) / 60 ))m)")
	fi
}

# with_userns CMD...: runs CMD (a stage) with the AppArmor restriction on
# unprivileged user namespaces lifted, and puts the value it read back right
# after, and in the EXIT trap if the script is interrupted. Where the key does
# not exist, or is 0 already, it changes nothing. Other stages run under the
# default: the jailer tests need it.
with_userns() {
	local cur
	show_userns "before ${*:1:2}"
	if cur=$(sysctl -n "$userns_key" 2>/dev/null) && [ "$cur" != 0 ]; then
		userns_saved=$cur
		sudo sysctl -q -w "$userns_key=0" >/dev/null 2>&1 || userns_saved=
		show_userns "lifted for the stage"
	fi
	"$@"
	restore_userns
	show_userns "after ${*:1:2}"
}

# show_userns WHEN: prints the current value of the key, so that the log shows
# which stages ran under the default.
show_userns() {
	echo "== $userns_key = $(sysctl -n "$userns_key" 2>/dev/null || echo 'absent') ($1)"
}

# sshd_test_prerequisites: prints what the sshd tests of the session wrapper need
# and the machine lacks (newuidmap of package uidmap, and subordinate id ranges
# of the normal user), or nothing.
sshd_test_prerequisites() {
	local who missing= f
	who="$(id -un)|$(id -u)"
	command -v newuidmap >/dev/null 2>&1 || missing="$missing newuidmap(package uidmap)"
	for f in subuid subgid; do
		grep -Eq "^($who):" "/etc/$f" 2>/dev/null || missing="$missing /etc/$f-entry-of-$(id -un)"
	done
	echo "$missing"
}

# network_setup: prepares the host for the tests on a real tap network
# (network-test-setup.sh), once per run; its log is network-setup.log.
network_ready=
network_setup() {
	[ -n "$network_ready" ] && return 0
	network_ready=1
	# shellcheck disable=SC2024 # the log belongs to the calling user
	sudo env BBRAFT_TEST_VM_SETUP=1 BBRAFT_TEST_KVM_NET_SETUP=1 \
		sh internal/node/network-test-setup.sh >"$logs/network-setup.log" 2>&1 ||
		{ echo "network setup failed:"; tail -n 30 "$logs/network-setup.log"; }
}

# disk_baseline DIR: times a direct (page cache bypassing) read of 1 GiB of the
# block device that holds DIR, starting halfway into the device, and prints it
# as "== disk baseline: ...", to compare with the node's "image verified"
# lines. It never reads the image files, is bounded to 60 s (an interrupted
# dd still prints what it read), and a failure is a printed line, never a
# failed round. On a volume restored from a snapshot raw blocks may read
# faster (never written) or slower (fetched on first read) than file data:
# it is a reference, not a verdict.
disk_baseline() {
	local dir=$1 dev size skip out rc
	dev=$(findmnt -n -o SOURCE --target "$dir" 2>/dev/null)
	if [ -z "$dev" ] || [ ! -b "$dev" ]; then
		echo "== disk baseline: no block device under $dir (${dev:-none})"
		return 0
	fi
	size=$(sudo blockdev --getsize64 "$dev" 2>/dev/null) || size=0
	if [ "$size" -lt $((2 << 30)) ]; then
		echo "== disk baseline: $dev is ${size} bytes, below 2 GiB"
		return 0
	fi
	skip=$((size / 2 / (1 << 20)))
	out=$(sudo timeout --signal=INT --kill-after=10s 60s \
		dd if="$dev" of=/dev/null bs=1M count=1024 skip="$skip" iflag=direct 2>&1)
	rc=$?
	echo "== disk baseline: $dev ($((size >> 30)) GiB), 1 GiB direct read at ${skip} MiB (rc $rc): $(printf '%s\n' "$out" | tail -n 1)"
	return 0
}

# Only the functions run when the script is sourced for a test of them.
if [ "${P4_KVM_SOURCE_ONLY:-}" = 1 ]; then
	return 0 2>/dev/null || exit 0
fi

if want image; then
	if [ -d "$image" ]; then
		results+=("SKIP image ($image exists)")
	else
		stage image 35 make -C images image
	fi
	for dir in "$root"/images/out/*/; do
		[ -f "$dir/manifest.json" ] || continue
		echo "== image $(basename "$dir"): root.qcow2 $(stat -c %s "$dir/root.qcow2") bytes, $(du -sh "$dir" | cut -f1) on disk"
	done
fi

rm -rf "$collection"
mkdir -p "$collection"
if [ -d "$image" ]; then
	cp -al "$image" "$collection/" 2>/dev/null || cp -a "$image" "$collection/"
fi
echo "== image collection for the tests: $(ls "$collection")"
# The CPU model override (BBRAFT_TEST_CPU_MODEL=host on nested test VMs) must
# survive sudo, as jail-acceptance.sh passes it.
cpu_env=()
if [ -n "${BBRAFT_TEST_CPU_MODEL:-}" ]; then
	cpu_env=(BBRAFT_TEST_CPU_MODEL="$BBRAFT_TEST_CPU_MODEL")
fi

# node.test is built WITHOUT -race on purpose: under the race detector the lazy
# KVM tests (phase2_lazy_kvm_test.go) need more than a 16 GB machine has. They
# hold about 2.3 GB of live Go heap (the in-memory snapshot store), and the race
# runtime adds about 9 GB outside the Go heap, which GOMEMLIMIT does not bound:
# the test process reached 13.5-14 GB RSS and the OOM killer ended it with no
# FAIL, panic or race line (exit 137). Without -race it peaks at about 4.5 GB.
echo "== building test binaries"
go test -c -o "$work/bin/node.test" ./internal/node || exit 1
go test -c -o "$work/bin/guest.test" ./internal/guest || exit 1
go test -c -o "$work/bin/guestcmd.test" ./cmd/bbraft-guest || exit 1
# The in-guest helper of the freeze report: static, started by the KVM tests.
CGO_ENABLED=0 go build -o "$work/bin/freezereport" ./internal/node/testdata/freezereport || exit 1
if want netns; then
	go test -c -o "$work/bin/net.test" ./internal/node/net || exit 1
fi

if want guestroot; then
	# The package's tests read repository files relative to their directory.
	stage guestroot 10 -- TestRootEnvironStore TestRootEnvironForeignMount TestRootEnvironFull TestRootEnvironFitsTwice \
		TestRootEnvironNotWritable TestRootEnvironStuckLink -- \
		sudo env -C internal/guest BBRAFT_TEST_FILES_ROOT=1 PATH="$PATH" \
		"$work/bin/guest.test" -test.run '^TestRootEnviron' -test.v -test.count=1 -test.timeout 8m
fi

if want guestsession; then
	# The sshd tests start an sshd of their own as the normal user and skip as
	# root: run them as the user, so that a skip here is the failure it looks like.
	missing=$(sshd_test_prerequisites)
	if [ -n "$missing" ]; then
		echo "== guestsession: the sshd tests cannot run, missing:$missing"
		results+=("FAIL guestsession (missing:$missing)")
		failed=1
	else
		with_userns stage guestsession 10 -- TestSessionSSH TestSessionZsh TestSessionFacts TestSessionKeys TestSessionUserEnvironment -- \
			env -C cmd/bbraft-guest PATH="$PATH" \
			"$work/bin/guestcmd.test" -test.run '^Test(Session(SSH|Zsh|Facts|Keys|UserEnvironment)|AuthorizedKeys.*)$' -test.v -test.count=1 -test.timeout 8m
	fi
fi

kvm_env=(BBRAFT_TEST_KVM=1 BBRAFT_TEST_REQUIRE_ALL=1 BBRAFT_TEST_IMAGE_DIR="$collection" BBRAFT_TEST_FREEZEREPORT="$work/bin/freezereport" "${cpu_env[@]}")

if want conform; then
	show_userns "start of conform"
	# The suite's Processes group runs on KVM only: the fake launcher's guest
	# is the host, whose processes are the test user's.
	mapfile -t must < <(cases TestKVMConformanceDirect; cases TestKVMConformanceLink NodeRestart
		envcases TestKVMConformanceDirect; envcases TestKVMConformanceLink
		echo TestKVMConformanceDirect/Processes TestKVMConformanceLink/Processes | tr ' ' '\n')
	stage conform 45 -- TestKVMConformanceDirect TestKVMConformanceLink "${must[@]}" -- \
		env "${kvm_env[@]}" \
		"$work/bin/node.test" -test.run '^TestKVMConformance(Direct|Link)$' -test.v -test.count=1 -test.timeout 43m
fi

if want output; then
	stage output 45 -- TestKVMOutputExact TestKVMOutputNodeKill TestKVMOutputQEMUKilled TestKVMOutputOverhead -- \
		env "${kvm_env[@]}" \
		"$work/bin/node.test" -test.run '^TestKVMOutput(Exact|NodeKill|QEMUKilled|Overhead)$' -test.v -test.count=1 -test.timeout 43m
fi

if want freezereport; then
	stage freezereport 15 -- TestKVMFreezeReport TestKVMFreezeReport/WorkingSnapshotGivesNoReport \
		TestKVMFreezeReport/HungThawExplainsItself TestKVMFreezeReportTiming -- \
		env "${kvm_env[@]}" \
		"$work/bin/node.test" -test.run '^TestKVMFreezeReport(Timing)?$' -test.v -test.count=1 -test.timeout 13m
fi

if want nodeproc; then
	# Only the Output group of the suite: the base cases are the conformance
	# stage's.
	mapfile -t must < <(cases TestKVMOutputNodeProcess NodeRestart HostCrash)
	with_userns stage nodeproc 30 -- "${must[@]}" -- \
		env "${kvm_env[@]}" \
		"$work/bin/node.test" -test.run '^TestKVMOutputNodeProcess$/^Output$' -test.v -test.count=1 -test.timeout 28m
fi

if want jail; then
	show_userns "start of jail"
	# Every Output case with NodeRestart and HostCrash, every Environment case,
	# Processes, Erase and GuestCalls, for both clients: the suite runs as
	# AllPhase1.
	mapfile -t must < <(for c in Link Direct; do
		echo "TestKVMJailAcceptance/$c" "TestKVMJailAcceptance/$c/AllPhase1" | tr ' ' '\n'
		cases "TestKVMJailAcceptance/$c/AllPhase1" NodeRestart HostCrash
		envcases "TestKVMJailAcceptance/$c/AllPhase1"
		echo "TestKVMJailAcceptance/$c/AllPhase1/Processes" "TestKVMJailAcceptance/$c/AllPhase1/Erase" | tr ' ' '\n'
		# The network stage's GuestCalls skip relies on this one.
		echo "TestKVMJailAcceptance/$c/AllPhase1/GuestCalls"
	done)
	stage jail 65 -- TestKVMJailAcceptance "${must[@]}" -- \
		env JAIL_ACCEPT_IMAGE="$image" JAIL_ACCEPT_MINUTES=59 \
		bash internal/node/jail-acceptance.sh -run '^TestKVMJailAcceptance$'
fi

if want network; then
	show_userns "start of network"
	network_setup
	# No Phase 2 options here: Output/Reset and Environment/EndsWithReset do
	# not run. NodeRestart, HostCrash and GuestCalls skip, on the allowed list
	# above.
	mapfile -t must < <(for c in Direct Link; do
		echo "TestKVMNetworkAcceptance/$c" "TestKVMNetworkAcceptance/$c/AllPhase1" | tr ' ' '\n'
		cases "TestKVMNetworkAcceptance/$c/AllPhase1" | grep -v '/Output/Reset$'
		envcases "TestKVMNetworkAcceptance/$c/AllPhase1" | grep -v '/Environment/EndsWithReset$'
		echo "TestKVMNetworkAcceptance/$c/AllPhase1/Processes" "TestKVMNetworkAcceptance/$c/AllPhase1/Erase" | tr ' ' '\n'
	done)
	stage network 60 -- TestKVMNetworkAcceptance TestKVMPortThroughput TestKVMPortStreams "${must[@]}" -- \
		sudo env BBRAFT_TEST_KVM_NET=1 BBRAFT_TEST_KVM=1 BBRAFT_TEST_REQUIRE_ALL=1 \
		BBRAFT_TEST_IMAGE_DIR="$collection" PATH="$PATH" "${cpu_env[@]}" \
		"$work/bin/node.test" -test.run '^(TestKVMNetworkAcceptance|TestKVMPortThroughput|TestKVMPortStreams)$' \
		-test.v -test.count=1 -test.timeout 58m
fi

if want processes; then
	show_userns "start of processes"
	network_setup
	processes_runs=5
	mapfile -t must < <(for c in Direct Link; do
		echo "TestKVMNetworkAcceptance/$c" "TestKVMNetworkAcceptance/$c/AllPhase1" "TestKVMNetworkAcceptance/$c/AllPhase1/Processes" | tr ' ' '\n'
	done)
	stage processes 15 -- TestKVMNetworkAcceptance "${must[@]}" -- \
		sudo env BBRAFT_TEST_KVM_NET=1 BBRAFT_TEST_KVM=1 BBRAFT_TEST_REQUIRE_ALL=1 \
		BBRAFT_TEST_IMAGE_DIR="$collection" PATH="$PATH" "${cpu_env[@]}" \
		"$work/bin/node.test" -test.run '^TestKVMNetworkAcceptance$/^(Direct|Link)$/^AllPhase1$/^Processes$' \
		-test.v -test.count="$processes_runs" -test.timeout 13m
	# The stage checks that each case passed once; every run must have.
	for c in Direct Link; do
		n=$(grep -cE "^ *--- PASS: TestKVMNetworkAcceptance/$c/AllPhase1/Processes " "$logs/processes.log" 2>/dev/null)
		n=${n:-0}
		echo "== processes: $c passed $n of $processes_runs runs"
		if [ "$n" -ne "$processes_runs" ]; then
			results+=("FAIL processes ($c/AllPhase1/Processes passed $n of $processes_runs runs)")
			failed=1
		fi
	done
fi

if want environment; then
	# The older image for TestKVMOldGuest: a collection holding only it.
	old_name=${P4_KVM_OLD_IMAGE:-ubuntu-24.04-v2}
	old_collection=$root/images/out-round-old
	rm -rf "$old_collection"
	mkdir -p "$old_collection"
	if [ -d "$root/images/out/$old_name" ]; then
		cp -al "$root/images/out/$old_name" "$old_collection/" 2>/dev/null || cp -a "$root/images/out/$old_name" "$old_collection/"
		echo "== older image for TestKVMOldGuest: $(ls "$old_collection")"
		disk_baseline "$old_collection"
		network_setup
		# TestKVMEnvHold: only the suite's HoldIngress case, in the Environment
		# group; the rest of the suite is the conform stage's.
		stage environment 55 -- TestKVMEnvSSH TestKVMEnvNotOnDisk TestKVMGitCredential TestKVMOldGuest TestKVMEnvFullDisk \
			TestKVMEnvHold TestKVMEnvHold/Environment TestKVMEnvHold/Environment/HoldIngress -- \
			sudo env BBRAFT_TEST_KVM_NET=1 BBRAFT_TEST_KVM=1 BBRAFT_TEST_REQUIRE_ALL=1 \
			BBRAFT_TEST_IMAGE_DIR="$collection" BBRAFT_TEST_OLD_IMAGE_DIR="$old_collection" PATH="$PATH" "${cpu_env[@]}" \
			"$work/bin/node.test" \
			-test.run '^(TestKVMEnvSSH|TestKVMEnvNotOnDisk|TestKVMGitCredential|TestKVMOldGuest|TestKVMEnvFullDisk)$|^TestKVMEnvHold$/^Environment$/^HoldIngress$' \
			-test.v -test.count=1 -test.timeout 53m
	else
		echo "== environment: the older image $root/images/out/$old_name is missing"
		results+=("FAIL environment (no older image $old_name in images/out)")
		failed=1
	fi
fi

if want netns; then
	# The packet tests of internal/node/net read their testdata relative to their
	# directory. test-setup.sh prepares the host; its log belongs to the calling
	# user on purpose (sudo runs the script only).
	# shellcheck disable=SC2024
	sudo env BBRAFT_TEST_VM_SETUP=1 BBRAFT_TEST_USER="$(id -un)" \
		sh internal/node/net/test-setup.sh >"$logs/netns-setup.log" 2>&1 ||
		{ echo "netns setup failed:"; tail -n 30 "$logs/netns-setup.log"; }
	stage netns 10 -- TestNetnsIngressHold TestNetnsRawPorts -- \
		sudo env -C internal/node/net BBRAFT_TEST_NET=1 BBRAFT_TEST_REQUIRE_ALL=1 PATH="$PATH" \
		"$work/bin/net.test" -test.run '^(TestNetnsIngressHold|TestNetnsRawPorts)$' -test.v -test.count=1 -test.timeout 8m
fi

if want erase; then
	stage erase 10 -- TestKVMEraseKeepsCopies -- \
		env "${kvm_env[@]}" \
		"$work/bin/node.test" -test.run '^TestKVMEraseKeepsCopies$' -test.v -test.count=1 -test.timeout 9m
fi

if want units; then
	show_userns "start of units"
	if [ -z "${BBRAFT_TEST_PARKANA:-}" ]; then
		echo "== units: BBRAFT_TEST_PARKANA is not set; TestParkana fails (BBRAFT_TEST_REQUIRE_ALL=1)"
	fi
	stage units 10 -- TestRecoverEveryCut FuzzRecover TestDropDuringFetch TestCaptureLogChanged \
		TestCaptureLogChanged/Shortened TestCaptureLogChanged/Emptied TestCaptureLogChanged/Removed \
		TestCaptureLogChanged/Refilled TestCaptureLogChanged/Fifo TestCaptureLogChanged/Directory \
		TestCaptureLogChanged/Symlink TestParkana TestSinkDown -- \
		env BBRAFT_TEST_REQUIRE_ALL=1 go test -count=1 -v -timeout 8m \
		-run '^(TestRecoverEveryCut|FuzzRecover|TestDropDuringFetch|TestCaptureLogChanged|TestParkana|TestSinkDown)$' \
		./internal/node/outjournal ./internal/node/chunkcache ./internal/node ./internal/logsink
fi

if want check; then
	show_userns "start of check"
	stage check 25 env BBRAFT_TEST_REQUIRE_ALL=1 make check
fi

echo "== summary ($(( ($(date +%s) - start) / 60 ))m; full logs in $logs)"
printf '%s\n' "${results[@]}"
exit "$failed"
