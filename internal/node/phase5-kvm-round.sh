#!/usr/bin/env bash
# Phase 5 node KVM round: builds the image from this tree, then runs every
# Phase 5 KVM test of the node (memory snapshots, warm pool, machine id,
# any-CID agent, crash sweep, scans, measurements) in bounded stages.
#
# Throwaway test VM only, never a workstation or a node. Run it from the
# repository root as the normal VM user with passwordless sudo; only the setup
# scripts and the already-built test binaries run as root:
#
#   bash internal/node/phase5-kvm-round.sh
#
# Needs what phase4-kvm-round.sh and jail-acceptance.sh need: /dev/kvm,
# /dev/vhost-vsock, /dev/vhost-net, /dev/net/tun, QEMU (qemu-img, e2fsck and
# debugfs on PATH too), systemd >= 254 on cgroup v2, mise with ansible, the
# image build's tools, and a built or buildable image whose guest agent has the
# Phase 5 calls (PrepareSuspend, Resumed, SetHostname, the commands cgroup).
# Nested KVM test machines set BBRAFT_TEST_CPU_MODEL=host, which every stage
# passes on. TestKVMMemoryNestedKVM needs /dev/kvm inside the guest. The scan
# stages need no other active swap and root through sudo.
#
# Stages, each with its own time bound; a failed stage does not stop the
# later ones, and the script exits non-zero when any stage failed. The stage
# of the one-off runner scripts (~/.cache/bamboo-raft/p5-a/m2-kvm-run.sh and
# m4-kvm-run.sh) that each one replaces is named in brackets:
#
#   image      make -C images image (skipped when images/out/<version> exists)
#   conform    TestKVMConformanceDirect and TestKVMConformanceLink: the whole
#              suite with the Phase 1-4 groups and the Assign group (the
#              Memory group runs in the resume stage, the node there has a
#              helper). nodetest has no "Phase5" level in test names: the
#              groups are <test>/Assign and <test>/Memory/<case>
#   jail       jail-acceptance.sh, TestKVMJailAcceptance/{Link,Direct}: the
#              jailed production unit, rendered with a memory snapshot budget
#              (kt_memory_attempts): its suite run (AllPhase1) holds Assign
#              and Memory; Direct also KeyReplaced (a Link client does not
#              survive the restart of the unit); BreakMemory has no jailed
#              form, so the Broken_* cases run unjailed only (resume, tap)
#   tap        on a real tap network, as root: TestKVMMemoryTap (network
#              identity and the Memory group) and TestKVMPoolAssignLatency [m2 tap]
#   tapmove    not in the default list: TestKVMMemoryTap's Identity and its
#              Conformance/Memory/{Resume,Errors} only, P5_TAPMOVE_COUNT
#              times (default 5): the guest's address move on a resume
#              against systemd-networkd's own reaction, on real TAP
#   machine    TestKVMAgentAnyCID, TestKVMMachineVersioned, TestKVMForkMachineID
#              and TestKVMAllocatedCIDExcludesLocalCID
#   fprdiag    TestKVMFreePageDiag: a diagnostic of free page reporting (the
#              balloon device, the guest's driver and features, free -m and
#              QEMU's RSS around a 2 GiB tmpfs write). Never fails the round
#              by itself; its whole log is printed
#   b4a        TestKVMMemoryFileSize, TestKVMFreePageReporting                [m2 b4a]
#   resume     TestKVMMemory{Identity,Bitmap,NestedKVM,Conformance,KeyReplaced}
#              (identity includes the timer, Conformance is the Memory group) [m2 resume]
#   kill       TestKVMMemoryUnlinkBeforeLoad, TestKVMMemoryRestartRule
#              (Loaded and PreparedBeforeSave), TestKVMMemoryRestart          [m2 kill]
#   restart    TestKVMMemoryVersionChange (a node restarted with another QEMU
#              version erases the snapshot: "version") and
#              TestKVMMemoryBudgetRefused (a budget below the VM's RAM:
#              no_space, the guest never frozen)                       [new in M4]
#   mutation   unlink-before-load and restart-rule removed: the matching test
#              MUST FAIL with its own assertion (named per mutation below)
#              and nothing else may fail in that run                          [m2 mutation]
#   crash      TestKVMMemoryCrashSweep (P5_CRASH_POINTS: empty = the default
#              set, "all", or a comma list; passed as BBRAFT_TEST_CRASH_POINTS)
#                                                                             [m4 crash]
#   scan       TestKVMMemoryScan as root: 0 key copies and 0 markers; a run that
#              could not search (SCAN-VOID: a precondition missing, nothing
#              saved or loaded) is reported VOID, not PASS or FAIL       [m4 scan]
#   scanmut    TestKVMMemoryScan with its three mutations (in-process,
#              no-mlock from a binary built with -tags bbraft_mutation_nomlock,
#              plain-file), each of which must FIND copies, so each passes
#              (P5_SCAN_MUTATIONS picks them)                                 [m4 scan-*]
#   hardened   TestMemHelperHardened of internal/node/memhelper as root
#              (BBRAFT_TEST_KVM=1)
#   measure    TestKVMMemoryTimes: suspend, file size, resume, stop and disk
#              boot at 0.5, 2 and 4 GiB in use, 5 runs each; one KVM-MEMORY-TIMES
#              line per size (see docs/node.md, "Memory snapshot times")
#   poolidle   TestKVMPoolIdleRAM: the QEMU RSS of an idle pool VM after
#              P5_POOL_IDLE (default 20m; 1h is the design's number)
#   check      make check
#
# A SKIP is a failure, in every stage, except the anchored full test names of
# allowed_skips below, each with the reason it is by design. A -run pattern
# that matches nothing fails, because every stage names the tests that must
# have passed (or, in mutation stages, must have failed); a name ending in /*
# needs at least one passed subtest, so a renamed group cannot make the
# expectations vacuous. BBRAFT_TEST_REQUIRE_ALL=1 is set in every stage.
# After each stage the leftover check looks for QEMU processes, memory
# helpers, processes of the jail uids, new loop devices, and what the scan
# makes (swap, mounts, cgroups, work directories); it kills or detaches what
# it finds, waits until the QEMUs are really gone (their vsock CIDs free),
# fails the round, and aborts the round if something survives the kill.
#
# Logs: every failing stage's whole log is printed between
# "==== BEGIN LOG <stage> ====" and "==== END LOG <stage> ====" lines (a log
# over 20 MB: its first and last 5 MB and its ERROR/WARN lines), and at the end
# every node level=ERROR and level=WARN line of every stage with the stage
# name, because tm-aws keeps only what is streamed.
#
# The node test binaries run as the normal user with what the role's unit
# gives the node: CAP_IPC_LOCK (inheritable and ambient, through setpriv) and
# RLIMIT_MEMLOCK 167772160 (prlimit), nothing looser. Each such stage prints
# the CapInh/CapAmb and the memlock limit as seen from inside. P5_KVM_LOCK=0
# turns the wrapper off.
#
# Environment overrides:
#   P5_KVM_BUDGET_MINUTES  whole-run budget (default 110); a stage that needs
#                          more than what is left is refused, and reported as
#                          a failure
#   P5_KVM_STAGES          space-separated subset of the stages above
#   P5_CRASH_POINTS        see crash; P5_SCAN_MUTATIONS see scanmut ("" = none)
#   P5_POOL_IDLE           idle time of poolidle (a Go duration, default 20m)
#   P5_TAPMOVE_COUNT       passes of the tapmove stage (default 5)
#   P5_KVM_PREBUILT       a directory holding node.test, memhelper.test and
#                          node-nomlock.test: nothing is built and no image is
#                          needed (the frame's own test uses it with fakes)
#   P5_KVM_KILL_LEFTOVERS  0: the leftover check only reports (frame test)
#   P5_KVM_SUDO            the command that gets root (default sudo; the frame
#                          test sets "env", which also turns the lock off)
#   P5_KVM_LOCK            0: no CAP_IPC_LOCK/memlock wrapper (default 1)
#   P5_KVM_MACHINE_END     Unix time the machine ends (boot + its --max); a
#                          budget past it, or past a scheduled power-off, is
#                          refused before anything runs
#
# A test machine powers itself off at its --max (120 minutes by default), so
# the round is run in parts on separate machines, each with a budget below
# that; the round refuses to start with a budget that outlives the machine.
# The stage bounds of the parts below add up to 110 or less; a stage whose
# bound no longer fits in what is left is refused, so a part that runs long
# fails loudly instead of overrunning the machine:
#
#   P5_KVM_STAGES='image fprdiag machine conform'              (10+30+50 = 90 with the image skipped; +35 for the image = 125)
#   P5_KVM_STAGES='image jail restart'                         (85+20 = 105 with the image skipped)  jail memory, restart: new in M4
#   P5_KVM_STAGES='image b4a resume kill'                      (45+60+25 = 130: b4a ~20 and resume ~30 in practice; split it if it runs long)
#   P5_KVM_STAGES='image tap mutation hardened'                (60+30+5 = 95)
#   P5_KVM_STAGES='image crash scan scanmut'                   (50+25+60 = 135: crash ~25 and scan ~10 in practice)   new in M4
#   P5_KVM_STAGES='image measure poolidle check'               (45+30+25 = 100)                                      measure, poolidle: new in M4
#
# What M1-M3 already proved on the same commit (conform, machine, b4a, resume,
# kill, tap, mutation, hardened) can be left out of a later round; the parts
# that are new in M4 and always run are: crash, scan, scanmut, measure,
# poolidle, the jailed Phase5/Memory of the jail stage, and the restart stage.
#
# The bounds of a part may add up to more than its budget when the stages end
# well inside them; the budget check then refuses a late stage rather than
# letting the machine expire. Split a part that does so.
set -uo pipefail

budget=${P5_KVM_BUDGET_MINUTES:-110}
stages=${P5_KVM_STAGES:-image conform jail tap machine fprdiag b4a resume kill restart mutation crash scan scanmut hardened measure poolidle check}
idle=${P5_POOL_IDLE:-20m}
start=$(date +%s)
read -ra sudo <<<"${P5_KVM_SUDO:-sudo}"

if [ "$(id -u)" = 0 ]; then
	echo "phase5-kvm-round: run as the normal user; only test binaries run under sudo" >&2
	exit 2
fi
root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
cd "$root" || exit 1
[ -f go.mod ] && [ -d images ] || {
	echo "phase5-kvm-round: $root is not the repository root" >&2
	exit 1
}

# The machine's own end. A test machine powers itself off at its --max
# (shutdown -h +MAX at boot); systemd keeps that time in the file below when
# the power-off is scheduled. The caller may state the end instead, as a Unix
# time in P5_KVM_MACHINE_END (the machine's boot plus its --max). The budget
# check refuses a stage whose bound does not fit in the budget, so a budget
# that ends before the machine does keeps every stage, and its logs, inside
# the machine's life; a longer one would let the machine die mid-stage. The
# round refuses to start then. Knowing no end (a machine of your own), there
# is nothing to check.
shutdown_file=${P5_KVM_SHUTDOWN_FILE:-/run/systemd/shutdown/scheduled}
off_usec=$("${sudo[@]}" cat "$shutdown_file" 2>/dev/null | sed -n 's/^USEC=//p')
machine_end=
end_from=
if [ -n "$off_usec" ]; then
	machine_end=$((off_usec / 1000000)) end_from="the scheduled power-off"
fi
if [ -n "${P5_KVM_MACHINE_END:-}" ] && { [ -z "$machine_end" ] || [ "$P5_KVM_MACHINE_END" -lt "$machine_end" ]; }; then
	machine_end=$P5_KVM_MACHINE_END end_from=P5_KVM_MACHINE_END
fi
if [ -n "$machine_end" ]; then
	life=$(((machine_end - start) / 60))
	if [ "$budget" -gt "$life" ]; then
		echo "phase5-kvm-round: a budget of ${budget}m, but this machine ends in ${life}m ($end_from): lower P5_KVM_BUDGET_MINUTES or start the machine with a longer --max" >&2
		exit 2
	fi
	echo "== the machine ends in ${life}m ($end_from); the round's budget is ${budget}m"
else
	echo "== no scheduled power-off ($shutdown_file) and no P5_KVM_MACHINE_END: the budget is not checked against the machine's life"
fi

version=$(tr -d '[:space:]' <images/version)
image=$root/images/out/$version
# The tests pick the lowest image id of a collection: this tree's image only.
collection=$root/images/out-round
work=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-p5-kvm.XXXXXX")
logs=$work/logs
bin=$work/bin
mkdir -p "$logs" "$bin"
trap 'rm -rf "$work/bin"' EXIT

declare -a results=()
declare -a stage_logs=()
declare -a probe=()
failed=0

# Skips that are allowed, each with the reason: "regexp of the test name :: why".
# Every regexp is the anchored full name (^...$): a new skip under a broader
# prefix is unexpected. Nothing of the Memory and Assign groups skips here.
# nodetest skips a Phase 3/4 group when the harness sets no hook for it
# (StartListener, GuestCall, RestartNode, CrashHost, ReadOnlyDir); the
# conform stage covers those groups with harnesses that do.
memory_hookless='(Ports|Relay|GuestCalls|Output/NodeRestart|Output/HostCrash|Environment/NotWritable)'
allowed_skips=(
	'^TestKVMConformanceDirect/Output/(NodeRestart|HostCrash)$ :: the Direct harness has no RestartNode and no CrashHost; the Link run and phase4-kvm-round.sh cover them'
	'^TestKVMConformanceLink/Output/HostCrash$ :: CrashHost needs a node of its own; phase4-kvm-round.sh covers it (TestKVMOutputNodeProcess)'
	"^TestKVMMemory(Conformance|KeyReplaced)/${memory_hookless}\$ :: the memory harness sets no StartListener, GuestCall, RestartNode, CrashHost or ReadOnlyDir; the conform stage covers these groups"
	"^TestKVMMemoryTap/Conformance/${memory_hookless}\$ :: the tap harness sets no StartListener, GuestCall, RestartNode, CrashHost or ReadOnlyDir; the conform stage covers these groups"
	'^TestKVM(ConformanceDirect|ConformanceLink|MemoryConformance|MemoryKeyReplaced|MemoryTap/Conformance)/Phase6/DesktopView/OldNode$ :: the real node honours desktop_views; OldNode is for a node that does not (nodefake with OldDesktopViews, internal/nodefake tests)'
)

# Messages of the assertions that must fail in a mutation run (grep -E), by
# mutation; each is the test's own t.Fatalf text in phase5_memory_kvm_test.go.
mutation_unlink_assert='the snapshot file is still there after its first byte was loaded'
mutation_restart_assert='the restarted node left the loading QEMU|after the restart: .*want STOPPED, no memory, interrupted|a second resume of the snapshot refused'

want() { case " $stages " in *" $1 "*) return 0 ;; esac; return 1; }
left() { echo $((budget - ($(date +%s) - start) / 60)); }

# check_log MODE LOG TEST...: prints a line for each problem found in a go
# test -v log and returns non-zero if there is one: a SKIP that is not
# allowed, a test that did not pass (MODE pass) or did not fail (MODE fail),
# and go test's own warning that nothing ran.
check_log() {
	local mode=$1 log=$2 bad=0 name quoted entry want_re why allowed verdict=PASS
	shift 2
	[ "$mode" = fail ] && verdict=FAIL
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
		if [ "${name%/\*}" != "$name" ]; then
			# NAME/*: at least one subtest of NAME ran and passed.
			quoted=$(printf '%s' "${name%/\*}" | sed 's/[][\\.*^$+?(){}|]/\\&/g')
			if ! grep -Eq "^ *--- PASS: ${quoted}/" "$log"; then
				echo "-- NO SUBTEST PASSED under ${name%/\*}: the group ran zero subtests"
				bad=1
			fi
			continue
		fi
		quoted=$(printf '%s' "$name" | sed 's/[][\\.*^$+?(){}|]/\\&/g')
		if ! grep -Eq "^ *--- ${verdict}: ${quoted}( |$)" "$log"; then
			echo "-- DID NOT $([ "$mode" = fail ] && echo FAIL || echo PASS): $name"
			bad=1
		fi
	done
	return "$bad"
}

# check_mutation LOG ASSERT_RE TEST...: the mutation was applied (the test
# logged MUTATION:), the TESTs failed with their own assertion (ASSERT_RE, a
# grep -E pattern of the test's message), and nothing else failed: every
# --- FAIL line is a TEST or a subtest of one, and nothing panicked or
# failed to build. Returns non-zero with a line for each problem.
check_mutation() {
	local log=$1 assert=$2 bad=0 name t ok
	shift 2
	if ! grep -q 'MUTATION: ' "$log"; then
		echo "-- the mutation was not applied: no MUTATION: line in the log"
		bad=1
	fi
	if ! grep -Eq "$assert" "$log"; then
		echo "-- the test did not fail with its own assertion (/$assert/)"
		bad=1
	fi
	while IFS= read -r name; do
		ok=0
		for t in "$@"; do
			if [ "$name" = "$t" ] || [ "${name#"$t"/}" != "$name" ]; then
				ok=1
				break
			fi
		done
		if [ "$ok" -eq 0 ]; then
			echo "-- OTHER FAILURE in a mutation run: $name"
			bad=1
		fi
	done < <(sed -n -E 's/^ *--- FAIL: ([^ ]+).*/\1/p' "$log")
	if grep -q -E '^panic:|\[build failed\]|\[setup failed\]' "$log"; then
		echo "-- the mutation run panicked or did not build"
		bad=1
	fi
	return "$bad"
}

# print_log NAME: the whole log of a stage between markers. A log over 20 MB
# gives its first and last 5 MB and, after them, its ERROR and WARN lines.
print_log() {
	local name=$1 log=$logs/$1.log size
	[ -f "$log" ] || return 0
	size=$(stat -c %s "$log")
	echo "==== BEGIN LOG $name ===="
	if [ "$size" -gt $((20 * 1024 * 1024)) ]; then
		echo "== $name: $size bytes: the first and last 5 MB, then every ERROR and WARN line"
		head -c $((5 * 1024 * 1024)) "$log"
		echo
		echo "== $name: ... elided ..."
		tail -c $((5 * 1024 * 1024)) "$log"
		echo
		echo "== $name: ERROR and WARN lines of the whole log"
		grep -E 'level=(ERROR|WARN)' "$log" | head -n 2000
	else
		cat "$log"
	fi
	echo "==== END LOG $name ===="
}

# loops: the loop devices of the machine, sorted.
loops() { losetup -nl -O NAME 2>/dev/null | sort; }
base_loops=$(loops)

# reap PID...: kills what a stage left (a round runs on a throwaway VM).
# P5_KVM_KILL_LEFTOVERS=0 only reports: the frame's own test runs on a
# machine whose processes are not the round's.
reap() {
	[ "${P5_KVM_KILL_LEFTOVERS:-1}" = 0 ] && return 0
	"${sudo[@]}" kill -KILL "$@" 2>/dev/null
}

# finish CODE: the end of the round: every node ERROR and WARN line of every
# stage with the stage name (a cause must outlive the machine), then the
# summary, then exit.
finish() {
	local n
	echo "== node level=ERROR and level=WARN lines of every stage"
	for n in "${stage_logs[@]}"; do
		grep -E 'level=(ERROR|WARN)' "$logs/$n.log" 2>/dev/null | head -n 500 | sed "s|^|[$n] |"
	done
	echo "== summary ($(( ($(date +%s) - start) / 60 ))m; full logs in $logs)"
	printf '%s\n' "${results[@]}"
	exit "$1"
}

# leftovers NAME: nothing a stage started may outlive it. What it finds it
# kills or detaches, so the next stage starts clean, and the round fails.
leftovers() {
	local name=$1 left=0 pids new l
	# pgrep -x cannot match this name (a process name is 15 characters at
	# most): match the command line.
	if pids=$(pgrep -f -- '^(/[^ ]*/)?qemu-system-x86_64( |$)' | tr '\n' ' ') && [ -n "$pids" ]; then
		echo "== QEMU left over after $name: $pids"
		reap $pids
		left=1
	fi
	# The test binaries and their sudo, and the jail run's staged binaries:
	# sudo sits between timeout and the binary and cannot forward the KILL of
	# timeout --kill-after, so a stage that ended by its bound (exit 124 or
	# 137) leaves them, and their QEMUs, running.
	if pids=$(pgrep -f -- "$bin/|/var/lib/bbraft-kt-stage-" | tr '\n' ' ') && [ -n "$pids" ]; then
		echo "== test binaries left over after $name: $pids"
		reap $pids
		left=1
	fi
	if pids=$(pgrep -f -- '__bbraft_memhelper_v1' | tr '\n' ' ') && [ -n "$pids" ]; then
		echo "== memory helpers left over after $name: $pids"
		reap $pids
		left=1
	fi
	# The jail's uids (jail-acceptance.sh renders 900000-900999).
	pids=$(ps -eo uid=,pid= | awk '$1 >= 900000 && $1 <= 900999 {printf "%s ", $2}')
	if [ -n "$pids" ]; then
		echo "== processes of jail uids left over after $name: $pids"
		reap $pids
		left=1
	fi
	new=$(comm -13 <(printf '%s\n' "$base_loops") <(loops))
	if [ -n "$new" ]; then
		echo "== loop devices left over after $name: $new"
		for l in $new; do "${sudo[@]}" losetup -d "$l" 2>/dev/null; done
		left=1
	fi
	if grep -q bbscan- /proc/swaps 2>/dev/null; then
		echo "== swap of the scan left on after $name:"
		cat /proc/swaps
		for l in $(awk '/bbscan-/ {print $1}' /proc/swaps); do "${sudo[@]}" swapoff "$l" 2>/dev/null; done
		left=1
	fi
	if grep -q bbscan- /proc/self/mounts 2>/dev/null; then
		echo "== mount of the scan left after $name:"
		grep bbscan- /proc/self/mounts
		left=1
	fi
	if compgen -G '/sys/fs/cgroup/bbscan-*' >/dev/null; then
		echo "== cgroup of the scan left after $name:"
		ls -d /sys/fs/cgroup/bbscan-*
		left=1
	fi
	if compgen -G '/var/tmp/bbscan-*' >/dev/null; then
		echo "== work directory of the scan left after $name:"
		ls -d /var/tmp/bbscan-*
		left=1
	fi
	if [ "$left" -ne 0 ]; then
		failed=1
		results+=("FAIL leftovers after $name")
		settle "$name"
	fi
}

# settle NAME: after a kill, the next stage must start clean: a QEMU holds its
# vsock CID until the process is gone (run 1: a left-over QEMU held CID 3 and
# the next stage failed for that reason). Waits up to 60 s for every QEMU and
# memory helper to be gone; if one survives KILL the round stops here, loudly,
# instead of letting the next stage fail for an unrelated reason.
settle() {
	local name=$1 i pids
	[ "${P5_KVM_KILL_LEFTOVERS:-1}" = 0 ] && return 0
	for i in $(seq 1 60); do
		pids=$( (pgrep -f -- '^(/[^ ]*/)?qemu-system-x86_64( |$)'; pgrep -f -- '__bbraft_memhelper_v1'; pgrep -f -- "$bin/|/var/lib/bbraft-kt-stage-") | tr '\n' ' ')
		if [ -z "${pids// /}" ]; then
			echo "== leftovers of $name are gone after ${i}s; the vsock CIDs are free"
			return 0
		fi
		reap $pids
		sleep 1
	done
	echo "== ROUND ABORTED: after $name, processes $pids survive KILL; the next stage would fail on a vsock CID or a port for that reason"
	ps -o pid,stat,wchan:20,cmd -p "$(echo $pids | tr ' ' ,)" 2>&1 | head -n 20
	results+=("FAIL ABORTED: processes survive KILL after $name: $pids")
	finish 1
}

# stage [--fail ASSERT_RE | --diag] NAME MINUTES [-- TEST...] -- CMD...: runs
# CMD bounded to MINUTES, full output in $logs/NAME.log, test verdict lines
# and the tail on stdout; a failing stage prints its whole log. CMD is a
# command and its arguments, never a shell function: timeout cannot run one.
# The TESTs before the second -- are the tests that must show --- PASS in the
# log (see check_log). With --fail they must show --- FAIL with their own
# assertion (ASSERT_RE, see check_mutation), nothing else may fail, and the
# command must exit non-zero (a mutation run), not by the bound. With --diag
# the stage is a diagnostic: its log is always printed and neither its exit
# code nor its checks fail the round (leftovers still do). Without TESTs only
# the exit code (and the absence of a skip) counts. If probe holds a command,
# its output (the lock the node test runs under) is printed first.
stage() {
	local name mutation=0 diag=0 assert='' minutes t0 rc=0 chk=0 mode=pass probe_out
	while :; do
		case "${1:-}" in
		--fail)
			mutation=1
			mode=fail
			assert=$2
			shift 2
			;;
		--diag)
			diag=1
			shift
			;;
		*) break ;;
		esac
	done
	name=$1
	minutes=$2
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
		probe=()
		return
	fi
	stage_logs+=("$name")
	t0=$(date +%s)
	echo "== $name (bound ${minutes}m, $(left)m of the budget left$([ "$mutation" = 1 ] && echo ", must fail with its own assertion")$([ "$diag" = 1 ] && echo ", diagnostic"))"
	if [ "${#probe[@]}" -gt 0 ]; then
		if probe_out=$("${probe[@]}" 2>&1); then
			echo "== $name: node test lock (as seen from inside, $probe_kind): $probe_out"
			check_lock "$probe_kind" "$probe_out" || chk=1
		else
			echo "-- $name: the lock wrapper does not run: $probe_out"
			chk=1
		fi
		probe=()
	fi
	timeout --kill-after=120s "${minutes}m" "$@" >"$logs/$name.log" 2>&1
	rc=$?
	grep -E '^ *(--- (PASS|FAIL|SKIP)|ok |FAIL|panic:)|KVM-[A-Z-]+ |seed|median|MiB/s|selected .*image|_test.go:[0-9]+: .*(MUTATION|read [0-9]+ MiB|pressure |done in |FPR-DIAG|FPR-SETTLE|SCAN-VOID|still uses the test.s data dir)' "$logs/$name.log" | tail -n 200
	if [ "$diag" = 1 ]; then
		print_log "$name"
		echo "== $name: diagnostic, exit $rc; it does not fail the round"
		results+=("DIAG $name (exit $rc, $(( ($(date +%s) - t0) / 60 ))m)")
		leftovers "$name"
		return
	fi
	check_log "$mode" "$logs/$name.log" "${must[@]}" || chk=1
	if [ "$mutation" = 1 ]; then
		# It must fail in a test assertion: not pass, not hit the bound, not
		# die in a build; with its own assertion, and nothing else failing.
		if [ "$rc" -eq 0 ] || [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ] || ! grep -q -- '--- FAIL' "$logs/$name.log"; then
			echo "-- $name: exit $rc; the test did not catch the removed rule"
			chk=1
		fi
		check_mutation "$logs/$name.log" "$assert" "${must[@]}" || chk=1
		rc=0
	elif [ "$rc" -ne 0 ]; then
		# Every assertion message (file.go:line: ...) with its continuation
		# lines, so a failure deep in a long run is not lost to the tail.
		echo "-- $name: assertion lines"
		awk '/^ +[A-Za-z0-9_]+\.go:[0-9]+: /{n=6} n>0{print; n--}' "$logs/$name.log" | head -n 400
		echo "-- $name: last 40 lines"
		tail -n 40 "$logs/$name.log"
	fi
	if [ "$rc" -ne 0 ] && grep -q 'SCAN-VOID: ' "$logs/$name.log"; then
		# The scan could not search (a precondition missing, nothing saved
		# or loaded): neither a pass nor a finding. It still fails the round.
		failed=1
		print_log "$name"
		results+=("VOID $name ($(grep -o -m 1 'SCAN-VOID: .*' "$logs/$name.log" | cut -c 12-130), $(( ($(date +%s) - t0) / 60 ))m)")
	elif [ "$rc" -ne 0 ] || [ "$chk" -ne 0 ]; then
		failed=1
		print_log "$name"
		results+=("FAIL $name (exit $rc, checks $([ "$chk" -eq 0 ] && echo ok || echo failed), $(( ($(date +%s) - t0) / 60 ))m)")
	else
		results+=("PASS $name ($(( ($(date +%s) - t0) / 60 ))m)")
	fi
	leftovers "$name"
}

# Only the functions run when the script is sourced for a test of them.
if [ "${P5_KVM_SOURCE_ONLY:-}" = 1 ]; then
	return 0 2>/dev/null || exit 0
fi

# --- image and binaries ------------------------------------------------------

if [ -z "${P5_KVM_PREBUILT:-}" ]; then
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
	echo "== building test binaries"
	go test -c -o "$bin/node.test" ./internal/node || exit 1
	go test -c -o "$bin/memhelper.test" ./internal/node/memhelper || exit 1
	if want scanmut; then
		go test -c -tags bbraft_mutation_nomlock -o "$bin/node-nomlock.test" ./internal/node || exit 1
	fi
else
	for f in node.test memhelper.test node-nomlock.test; do
		cp "$P5_KVM_PREBUILT/$f" "$bin/$f" || exit 1
	done
	collection=$work/collection
	mkdir -p "$collection"
fi

# The CPU model override (BBRAFT_TEST_CPU_MODEL=host on nested test VMs) must
# survive sudo.
cpu_env=()
if [ -n "${BBRAFT_TEST_CPU_MODEL:-}" ]; then
	cpu_env=(BBRAFT_TEST_CPU_MODEL="$BBRAFT_TEST_CPU_MODEL")
fi
kvm_env=(BBRAFT_TEST_KVM=1 BBRAFT_TEST_REQUIRE_ALL=1 BBRAFT_TEST_IMAGE_DIR="$collection" "${cpu_env[@]}")
node_test=$bin/node.test

# The production lock. The role's unit gives the node CAP_IPC_LOCK (it runs as
# root) and LimitMEMLOCK=167772160; the memory helper the node starts needs
# both to mlockall. The test binaries run as the normal user, so they get the
# same and nothing looser: prlimit sets RLIMIT_MEMLOCK 167772160 (soft and
# hard, not unlimited), then setpriv (util-linux 2.39: --reuid, --regid,
# --init-groups, --inh-caps, --ambient-caps) drops to the user keeping
# CAP_IPC_LOCK inheritable and ambient, so the binary and its children hold it.
memlock=167772160
lock=${P5_KVM_LOCK:-1}
[ "${sudo[0]}" = env ] && lock=0
user_prefix=()
root_prefix=("${sudo[@]}")
if [ "$lock" = 1 ]; then
	user_prefix=("${sudo[@]}" prlimit --memlock="$memlock:$memlock"
		setpriv --reuid "$(id -u)" --regid "$(id -g)" --init-groups
		--inh-caps +ipc_lock --ambient-caps +ipc_lock --)
	# As root the capability is there; only the limit is set.
	root_prefix=("${sudo[@]}" prlimit --memlock="$memlock:$memlock")
fi
# The environment sudo resets: what the test binaries need from the user's.
user_env=(PATH="$PATH" HOME="$HOME")
[ -n "${TMPDIR:-}" ] && user_env+=(TMPDIR="$TMPDIR")
probe_sh='echo "inh=$(awk "/^CapInh/{print \$2}" /proc/self/status) amb=$(awk "/^CapAmb/{print \$2}" /proc/self/status) eff=$(awk "/^CapEff/{print \$2}" /proc/self/status) uid=$(id -u) soft=$(awk "/Max locked memory/{print \$4}" /proc/self/limits) hard=$(awk "/Max locked memory/{print \$5}" /proc/self/limits)"'
probe=()
probe_kind=user

# probe_field LINE KEY: the value of KEY= in the probe's output.
probe_field() {
	local s=$1
	s=${s#*"$2="}
	echo "${s%% *}"
}

# check_lock KIND LINE: the lock seen from inside the test binary's wrapper
# must be the production one, or the stage fails: CAP_IPC_LOCK (bit 14, 0x4000)
# ambient and inheritable and a uid that is not root (KIND user), or effective
# (KIND root); RLIMIT_MEMLOCK 167772160 soft and hard. Prints a line for each
# problem and returns non-zero.
check_lock() {
	local kind=$1 line=$2 bad=0 f v
	for f in inh amb eff; do
		v=$(probe_field "$line" "$f")
		if ! [[ $v =~ ^[0-9a-fA-F]+$ ]]; then
			echo "-- lock probe: no hex value for $f in: $line"
			bad=1
		fi
	done
	[ "$bad" -ne 0 ] && return 1
	if [ "$kind" = user ]; then
		(( (16#$(probe_field "$line" amb) & 0x4000) != 0 )) || { echo "-- lock probe: CapAmb lacks CAP_IPC_LOCK"; bad=1; }
		(( (16#$(probe_field "$line" inh) & 0x4000) != 0 )) || { echo "-- lock probe: CapInh lacks CAP_IPC_LOCK"; bad=1; }
		[ "$(probe_field "$line" uid)" = "$(id -u)" ] && [ "$(id -u)" != 0 ] || { echo "-- lock probe: uid is not the normal user's"; bad=1; }
	else
		(( (16#$(probe_field "$line" eff) & 0x4000) != 0 )) || { echo "-- lock probe: CapEff lacks CAP_IPC_LOCK"; bad=1; }
	fi
	for f in soft hard; do
		[ "$(probe_field "$line" "$f")" = "$memlock" ] || { echo "-- lock probe: $f memlock is not $memlock"; bad=1; }
	done
	return "$bad"
}

# nodecmd PATTERN TIMEOUT [VAR=value...]: sets cmd to the command that runs
# the node test binary on PATTERN as the normal user with the production lock,
# and probe to the command that shows that lock from inside.
nodecmd() {
	local pattern=$1 timeout=$2
	shift 2
	if [ "$lock" = 1 ]; then
		cmd=("${user_prefix[@]}" env "${user_env[@]}" "${kvm_env[@]}" "$@" "$node_test" -test.run "$pattern" -test.v -test.count=1 -test.timeout "$timeout")
		probe=("${user_prefix[@]}" sh -c "$probe_sh")
		probe_kind=user
	else
		cmd=(env "${kvm_env[@]}" "$@" "$node_test" -test.run "$pattern" -test.v -test.count=1 -test.timeout "$timeout")
		probe=()
	fi
}

# rootcmd BINARY PATTERN TIMEOUT [VAR=value...]: the same as root.
rootcmd() {
	local binary=$1 pattern=$2 timeout=$3
	shift 3
	cmd=("${root_prefix[@]}" env "${kvm_env[@]}" PATH="$PATH" "$@" "$binary" -test.run "$pattern" -test.v -test.count=1 -test.timeout "$timeout")
	probe=()
	probe_kind=root
	[ "$lock" = 1 ] && probe=("${root_prefix[@]}" sh -c "$probe_sh")
}

# names PREFIX CASE...: PREFIX/CASE for every CASE, and PREFIX itself first.
names() {
	local prefix=$1 c
	shift
	echo "$prefix"
	for c in "$@"; do
		echo "$prefix/$c"
	done
}

memory_cases=(Resume ResumeRefused SuspendRefused Errors Drop Erase)

# --- stages --------------------------------------------------------------------

if want conform; then
	mapfile -t must < <(names TestKVMConformanceDirect Assign Output Environment
		names TestKVMConformanceLink Assign Output Environment)
	nodecmd '^TestKVMConformance(Direct|Link)$' 48m
	stage conform 50 -- "${must[@]}" -- "${cmd[@]}"
fi

if want jail; then
	# The jailed production unit, both transports. jail-acceptance.sh builds
	# its own binaries; it is bounded by JAIL_ACCEPT_MINUTES (its outer
	# kill is 5 minutes later, inside the stage's bound).
	mapfile -t must < <(names TestKVMJailAcceptance
		names TestKVMJailAcceptance/Link AllPhase1 AllPhase1/Assign AllPhase1/Memory 'AllPhase1/Memory/*'
		names TestKVMJailAcceptance/Direct AllPhase1 AllPhase1/Assign AllPhase1/Memory 'AllPhase1/Memory/*' AllPhase1/Memory/KeyReplaced
		for t in Link Direct; do
			for c in "${memory_cases[@]}"; do echo "TestKVMJailAcceptance/$t/AllPhase1/Memory/$c"; done
		done)
	stage jail 85 -- "${must[@]}" -- \
		env JAIL_ACCEPT_IMAGE="$image" JAIL_ACCEPT_MINUTES=78 \
		bash internal/node/jail-acceptance.sh -run '^TestKVMJailAcceptance$'
fi

if want tap; then
	# shellcheck disable=SC2024 # the log belongs to the calling user
	"${sudo[@]}" env BBRAFT_TEST_VM_SETUP=1 BBRAFT_TEST_KVM_NET_SETUP=1 \
		sh internal/node/network-test-setup.sh >"$logs/tap-setup.log" 2>&1 ||
		{ echo "network setup failed:"; tail -n 30 "$logs/tap-setup.log"; }
	mapfile -t must < <(names TestKVMMemoryTap Identity Conformance Conformance/Assign Conformance/Memory 'Conformance/Memory/*'
		for c in "${memory_cases[@]}"; do echo "TestKVMMemoryTap/Conformance/Memory/$c"; done
		echo TestKVMPoolAssignLatency)
	rootcmd "$node_test" '^TestKVM(MemoryTap|PoolAssignLatency)$' 56m BBRAFT_TEST_KVM_NET=1
	stage tap 60 -- "${must[@]}" -- "${cmd[@]}"
fi

if want tapmove; then
	# The guest's address move on a memory resume against systemd-networkd,
	# the other actor on the addresses: TestKVMMemoryTap's Identity and
	# nodetest's Memory/Resume and Memory/Errors on real TAP, the whole test
	# P5_TAPMOVE_COUNT times (default 5), so a race shows. Any failure in any
	# pass fails the stage.
	# shellcheck disable=SC2024 # the log belongs to the calling user
	"${sudo[@]}" env BBRAFT_TEST_VM_SETUP=1 BBRAFT_TEST_KVM_NET_SETUP=1 \
		sh internal/node/network-test-setup.sh >"$logs/tapmove-setup.log" 2>&1 ||
		{ echo "network setup failed:"; tail -n 30 "$logs/tapmove-setup.log"; }
	mapfile -t must < <(names TestKVMMemoryTap Identity Conformance Conformance/Memory \
		Conformance/Memory/Resume Conformance/Memory/Errors)
	rootcmd "$node_test" '^TestKVMMemoryTap$/^(Identity|Conformance)$/^Memory$/^(Resume|Errors)$' 25m BBRAFT_TEST_KVM_NET=1
	cmd=("${cmd[@]/#-test.count=1/-test.count=${P5_TAPMOVE_COUNT:-5}}")
	stage tapmove 30 -- "${must[@]}" -- "${cmd[@]}"
fi

if want machine; then
	nodecmd '^TestKVM(AgentAnyCID|MachineVersioned|ForkMachineID|AllocatedCIDExcludesLocalCID)$' 28m
	stage machine 30 -- TestKVMAgentAnyCID TestKVMMachineVersioned TestKVMForkMachineID TestKVMAllocatedCIDExcludesLocalCID -- "${cmd[@]}"
fi

if want fprdiag; then
	# A diagnostic: it prints what decides free page reporting and never fails
	# the round by itself. Boot, a 2 GiB write, the run-1 workload with 90 s of
	# RSS samples and the settle verdicts: about six minutes.
	nodecmd '^TestKVMFreePageDiag$' 13m
	stage --diag fprdiag 15 -- -- "${cmd[@]}"
fi

if want b4a; then
	# TestKVMMemorySettleWindow: the old and the new RSS settle window on one
	# guest (FPR-SETTLE lines: snapshot size, settle wait, SuspendVM time).
	nodecmd '^TestKVM(MemoryFileSize|FreePageReporting|MemorySettleWindow)$' 53m
	stage b4a 55 -- TestKVMMemoryFileSize TestKVMMemoryFileSize/ReportingOn TestKVMMemoryFileSize/RedControlReportingOff \
		TestKVMFreePageReporting TestKVMFreePageReporting/ReportingOn TestKVMFreePageReporting/RedControlReportingOff \
		TestKVMMemorySettleWindow -- "${cmd[@]}"
fi

if want resume; then
	mapfile -t must < <(echo TestKVMMemoryIdentity TestKVMMemoryBitmap TestKVMMemoryNestedKVM | tr ' ' '\n'
		names TestKVMMemoryConformance Memory 'Memory/*'
		for c in "${memory_cases[@]}"; do echo "TestKVMMemoryConformance/Memory/$c"; done
		names TestKVMMemoryKeyReplaced Memory 'Memory/*' Memory/KeyReplaced
		for c in "${memory_cases[@]}"; do echo "TestKVMMemoryKeyReplaced/Memory/$c"; done)
	nodecmd '^TestKVMMemory(Identity|Bitmap|NestedKVM|Conformance|KeyReplaced)$' 58m
	stage resume 60 -- "${must[@]}" -- "${cmd[@]}"
fi

if want kill; then
	nodecmd '^TestKVMMemory(UnlinkBeforeLoad|RestartRule|Restart)$' 23m
	stage kill 25 -- TestKVMMemoryUnlinkBeforeLoad TestKVMMemoryRestartRule TestKVMMemoryRestartRule/Loaded \
		TestKVMMemoryRestartRule/PreparedBeforeSave TestKVMMemoryRestart -- "${cmd[@]}"
fi

if want restart; then
	nodecmd '^TestKVMMemory(VersionChange|BudgetRefused)$' 18m
	stage restart 20 -- TestKVMMemoryVersionChange TestKVMMemoryBudgetRefused -- "${cmd[@]}"
fi

if want mutation; then
	# BBRAFT_TEST_MEMORY_MUTATION is read by the test binary only (it sets
	# Config.memoryMutations, which production cannot set).
	nodecmd '^TestKVMMemoryUnlinkBeforeLoad$' 12m BBRAFT_TEST_MEMORY_MUTATION=unlink-before-load
	stage --fail "$mutation_unlink_assert" mutation-unlink 15 -- TestKVMMemoryUnlinkBeforeLoad -- "${cmd[@]}"
	nodecmd '^TestKVMMemoryRestartRule$/^Loaded$' 12m BBRAFT_TEST_MEMORY_MUTATION=restart-rule
	stage --fail "$mutation_restart_assert" mutation-restart 15 -- TestKVMMemoryRestartRule TestKVMMemoryRestartRule/Loaded -- "${cmd[@]}"
fi

if want crash; then
	minutes=50
	[ "${P5_CRASH_POINTS:-}" = all ] && minutes=80
	nodecmd '^TestKVMMemoryCrashSweep$' "$((minutes - 2))m" BBRAFT_TEST_CRASH_POINTS="${P5_CRASH_POINTS:-}"
	stage crash "$minutes" -- TestKVMMemoryCrashSweep -- "${cmd[@]}"
fi

# scan_stage NAME BINARY MUTATION: TestKVMMemoryScan as root; sudo sets
# SUDO_UID and SUDO_GID, the node's user.
scan_stage() {
	local name=$1 binary=$2 mutation=$3
	rootcmd "$binary" '^TestKVMMemoryScan$' 18m BBRAFT_TEST_MEMORY_SCAN_MUTATION="$mutation"
	stage "$name" "${4:-20}" -- TestKVMMemoryScan -- "${cmd[@]}"
}

if want scan; then
	scan_stage scan "$node_test" "" 25
fi

if want scanmut; then
	for mutation in ${P5_SCAN_MUTATIONS-in-process no-mlock plain-file}; do
		binary=$node_test
		[ "$mutation" = no-mlock ] && binary=$bin/node-nomlock.test
		scan_stage "scan-$mutation" "$binary" "$mutation"
	done
fi

if want hardened; then
	# As the user with the role's lock, like the node: the helper's mlockall
	# needs CAP_IPC_LOCK and the memlock limit, and the dumpable check reads
	# the owner of /proc/<pid>, which only a normal user can tell (the test
	# refuses root). The lock probe fails the stage if the wrapper is off.
	node_test=$bin/memhelper.test nodecmd '^TestMemHelperHardened$' 4m
	# The test needs a hard core limit above 0, so that the 0/0 it reads in the
	# helper is the helper's own doing and not inherited; sudo leaves 0/0. The
	# unit's LimitCORE=0 gives the node 0/0 in production, which is why the
	# helper's own setting cannot be seen there.
	[ "$lock" = 1 ] && cmd=("${sudo[@]}" prlimit --core=0:unlimited "${cmd[@]:${#sudo[@]}}")
	stage hardened 5 -- TestMemHelperHardened -- "${cmd[@]}"
fi

if want measure; then
	nodecmd '^TestKVMMemoryTimes$' 43m
	stage measure 45 -- TestKVMMemoryTimes TestKVMMemoryTimes/512MiB TestKVMMemoryTimes/2048MiB TestKVMMemoryTimes/4096MiB -- "${cmd[@]}"
fi

if want poolidle; then
	# The test sleeps for the idle time: its bound is that and 10 minutes.
	case $idle in
	*h) idle_minutes=$((${idle%h} * 60)) ;;
	*m) idle_minutes=${idle%m} ;;
	*) echo "phase5-kvm-round: P5_POOL_IDLE=$idle: want whole hours or minutes (1h, 20m)" >&2; exit 2 ;;
	esac
	nodecmd '^TestKVMPoolIdleRAM$' "$((idle_minutes + 8))m" BBRAFT_TEST_POOL_IDLE="$idle"
	stage poolidle "$((idle_minutes + 10))" -- TestKVMPoolIdleRAM -- "${cmd[@]}"
fi

if want check; then
	stage check 25 env BBRAFT_TEST_REQUIRE_ALL=1 make check
fi

finish "$failed"
