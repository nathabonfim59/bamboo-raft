#!/usr/bin/env bash
# Phase 3 node KVM round: builds the image from this tree, then runs the
# Phase 3 parts of the node's KVM and privileged tests in one bounded pass.
#
# Throwaway test VM only, never a workstation or a node. Run it from the
# repository root as the normal VM user with passwordless sudo; only the setup
# scripts and the already-built test binaries run as root:
#
#   bash internal/node/phase3-kvm-round.sh
#
# Needs what internal/node/jail-acceptance.sh and network_kvm_test.go need:
# /dev/kvm, /dev/vhost-vsock, /dev/vhost-net, /dev/net/tun, QEMU, systemd >= 254
# on cgroup v2, mise with ansible, and the image build's tools.
#
# Stages, each with its own time bound; a failed stage does not stop the
# later ones, and the script exits non-zero when any stage failed:
#
#   image     make -C images image (skipped when images/out/<version> exists);
#             prints the size of every image in images/out
#   boot      one images/smoke.sh --single-boot per image in images/out, timed
#             (QEMU start to a clean poweroff after the guest smoke client), so
#             an older published image on the VM gives the before/after
#   netns     internal/node/net privileged namespace tests (TestNetns*,
#             TestRealTapDevice): the port-mark replies, raw ports
#   conform   TestKVMConformanceLink in user mode: Phase 1, Phase 2 (with
#             lazy restore) and Phase 3 GuestCalls through nodelink; with
#             P3_KVM_EXIT=1 also TestKVMConformanceDirect
#   network   TestKVMNetworkAcceptance (TAP): Phase 3 Ports, Relay, Desktop and
#             the rest of the conformance suite, then TestKVMPortThroughput
#             (1 GiB per OpenPort path, Direct and through nodelink) and
#             TestKVMPortStreams (200 concurrent streams over 2 VMs, per-VM cap)
#   jail      TestKVMJailAcceptance (jailed production main) when enough of
#             the budget is left
#
# Environment overrides:
#   P3_KVM_BUDGET_MINUTES  whole-run budget (default 105); the jail stage is
#                          skipped, and reported as such, when less than its
#                          bound is left
#   P3_KVM_STAGES          space-separated subset of the stages above
#   P3_KVM_EXIT=1          the exit run: both conformance clients, and room for
#                          the jailed run with every phase (conform 35m, jail
#                          50m with a 44m test timeout); set the budget to match
set -uo pipefail

budget=${P3_KVM_BUDGET_MINUTES:-105}
conform_run='^TestKVMConformanceLink$' conform_minutes=25 jail_minutes=30
if [ "${P3_KVM_EXIT:-}" = 1 ]; then
	conform_run='^TestKVMConformance(Direct|Link)$' conform_minutes=35 jail_minutes=50
fi
stages=${P3_KVM_STAGES:-image boot netns conform network jail}
start=$(date +%s)

if [ "$(id -u)" = 0 ]; then
	echo "phase3-kvm-round: run as the normal user; only test binaries run under sudo" >&2
	exit 2
fi
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root" || exit 1
[ -f go.mod ] && [ -d images ] || {
	echo "phase3-kvm-round: $root is not the repository root" >&2
	exit 1
}

version=$(tr -d '[:space:]' <images/version)
image=$root/images/out/$version
# The tests pick the lowest image id of a collection, and a test VM may hold
# older published images in images/out: they get a collection holding only
# this tree's image (hard links beside images/out, a copy across filesystems).
collection=$root/images/out-round
work=$(mktemp -d "${TMPDIR:-/tmp}/bbraft-p3-kvm.XXXXXX")
logs=$work/logs
mkdir -p "$logs"
trap 'rm -rf "$work/bin"' EXIT
mkdir -p "$work/bin"

declare -a results=()
failed=0

want() { case " $stages " in *" $1 "*) return 0 ;; esac; return 1; }
left() { echo $((budget - ($(date +%s) - start) / 60)); }

# stage NAME MINUTES CMD...: runs CMD bounded to MINUTES, full output in
# $logs/NAME.log, test verdict lines and the tail on stdout.
stage() {
	local name=$1 minutes=$2
	shift 2
	local t0 rc
	t0=$(date +%s)
	echo "== $name (bound ${minutes}m, $(left)m of the budget left)"
	timeout --kill-after=120s "${minutes}m" "$@" >"$logs/$name.log" 2>&1
	rc=$?
	grep -E '^(--- (PASS|FAIL|SKIP)|ok |FAIL|panic:)|throughput|MiB/s|selected .*image' "$logs/$name.log" | tail -n 200
	if [ "$rc" -ne 0 ]; then
		# Every assertion message (file.go:line: ...) with its continuation
		# lines, so a failure deep in a long run is not lost to the tail.
		echo "-- $name: assertion lines"
		awk '/^ +[A-Za-z0-9_]+\.go:[0-9]+: /{n=6} n>0{print; n--}' "$logs/$name.log" | head -n 400
		echo "-- $name: last 40 lines"
		tail -n 40 "$logs/$name.log"
		failed=1
		results+=("FAIL $name (exit $rc, $(( ($(date +%s) - t0) / 60 ))m)")
	else
		results+=("PASS $name ($(( ($(date +%s) - t0) / 60 ))m)")
	fi
}

if want image; then
	if [ -d "$image" ]; then
		results+=("SKIP image ($image exists)")
	else
		stage image 35 make -C images image
	fi
	for dir in "$root"/images/out/*/; do
		[ -f "$dir/manifest.json" ] || continue
		echo "== image $(basename "$dir"): root.qcow2 $(stat -c %s "$dir/root.qcow2") bytes, $(du -sh "$dir" | cut -f1) on disk, $(grep -c '"name"' "$dir/packages.json" 2>/dev/null || echo '?') packages"
	done
fi

if want boot; then
	for dir in "$root"/images/out/*/; do
		[ -f "$dir/manifest.json" ] || continue
		v=$(basename "$dir")
		t0=$(date +%s.%N)
		if timeout --kill-after=30s 6m bash images/smoke.sh --image-dir "$dir" --single-boot --cid 4242 \
			>"$logs/boot-$v.log" 2>&1; then
			echo "== boot $v: $(awk -v a="$t0" -v b="$(date +%s.%N)" 'BEGIN{printf "%.1f", b-a}') s (smoke single boot, start to poweroff)"
			results+=("PASS boot $v")
		else
			echo "== boot $v: smoke failed; last 20 lines"
			tail -n 20 "$logs/boot-$v.log"
			results+=("FAIL boot $v (not counted against the round)")
		fi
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
go test -c -o "$work/bin/net.test" ./internal/node/net || exit 1
go test -c -o "$work/bin/node.test" ./internal/node || exit 1

if want netns; then
	# The log belongs to the calling user on purpose: sudo runs the script only.
	# shellcheck disable=SC2024
	sudo env BBRAFT_TEST_VM_SETUP=1 BBRAFT_TEST_USER="$(id -un)" \
		sh internal/node/net/test-setup.sh >"$logs/netns-setup.log" 2>&1 ||
		{ echo "netns setup failed:"; tail -n 30 "$logs/netns-setup.log"; }
	# The package's tests read repository files relative to their directory.
	stage netns 10 sudo env -C internal/node/net BBRAFT_TEST_NET=1 BBRAFT_TEST_REQUIRE_ALL=1 PATH="$PATH" \
		"$work/bin/net.test" -test.run '^(TestNetns|TestRealTapDevice)' -test.v -test.count=1 -test.timeout 8m
fi

if want conform; then
	stage conform "$conform_minutes" env BBRAFT_TEST_KVM=1 BBRAFT_TEST_REQUIRE_ALL=1 BBRAFT_TEST_IMAGE_DIR="$collection" \
		"$work/bin/node.test" -test.run "$conform_run" -test.v -test.count=1 -test.timeout "$((conform_minutes - 2))m"
fi

if want network; then
	# shellcheck disable=SC2024 # the log belongs to the calling user
	sudo env BBRAFT_TEST_VM_SETUP=1 BBRAFT_TEST_KVM_NET_SETUP=1 \
		sh internal/node/network-test-setup.sh >"$logs/network-setup.log" 2>&1 ||
		{ echo "network setup failed:"; tail -n 30 "$logs/network-setup.log"; }
	stage network 45 sudo env BBRAFT_TEST_KVM_NET=1 BBRAFT_TEST_KVM=1 BBRAFT_TEST_REQUIRE_ALL=1 \
		BBRAFT_TEST_IMAGE_DIR="$collection" PATH="$PATH" "${cpu_env[@]}" \
		"$work/bin/node.test" -test.run '^(TestKVMNetworkAcceptance|TestKVMPortThroughput|TestKVMPortStreams)$' \
		-test.v -test.count=1 -test.timeout 43m
fi

if want jail; then
	if [ "$(left)" -ge "$jail_minutes" ]; then
		stage jail "$jail_minutes" env JAIL_ACCEPT_IMAGE="$image" JAIL_ACCEPT_MINUTES="$((jail_minutes - 6))" \
			bash internal/node/jail-acceptance.sh -run '^TestKVMJailAcceptance$'
	else
		results+=("SKIP jail (only $(left)m of the budget left, needs ${jail_minutes}m)")
	fi
fi

echo "== summary ($(( ($(date +%s) - start) / 60 ))m; full logs in $logs)"
printf '%s\n' "${results[@]}"
exit "$failed"
