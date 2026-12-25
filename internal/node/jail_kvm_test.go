package node

// A10 final jailed acceptance (lead-owned gate; root throwaway VM only).
//
// The flows below are the acceptance contract; a normal run skips
// everything here.
//
// Link runs the BUILT production bbraft-node main from the role-rendered,
// attempt-unique unit, installed as a real runtime unit (systemctl
// start/stop/restart, the real delegated <unit>/{supervisor,vms} cgroup). It
// proves the whole production startup and dials the test Hub over nodelink.
// Direct runs a test-only helper (TestKVMJailDirectHelper) under the SAME
// unit file with only ExecStart and Environment replaced by the drop-in: a
// real jailed Manager on a unix socket. Direct cannot run the cmd-only
// startup proofs (root supervisor, delegation, accounts, IO device); Link is
// the production-startup proof.
//
// The one test substitution is NetworkNamespacePath=/run/netns/<nodeNS> in
// the attempt's drop-in (production runs in the host netns). Everything else
// in [Service] is the rendered unit, asserted live with systemctl show.
//
// Prerequisites, all prepared by the lead as the normal VM user before the
// root run (attempt-unique units come from the role's own render step):
//
//	go build -o "$dir/bbraft-node" ./cmd/bbraft-node
//	go test -c -o "$dir/node.test" ./internal/node
//	CGO_ENABLED=0 go build -o "$dir/freezereport" ./internal/node/testdata/freezereport
//	CGO_ENABLED=0 go build -o "$dir/inspectorprobe" ./internal/node/testdata/inspectorprobe
//	# render one unit per attempt (link, direct, restart, snapshot) through
//	# the role variables; writes $units/manifest.json (see jailKVMManifest)
//	sudo env BBRAFT_TEST_KVM_JAIL=1 BBRAFT_TEST_KVM=1 BBRAFT_TEST_REQUIRE_ALL=1 \
//	  BBRAFT_TEST_IMAGE_DIR=/path/to/images/out \
//	  BBRAFT_TEST_KVM_JAIL_UNITS=$units BBRAFT_TEST_KVM_JAIL_BIN=$dir \
//	  BBRAFT_TEST_FREEZEREPORT=$dir/freezereport \
//	  BBRAFT_TEST_INSPECTORPROBE=$dir/inspectorprobe \
//	  "$dir/node.test" -test.run '^TestKVMJail' -test.v -test.timeout 90m
//
// Phase 2 conformance (Link and Direct) also needs the pinned garage binary on
// PATH and BBRAFT_TEST_S3_GARAGE=1 (jail-acceptance.sh sets it): see
// jail_kvm_phase2_test.go for how the node's namespace reaches Garage and how
// the role-rendered unit gets its S3 settings.
//
// Ownership: every unit, drop-in, config/data/stage dir, netns and cgroup
// is attempt-unique; the harness refuses to start if any object of that
// identity exists or is loaded, captures each object's identity right after
// creating it, and removes only still-matching objects after the unit is
// proven stopped and its whole cgroup subtree proven empty
// (jailKVMCleanupPlan). Any uncertainty preserves everything and fails.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/node/memhelper"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/s3/s3test"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	jailKVMGateEnv   = "BBRAFT_TEST_KVM_JAIL"
	jailKVMUnitsEnv  = "BBRAFT_TEST_KVM_JAIL_UNITS"
	jailKVMBinEnv    = "BBRAFT_TEST_KVM_JAIL_BIN"
	jailKVMHelperEnv = "BBRAFT_TEST_KVM_JAIL_HELPER"
)

// jailKVMManifest is $BBRAFT_TEST_KVM_JAIL_UNITS/manifest.json, written by
// the render step: one entry per attempt (startup, link, direct, restart,
// snapshot, lazy, inspector), each with its attempt id, the rendered unit file and the names the role
// rendered from it (service, config dir, data dir, image dir, stage dir).
type jailKVMManifest struct {
	Attempts map[string]jailKVMRendered `json:"attempts"`
}

// jailKVMRendered is one attempt's rendered identity.
type jailKVMRendered struct {
	Attempt      string `json:"attempt"`
	Unit         string `json:"unit"`
	Service      string `json:"service"`
	NodeID       string `json:"nodeId"`
	ConfigDir    string `json:"configDir"`
	DataDir      string `json:"dataDir"`
	ImageDir     string `json:"imageDir"`
	StageDir     string `json:"stageDir"`
	BinaryPath   string `json:"binaryPath"`
	BinarySHA256 string `json:"binarySha256"`
	UnitPath     string `json:"unitPath"`
	// Memory marks the attempts rendered with a memory snapshot budget
	// (kt_memory_attempts of kvm-harness-vars.yml); MemorySnapshotsMax is
	// that budget in bytes, "" without one.
	Memory             bool   `json:"memory"`
	MemorySnapshotsMax string `json:"memorySnapshotsMax"`
}

// jailKVMEnv is the validated gate environment.
type jailKVMEnv struct {
	manifest jailKVMManifest
	binDir   string
	imageDir string
	imageID  string
}

// restart runs systemctl restart (KillMode=process: only the node main is
// stopped; jailed QEMUs keep running for the next main to adopt) and returns
// the new InvocationID, which must differ from the previous one, with the
// unit active and a main pid.
func (a *jailKVMAttempt) restart(t *testing.T) string {
	t.Helper()
	svc := a.rendered.Service
	old := jailKVMShow(t, svc, "InvocationID")["InvocationID"]
	jailKVMRun(t, 2*time.Minute, "systemctl", "restart", svc+".service")
	show := jailKVMShow(t, svc, "InvocationID", "ActiveState", "MainPID")
	if inv := show["InvocationID"]; old == "" || inv == "" || inv == old || show["ActiveState"] != "active" || show["MainPID"] == "0" {
		t.Fatalf("restart of %s: %v (previous invocation %q)\n%s", svc, show, old, a.journalTail(inv))
	}
	return show["InvocationID"]
}

// killMain is the jailed runs' node restart (nodetest.Options.RestartNode):
// SIGKILL of the unit's main process alone, so the jailed QEMUs keep running
// for the next main to adopt. The unit comes up again as a new invocation
// (Restart=on-failure, or started as an operator would when systemd left it
// failed) and its startup log is checked. dead runs once the killed main is
// proven gone and before the wait for the new one. It returns the killed
// invocation and the new one.
func (a *jailKVMAttempt) killMain(t *testing.T, dead func()) (old, inv string) {
	t.Helper()
	svc := a.rendered.Service
	before := jailKVMShow(t, svc, "InvocationID", "MainPID")
	jailKVMRun(t, time.Minute, "systemctl", "kill", "--kill-whom=main", "--signal=SIGKILL", svc+".service")
	if pid, err := strconv.Atoi(before["MainPID"]); err == nil && pid > 0 {
		deadline := time.Now().Add(30 * time.Second)
		for jailKVMPidAlive(pid) {
			if time.Now().After(deadline) {
				t.Fatalf("the killed main %d of %s is still there after 30s", pid, svc)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	if dead != nil {
		dead()
	}
	var show map[string]string
	deadline := time.Now().Add(2 * time.Minute)
	for {
		show = jailKVMShow(t, svc, "InvocationID", "ActiveState", "MainPID")
		if show["ActiveState"] == "active" && show["MainPID"] != "0" && show["MainPID"] != before["MainPID"] && show["InvocationID"] != before["InvocationID"] {
			break
		}
		if show["ActiveState"] == "failed" || show["ActiveState"] == "inactive" {
			// No automatic restart: start it, as an operator would.
			jailKVMRun(t, 2*time.Minute, "systemctl", "start", svc+".service")
		}
		if time.Now().After(deadline) {
			t.Fatalf("the unit did not come back after the kill: %v\n%s", show, a.journalTail(before["InvocationID"]))
		}
		time.Sleep(200 * time.Millisecond)
	}
	a.assertStartupLog(t, show["InvocationID"])
	return before["InvocationID"], show["InvocationID"]
}

// jailKVMBootIDPath is the kernel's boot id, which the crash drop-in binds a
// file of the test over in the unit's mount namespace.
const jailKVMBootIDPath = "/proc/sys/kernel/random/boot_id"

// crash is the jailed runs' host crash (nodetest.Options.CrashHost): what a
// power loss leaves for the jailed unit. The whole unit dies at once by
// SIGKILL, its jailed QEMUs with it (they live in <unit>/vms); every output
// journal is cut to its synced position plus garbage (outkCutJournals); the
// unit then starts with another boot id, a file bound over the kernel's in
// its own mount namespace by an owned drop-in (20-crash.conf). That drop-in
// first also holds Restart=no, so that systemd does not start the unit again
// before the journals are cut; it is then rewritten in place (same inode,
// which the teardown checks) with the bind alone. The boot id stays for the
// rest of the attempt (unitBootID). Leftovers a reboot would clear (empty
// cgroups, taps, uid reservations) stay: the node must come up with them.
// dead runs once the unit is proven down, before the cut. It returns the
// crashed invocation and the new one.
func (a *jailKVMAttempt) crash(t *testing.T, dead func()) (old, inv string) {
	t.Helper()
	r := a.rendered
	svc := r.Service
	a.crashes++
	boot := outkBootID()
	bootFile := fmt.Sprintf("%s/crash-%d-boot_id", r.ConfigDir, a.crashes)
	jailKVMWriteExcl(t, bootFile, []byte(boot+"\n"), 0o644)
	a.own(t, "file", bootFile)
	dropIn := r.UnitPath + ".d/20-crash.conf"
	bind := "BindReadOnlyPaths=" + bootFile + ":" + jailKVMBootIDPath + "\n"
	held := "[Service]\nRestart=no\n" + bind
	if a.crashes == 1 {
		jailKVMWriteExcl(t, dropIn, []byte(held), 0o644)
		a.own(t, "file", dropIn)
	} else {
		jailKVMRewrite(t, dropIn, held)
	}
	jailKVMRun(t, time.Minute, "systemctl", "daemon-reload")
	if show := jailKVMShow(t, svc, "Restart"); show["Restart"] != "no" {
		t.Fatalf("the crash drop-in did not load: Restart=%q", show["Restart"])
	}

	before := jailKVMShow(t, svc, "InvocationID", "MainPID")
	jailKVMRun(t, time.Minute, "systemctl", "kill", "--kill-whom=all", "--signal=SIGKILL", svc+".service")
	deadline := time.Now().Add(2 * time.Minute)
	for {
		show := jailKVMShow(t, svc, "ActiveState", "MainPID")
		down := (show["ActiveState"] == "failed" || show["ActiveState"] == "inactive") && show["MainPID"] == "0"
		var subtree error
		if down {
			if _, err := os.Lstat(a.cgroupDir()); err == nil {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				subtree = jailKVMSubtreeEmpty(ctx, a.cgroupDir(), jailKVMMaxCgroups)
				cancel()
			} else if !errors.Is(err, os.ErrNotExist) {
				subtree = err
			}
			if subtree == nil {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("the crashed unit is not down with an empty cgroup after 2m: %v, subtree %v", show, subtree)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if dead != nil {
		dead()
	}
	outkCutJournals(t, r.DataDir)

	jailKVMRewrite(t, dropIn, "[Service]\n"+bind)
	jailKVMRun(t, time.Minute, "systemctl", "daemon-reload")
	jailKVMRun(t, 30*time.Second, "systemctl", "reset-failed", svc+".service")
	jailKVMRun(t, 2*time.Minute, "systemctl", "start", svc+".service")
	show := jailKVMShow(t, svc, "InvocationID", "ActiveState", "MainPID", "Restart")
	if show["ActiveState"] != "active" || show["MainPID"] == "0" || show["InvocationID"] == before["InvocationID"] || show["Restart"] == "no" {
		t.Fatalf("the unit did not come back after the crash: %v\n%s", show, a.journalTail(show["InvocationID"]))
	}
	a.assertStartupLog(t, show["InvocationID"])
	// The new main sees the new boot id, and it is not the kernel's.
	seen := strings.TrimSpace(jailKVMRun(t, 30*time.Second, "nsenter", "--target", show["MainPID"], "--mount", "cat", jailKVMBootIDPath))
	kernel, err := os.ReadFile(jailKVMBootIDPath)
	if err != nil {
		t.Fatal(err)
	}
	if seen != boot || strings.TrimSpace(string(kernel)) == boot {
		t.Fatalf("after the crash the unit sees boot id %q, want %q (the kernel's is %q)", seen, boot, strings.TrimSpace(string(kernel)))
	}
	a.bootID = boot
	return before["InvocationID"], show["InvocationID"]
}

// unitBootID is the boot id the attempt's unit sees: the kernel's, or the
// one bound in by the last crash.
func (a *jailKVMAttempt) unitBootID(t *testing.T) string {
	t.Helper()
	if a.bootID != "" {
		return a.bootID
	}
	raw, err := os.ReadFile(jailKVMBootIDPath)
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(raw))
}

// jailKVMRewrite replaces the content of an existing regular file in place,
// keeping its inode (an owned object's identity), never following a
// symlink.
func jailKVMRewrite(t *testing.T, path, data string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_TRUNC|unix.O_NOFOLLOW, 0)
	if err != nil {
		t.Fatalf("rewrite %s: %v", path, err)
	}
	_, werr := f.WriteString(data)
	if err := errors.Join(werr, f.Sync(), f.Close()); err != nil {
		t.Fatalf("rewrite %s: %v", path, err)
	}
}

// jailKVMPidAlive reports whether pid still names a process that is not a
// zombie.
func jailKVMPidAlive(pid int) bool {
	b, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return false
	}
	_, rest, ok := strings.Cut(string(b), ") ")
	return ok && !strings.HasPrefix(rest, "Z") && !strings.HasPrefix(rest, "X")
}

// restartDirect is RestartNode for the Direct helper. A SIGKILLed helper
// leaves its socket behind, and the helper refuses an existing path
// (jailKVMDirectListen): the stale socket, the very inode recorded before the
// kill, is removed once the helper is dead. If systemd restarted the helper
// before that, the start fails on the path and Restart=on-failure starts it
// again; the new invocation is the one that answers. The client's connection
// dials the socket again by itself; the restart returns once Info answers.
func (a *jailKVMAttempt) restartDirect(ctx context.Context, t *testing.T, c nodev1.NodeClient) error {
	t.Helper()
	return a.directAgain(ctx, t, c, a.killMain)
}

// crashDirect is CrashHost for the Direct helper: crash, with the stale
// socket handled as restartDirect does.
func (a *jailKVMAttempt) crashDirect(ctx context.Context, t *testing.T, c nodev1.NodeClient) error {
	t.Helper()
	return a.directAgain(ctx, t, c, a.crash)
}

// directAgain takes the Direct helper down with down (killMain or crash),
// removes its stale socket once it is dead and waits until the new helper
// answers Info.
func (a *jailKVMAttempt) directAgain(ctx context.Context, t *testing.T, c nodev1.NodeClient, down func(*testing.T, func()) (string, string)) error {
	t.Helper()
	sock := a.directSocket()
	stale := jailKVMLstatID(t, sock)
	down(t, func() {
		var st unix.Stat_t
		if err := unix.Lstat(sock, &st); err == nil && st.Dev == stale.Dev && st.Ino == stale.Ino && st.Mode&unix.S_IFMT == unix.S_IFSOCK {
			if err := os.Remove(sock); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("remove the stale direct socket: %v", err)
			}
		}
	})
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	for {
		ictx, icancel := context.WithTimeout(ctx, 5*time.Second)
		_, err := c.Info(ictx, &nodev1.InfoRequest{})
		icancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the restarted Direct helper does not answer: %w", err)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// directSocket is the Direct helper's unix socket in the data dir.
func (a *jailKVMAttempt) directSocket() string { return a.rendered.DataDir + "/direct.sock" }

func jailKVMCreate(t *testing.T, c nodev1.NodeClient, id string, diskGiB uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if _, err := c.CreateVM(ctx, &nodev1.CreateVMRequest{SandboxId: id, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: diskGiB}}); err != nil {
		t.Fatalf("CreateVM %s: %v", id, err)
	}
}

func jailKVMExec(t *testing.T, c nodev1.NodeClient, id, command string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	res, err := nodetest.Exec(ctx, c, &nodev1.ExecRequest{SandboxId: id, Command: command})
	if err != nil || res.Exit.GetExitCode() != 0 {
		t.Fatalf("Exec(%s, %q) = %+v, %v", id, command, res, err)
	}
	return res.Stdout
}

func jailKVMRootfsBytes(t *testing.T, c nodev1.NodeClient, id string) uint64 {
	t.Helper()
	out := jailKVMExec(t, c, id, `df -B1 / | awk 'NR==2 {print $2}'`)
	n, err := strconv.ParseUint(strings.TrimSpace(out), 10, 64)
	if err != nil {
		t.Fatalf("df of %s: %q: %v", id, out, err)
	}
	return n
}

// TestKVMJailAcceptance runs conformance with every phase (Phase 2
// snapshots, restores and reset against a real Garage; every Phase 4 group,
// the node restarted by SIGKILL of the unit's main, the host crashed (the
// whole unit killed, journals cut, another boot id for the rest of the run)
// and SSH dialled through the node's real ingress), SSH, the jail inspection and the inspection of a
// maintenance QEMU over Link (production main) and Direct (test helper). The
// subtest keeps its name AllPhase1, which the rounds' must-pass lists use.
// Phase 2 needs the garage binary on PATH and
// BBRAFT_TEST_S3_GARAGE=1 (jail-acceptance.sh sets it); the node reaches the
// bucket through a forwarder inside its namespace and reads its S3 settings
// from the role-rendered unit (jail_kvm_phase2_test.go).
func TestKVMJailAcceptance(t *testing.T) {
	env := jailKVMRequire(t)
	for _, tc := range []struct {
		name   string
		direct bool
	}{
		{name: "Link"},
		{name: "Direct", direct: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Garage first: its cleanup then runs after the attempt's teardown.
			s3cfg := s3test.StartGarage(t)
			upstream, err := jailKVMGarageUpstream(s3cfg)
			if err != nil {
				t.Fatal(err)
			}
			store := jailKVMS3Store(t, s3cfg)
			tp := kvmNetNewTopology(t, "j"+strings.ToLower(tc.name[:1]))
			tp.createNamespaces(t, true)
			a := env.attempt(t, strings.ToLower(tc.name), tp)
			a.stage(t)
			fwd := a.startS3Forwarder(t, upstream)
			a.writeS3(t, s3cfg)
			var client nodev1.NodeClient
			var restart, crash nodetest.RestartFunc
			if tc.direct {
				a.install(t, a.directExec(t))
				a.assertS3Loaded(t)
				inv := a.start(t)
				a.assertS3Credential(t, inv)
				a.assertBoundary(t, inv)
				// The helper logs the same startup phases (including the
				// local-CID exclusion from node.New) and is ready only after
				// its socket listens and the tool self-check passed.
				a.assertStartupLog(t, inv)
				client = a.dialDirect(t)
				restart, crash = a.restartDirect, a.crashDirect
			} else {
				hub := a.startHub(t)
				a.install(t, nil)
				a.assertS3Loaded(t)
				inv := a.start(t)
				a.assertS3Credential(t, inv)
				a.assertBoundary(t, inv)
				a.assertStartupLog(t, inv)
				link := a.waitLink(t, hub)
				// The suite restarts the node: every call goes over the
				// hub's current link of the node.
				client = &outkFollow{hub: hub.hub, nodeID: hub.nodeID}
				// again takes the unit down with down (killMain or crash)
				// and waits for the new invocation's own link.
				again := func(down func(*testing.T, func()) (string, string)) nodetest.RestartFunc {
					return func(_ context.Context, t *testing.T, _ nodev1.NodeClient) error {
						t.Helper()
						old, inv := down(t, nil)
						next := a.waitLink(t, hub)
						if err := jailKVMCheckNewLink(link.Done, old, inv); err != nil {
							return err
						}
						link = next
						return nil
					}
				}
				restart, crash = again(a.killMain), again(a.crash)
			}
			tp.client = client
			// The Phase 2 restore path one step at a time, with numbers, before
			// the all-in-one suite: a failure says which step the jail breaks.
			// Its VMs are deleted by the subtest's own cleanups, so none of
			// them holds capacity when AllPhase1 starts; the offer is logged
			// once to show it (nodetest keeps up to four VMs alive at once,
			// so the jailed runs use one vCPU each: 4 vCPUs fit the node's
			// offer where 4 x 2 did not).
			t.Run("RestoreSteps", func(t *testing.T) { a.restoreSteps(t, client, store) })
			if !tc.direct {
				t.Run("ConsoleFlood", func(t *testing.T) { a.consoleFlood(t, client) })
			}
			a.logOffer(t, client, "before AllPhase1")
			if !t.Run("AllPhase1", func(t *testing.T) {
				// A snapshot that hangs explains itself (jail_kvm_freeze_test.go).
				nodetest.Run(t, a.freezeReportClient(t, client), nodetest.Options{
					Resources:     &nodev1.Resources{Vcpus: 1, MemoryMib: 2048, DiskGib: 10},
					BootTimeout:   3 * time.Minute,
					FenceWatch:    3 * time.Minute,
					Phase1:        nodetest.AllPhase1,
					Phase2:        nodetest.Phase2{Snapshots: true, Reset: true, Lazy: true, Store: store},
					Phase3:        nodetest.Phase3{Ports: true, Relay: true, Desktop: true, GuestCalls: true, Health: true, RawPorts: true},
					StartListener: portStartListener,
					GuestCall:     callsGuestCall,
					Degrade:       healthDegrade,
					ReadOnlyDir:   nodetest.SudoReadOnlyDir,
					Phase4:        nodetest.AllPhase4,
					RestartNode:   restart,
					DialSSH:       tp.dialSSH,
					// The whole unit killed, journals cut, another boot id
					// from then on (jailKVMAttempt.crash).
					CrashHost: crash,
					// The Memory group runs on the jailed node (the unit has a
					// memory budget: kt_memory_attempts). KeyReplaced needs
					// the client to outlive a restart of the unit: Direct's
					// does (its gRPC connection redials the socket), a Link
					// client dies with its link, so Link has no
					// ReplaceMemoryKey and the group leaves that case out.
					// BreakMemory has no jailed form: the cases it drives
					// fail a step of the guest or of QEMU, which a harness
					// cannot do from outside; the unjailed runs
					// (TestKVMMemoryConformance, TestKVMMemoryTap) hold them.
					Phase5:           nodetest.AllPhase5,
					ReplaceMemoryKey: jailKVMMemoryKeyReplacer(a, tc.direct),
					PlantOrphan:      erasePlantOrphan(a.rendered.DataDir),
					Traces:           eraseTracesOf(a.rendered.DataDir),
				})
			}) {
				a.logNodeJournal(t)
			}
			tp.sshAcceptance(t, client, a.rendered.DataDir+"/net")
			t.Run("JailInspection", func(t *testing.T) {
				const ida, idb = "bx_aaaaaaaa", "bx_bbbbbbbb"
				for _, id := range []string{ida, idb} {
					jailKVMCreate(t, client, id, 10)
					// Registered right after a successful create: a Fatal
					// anywhere below still deletes through the API before
					// the parent's no-resources assertion (DeleteVM is
					// idempotent, so the explicit deletes below stay).
					t.Cleanup(func() {
						ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
						defer cancel()
						if _, err := client.DeleteVM(ctx, &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
							t.Errorf("inspection cleanup DeleteVM %s: %v", id, err)
						}
					})
				}
				qa, qb := a.qemu(t, ida), a.qemu(t, idb)
				a.assertJailed(t, qa)
				a.assertJailed(t, qb)
				if qa.UID == qb.UID {
					t.Fatalf("two VMs share uid %d", qa.UID)
				}
				a.probe(t, jailKVMCrossUIDCases(qa, qb))
				for _, id := range []string{ida, idb} {
					if _, err := client.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
						t.Fatalf("DeleteVM %s: %v", id, err)
					}
				}
			})
			if !t.Run("MaintenanceInspection", func(t *testing.T) { a.maintenanceInspection(t, client, fwd) }) {
				a.logNodeJournal(t)
			}
			tp.assertNoSandboxResources(t, a.rendered.DataDir+"/net")
		})
	}
}

// TestKVMJailRestart restarts the production unit with a running and a
// STOPPED VM: the running QEMU is adopted unchanged (pid, start ticks, uid,
// cgroup), its guest process and file are reached through the NEW link,
// and the STOPPED VM stays stopped with its endpoint denied until a resume
// with a rotated key.
func TestKVMJailRestart(t *testing.T) {
	env := jailKVMRequire(t)
	tp := kvmNetNewTopology(t, "jr")
	tp.createNamespaces(t, true)
	a := env.attempt(t, "restart", tp)
	a.stage(t)
	hub := a.startHub(t)
	a.install(t, nil)
	inv1 := a.start(t)
	a.assertStartupLog(t, inv1)
	link1 := a.waitLink(t, hub)
	c1 := link1.Client
	const running, stopped = "bx_rrrrrrrr", "bx_ssssssss"
	jailKVMCreate(t, c1, running, 10)
	jailKVMCreate(t, c1, stopped, 10)
	jailKVMExec(t, c1, running, "echo persisted > restart-file && sync")
	proc, err := c1.StartProcess(t.Context(), &nodev1.StartProcessRequest{SandboxId: running, ProcessId: 1, Command: "sleep 3600"})
	if err != nil || proc.GetState() != nodev1.ProcessState_PROCESS_STATE_RUNNING {
		t.Fatalf("StartProcess = %+v, %v", proc, err)
	}
	stoppedSSH := kvmNetAddSSHKeyFresh(t, tp, c1, stopped)
	if _, err := c1.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: stopped}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	tp.waitReachable(t, fmt.Sprintf("%s:%d", stoppedSSH.GetHost(), stoppedSSH.GetPort()), false, time.Minute)
	before := a.qemu(t, running)

	inv2 := a.restart(t)
	a.assertStartupLog(t, inv2)
	link2 := a.waitLink(t, hub)
	if err := jailKVMCheckNewLink(link1.Done, inv1, inv2); err != nil {
		t.Fatal(err)
	}
	c2 := link2.Client
	if err := jailKVMCheckAdopted(before, a.qemu(t, running)); err != nil {
		t.Fatal(err)
	}
	if out, err := c2.GetProcess(t.Context(), &nodev1.GetProcessRequest{SandboxId: running, ProcessId: 1}); err != nil ||
		out.GetProcess().GetState() != nodev1.ProcessState_PROCESS_STATE_RUNNING || out.GetProcess().GetPid() != proc.GetPid() {
		t.Fatalf("guest process after restart = %+v, %v (want the same running pid %d)", out, err, proc.GetPid())
	}
	if _, data, err := nodetest.ReadFile(t.Context(), c2, &nodev1.ReadFileRequest{SandboxId: running, Path: "restart-file"}); err != nil || string(data) != "persisted\n" {
		t.Fatalf("persisted file after restart = %q, %v", data, err)
	}
	if vm, err := c2.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: stopped}); err != nil || vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("STOPPED VM after restart = %+v, %v", vm, err)
	}
	tp.waitReachable(t, fmt.Sprintf("%s:%d", stoppedSSH.GetHost(), stoppedSSH.GetPort()), false, 10*time.Second)
	if _, err := c2.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: stopped}); err != nil {
		t.Fatalf("StartVM after restart: %v", err)
	}
	rotated := kvmNetAddSSHKeyFresh(t, tp, c2, stopped)
	if err := jailKVMCheckRotatedHostKey(stoppedSSH, rotated); err != nil {
		t.Fatal(err)
	}
	tp.waitReachable(t, fmt.Sprintf("%s:%d", rotated.GetHost(), rotated.GetPort()), true, 2*time.Minute)
	for _, id := range []string{running, stopped} {
		if _, err := c2.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
			t.Fatalf("DeleteVM %s: %v", id, err)
		}
	}
}

// TestKVMJailSnapshotGrowth repeats TestKVMSnapshotIntegrityAndGrowth's
// point-in-time, growth and independence checks over the production main
// through nodev1 only (no root qemu-img, no process kill), and adds STOPPED
// disk growth.
func TestKVMJailSnapshotGrowth(t *testing.T) {
	env := jailKVMRequire(t)
	tp := kvmNetNewTopology(t, "js")
	tp.createNamespaces(t, true)
	a := env.attempt(t, "snapshot", tp)
	a.stage(t)
	hub := a.startHub(t)
	a.install(t, nil)
	a.assertStartupLog(t, a.start(t))
	c := a.waitLink(t, hub).Client
	const source, child, snapshotID = "bx_22222222", "bx_33333333", "kvm-jail-integrity"
	jailKVMCreate(t, c, source, 10)
	jailKVMExec(t, c, source, "mkdir -p snap && echo before-snapshot > snap/state && sync")
	if _, err := c.SaveSnapshot(t.Context(), &nodev1.SaveSnapshotRequest{SandboxId: source, SnapshotId: snapshotID}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	jailKVMExec(t, c, source, "echo after-snapshot > snap/state && sync")
	if _, err := c.CreateVM(t.Context(), &nodev1.CreateVMRequest{SandboxId: child, FromSnapshot: snapshotID,
		Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 12}}); err != nil {
		t.Fatalf("larger snapshot child: %v", err)
	}
	if got := jailKVMExec(t, c, child, "cat snap/state"); got != "before-snapshot\n" {
		t.Fatalf("child point-in-time data = %q", got)
	}
	if got := jailKVMExec(t, c, source, "cat snap/state"); got != "after-snapshot\n" {
		t.Fatalf("source data = %q", got)
	}
	if size := jailKVMRootfsBytes(t, c, child); size < uint64(12)<<30*95/100 {
		t.Fatalf("grown child filesystem bytes = %d", size)
	}
	// Deleting the source and the saved snapshot cannot affect the child.
	if _, err := c.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: source}); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteSnapshot(t.Context(), &nodev1.DeleteSnapshotRequest{SnapshotId: snapshotID}); err != nil {
		t.Fatal(err)
	}
	if got := jailKVMExec(t, c, child, "cat snap/state"); got != "before-snapshot\n" {
		t.Fatalf("independent child data = %q", got)
	}
	// STOPPED disk growth: StartVM grows the kept disk and the guest root fs.
	if _, err := c.StopVM(t.Context(), &nodev1.StopVMRequest{SandboxId: child}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	if _, err := c.StartVM(t.Context(), &nodev1.StartVMRequest{SandboxId: child, Resources: &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 14}}); err != nil {
		t.Fatalf("StartVM with a larger disk: %v", err)
	}
	if size := jailKVMRootfsBytes(t, c, child); size < uint64(14)<<30*95/100 {
		t.Fatalf("STOPPED-grown filesystem bytes = %d", size)
	}
	if got := jailKVMExec(t, c, child, "cat snap/state"); got != "before-snapshot\n" {
		t.Fatalf("data after STOPPED growth = %q", got)
	}
	if _, err := c.DeleteVM(t.Context(), &nodev1.DeleteVMRequest{SandboxId: child}); err != nil {
		t.Fatal(err)
	}
}

// jailKVMMemoryKeyReplacer is nodetest's ReplaceMemoryKey for the jailed
// unit of a Direct attempt: stop the unit, remove the node's memory key file
// (the helper makes a new pair at the next start), start it again and wait
// until its socket answers. nil for Link, whose client does not survive the
// restart of the unit.
func jailKVMMemoryKeyReplacer(a *jailKVMAttempt, direct bool) nodetest.ReplaceMemoryKeyFunc {
	if !direct {
		return nil
	}
	return func(ctx context.Context, t *testing.T, c nodev1.NodeClient) error {
		t.Helper()
		svc := a.rendered.Service
		old := jailKVMShow(t, svc, "InvocationID")["InvocationID"]
		jailKVMRun(t, 2*time.Minute, "systemctl", "stop", svc+".service")
		key := filepath.Join(a.rendered.DataDir, memhelper.KeyFile)
		if err := os.Remove(key); err != nil {
			return fmt.Errorf("remove the memory key file: %w", err)
		}
		jailKVMRun(t, 2*time.Minute, "systemctl", "start", svc+".service")
		show := jailKVMShow(t, svc, "InvocationID", "ActiveState", "MainPID")
		if inv := show["InvocationID"]; inv == "" || inv == old || show["ActiveState"] != "active" || show["MainPID"] == "0" {
			return fmt.Errorf("restart of %s: %v (previous invocation %q)\n%s", svc, show, old, a.journalTail(show["InvocationID"]))
		}
		wctx, cancel := context.WithTimeout(ctx, 3*time.Minute)
		defer cancel()
		if _, err := c.Info(wctx, &nodev1.InfoRequest{}, grpc.WaitForReady(true)); err != nil {
			return fmt.Errorf("the node does not answer after the restart: %w\n%s", err, a.journalTail(show["InvocationID"]))
		}
		return nil
	}
}
