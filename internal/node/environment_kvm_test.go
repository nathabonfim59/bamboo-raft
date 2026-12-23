package node

// The environment tests on real VMs (Milestone 2 of Phase 4): variables and
// secret files over every way into a VM, the hold of SSH ingress on a real
// network, secrets that stay off every disk, git access, an older guest.
//
// All of them need a throwaway test VM, the setup of network_kvm_test.go, and
// run as root through sudo (the node and QEMU still run as the review user):
//
//	sudo env BBRAFT_TEST_KVM_NET=1 BBRAFT_TEST_KVM=1 BBRAFT_TEST_REQUIRE_ALL=1 \
//	  BBRAFT_TEST_IMAGE_DIR=<image collection> \
//	  BBRAFT_TEST_OLD_IMAGE_DIR=<collection holding the older image> PATH="$PATH" \
//	  node.test -test.run '^TestKVMEnv' -test.v -test.count=1
//
// A normal run skips them. BBRAFT_TEST_OLD_IMAGE_DIR (TestKVMOldGuest) is a
// collection like BBRAFT_TEST_IMAGE_DIR whose lowest image is one built before
// ApplyEnvironment, for example ubuntu-24.04-v2 of images/out; it skips when
// unset, and fails when unset under BBRAFT_TEST_REQUIRE_ALL=1.
//
// What a test shows only on KVM is said in its doc comment. The parts that
// need no VM run everywhere: TestEnvkScanner (the search for a value) and,
// with BBRAFT_TEST_FAKE_NODETEST=1, TestEnvironmentValuesFake (the body that
// puts values in force and uses them, against the fake launcher).

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// envkExec runs command in the VM and fails the test when the call fails; the
// exit code is the caller's to check.
func envkExec(t *testing.T, c nodev1.NodeClient, id, command string, env map[string]string) *nodetest.Result {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	res, err := nodetest.Exec(ctx, c, &nodev1.ExecRequest{SandboxId: id, Command: command, Env: env, TimeoutSeconds: 240})
	if err != nil {
		t.Fatalf("Exec %.60q: %v", command, err)
	}
	return res
}

// envkPut writes a file of the guest's home directory with PutFile.
func envkPut(t *testing.T, c nodev1.NodeClient, id, path string, data []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	if _, err := nodetest.PutFile(ctx, c, id, path, 0o644, data, 1<<20); err != nil {
		t.Fatalf("PutFile %s: %v", path, err)
	}
}

// envkApply puts an environment in force and fails the test when it is refused.
func envkApply(t *testing.T, c nodev1.NodeClient, req *nodev1.ApplyEnvironmentRequest) *nodev1.ApplyEnvironmentResponse {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	res, err := c.ApplyEnvironment(ctx, req)
	if err != nil {
		t.Fatalf("ApplyEnvironment(revision %d): %v", req.GetRevision(), err)
	}
	return res
}

// envkValueSet is the environment of TestKVMEnvSSH: values chosen to break a
// careless quoting, one empty, one at the size limit, one file with every kind
// of byte.
type envkValueSet struct {
	tricky, big string
	secret      []byte
}

const (
	envkSecretPath = ".envk/secret.bin"
	envkTricky     = "ENVK_TRICKY"
	envkEmpty      = "ENVK_EMPTY"
	envkBig        = "ENVK_BIG"
)

func newEnvkValueSet(t *testing.T) envkValueSet {
	t.Helper()
	// Quotes of every kind, $, backquotes, a command substitution, a backslash,
	// newlines (one blank line) and a trailing space.
	tricky := "first line\nsecond 'single' \"double\" $HOME ${HOME} `id` $(id) \\ \\n done\n\nlast line with a trailing space "
	// 128 KiB - 2 bytes per name plus value.
	big := envkRandom(t, 128<<9)[:128<<10-2-len(envkBig)]
	secret := append([]byte(envkRandom(t, 1500)), 0, 1, 0xff, '\n', '\t', ' ')
	return envkValueSet{tricky: tricky, big: big, secret: secret}
}

// request is revision rev: every variable but the ones in without.
func (v envkValueSet) request(id string, rev uint64, open bool, without ...string) *nodev1.ApplyEnvironmentRequest {
	env := map[string]string{envkTricky: v.tricky, envkEmpty: "", envkBig: v.big}
	for _, name := range without {
		delete(env, name)
	}
	return &nodev1.ApplyEnvironmentRequest{
		SandboxId: id, Revision: rev, OpenIngress: open, Env: env,
		Files: []*nodev1.SecretFile{{Path: envkSecretPath, Contents: v.secret, Mode: 0o640}},
	}
}

// want is what envkShowScript must print when the request without is in force.
func (v envkValueSet) want(without ...string) map[string]string {
	want := map[string]string{
		envkTricky: envkSum([]byte(v.tricky)), envkEmpty: envkSum(nil), envkBig: envkSum([]byte(v.big)),
		"@" + envkSecretPath: envkSum(v.secret),
	}
	for _, name := range without {
		want[name] = "unset"
	}
	return want
}

// command lists what the script is asked about.
func (envkValueSet) command() string {
	return "bash " + envkShowPath + " " + strings.Join([]string{envkTricky, envkEmpty, envkBig, "@" + envkSecretPath}, " ")
}

// TestKVMEnvSSH: an environment is read byte for byte through a login shell
// with a terminal, through `ssh host cmd` and through Exec; the secret file
// also through sftp and both kinds of scp; the exit code of `ssh host cmd`
// is the command's; a second revision without a variable is seen by every new
// session while a session opened before it keeps working. It needs KVM: the
// guest's session wrapper, sshd and the real network are what it tests.
func TestKVMEnvSSH(t *testing.T) {
	imageDir, imageID := envkRequire(t)
	n := envkNewNode(t, imageDir, imageID, "es")
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	id := n.create(t, true, nil)
	envkPut(t, n.client, id, envkShowPath, []byte(envkShowScript))
	vals := newEnvkValueSet(t)
	envkApply(t, n.client, vals.request(id, 100, true))
	a := n.access(ctx, t, id)
	n.tp.waitReachable(t, net.JoinHostPort(a.ssh.GetHost(), a.port), true, 2*time.Minute)

	// First revision: every way in sees it.
	readAll := func(when string, without ...string) {
		t.Helper()
		want := vals.want(without...)
		cmd := vals.command()
		envkWantShow(t, when+" through Exec", envkParseShow(envkExec(t, n.client, id, cmd, nil).Stdout), want)
		res := n.sshCommand(t, a, false, cmd, "")
		if res.Exit != 0 {
			t.Errorf("%s: ssh host cmd exits %d: %s", when, res.Exit, res.Stderr)
		}
		envkWantShow(t, when+" through ssh host cmd", envkParseShow(res.Stdout), want)
		res = n.sshCommand(t, a, true, "", cmd+"; exit\n")
		envkWantShow(t, when+" through a login shell with a terminal", envkParseShow(res.Stdout), want)
	}
	readAll("first revision")

	// The file, byte for byte, through sftp and both kinds of scp.
	for name, get := range map[string]func(local string){
		"sftp":    func(local string) { n.sftpGet(t, a, "/home/user/"+envkSecretPath, local) },
		"scp":     func(local string) { n.scpGet(t, a, false, "/home/user/"+envkSecretPath, local) },
		"scp -O ": func(local string) { n.scpGet(t, a, true, "/home/user/"+envkSecretPath, local) },
	} {
		local := filepath.Join(n.tp.workDir, "got-"+strings.TrimSpace(strings.ReplaceAll(name, " ", "")))
		get(local)
		got, err := os.ReadFile(local)
		if err != nil || !bytes.Equal(got, vals.secret) {
			t.Errorf("the secret file through %s: %d bytes, %v; want %d bytes, equal", name, len(got), err, len(vals.secret))
		}
	}

	if res := n.sshCommand(t, a, false, "exit 7", ""); res.Exit != 7 {
		t.Errorf("ssh host 'exit 7' exits %d, want 7 (%s)", res.Exit, res.Stderr)
	}

	// A session opened now, before the second revision.
	old := n.session(t, a)
	if out := old.run(t, "echo ready-$((6*7))", time.Minute); !strings.Contains(out, "ready-42") {
		t.Fatalf("the first session says %q", out)
	}
	if got := envkParseShow(old.run(t, vals.command(), time.Minute)); got[envkEmpty] != envkSum(nil) {
		t.Errorf("the first session before the second revision: %v", got)
	}

	// Second revision: one variable less.
	envkApply(t, n.client, vals.request(id, 101, false, envkTricky))
	readAll("second revision", envkTricky)
	// The old session answers, and keeps the environment it started with: a
	// running process does not change.
	if out := old.run(t, "echo still-$((6*7))", time.Minute); !strings.Contains(out, "still-42") {
		t.Errorf("the session opened before the second revision does not work any more: %q", out)
	}
	if got := envkParseShow(old.run(t, vals.command(), time.Minute)); got[envkTricky] != envkSum([]byte(vals.tricky)) {
		t.Errorf("the session opened before the second revision lost what it had: %v", got)
	}
}

// TestKVMEnvHold runs the suite's Environment/HoldIngress on a real tap network
// (select it: -run '^TestKVMEnvHold$/^Environment$/^HoldIngress$'): while the
// ingress is held a connection to the VM's SSH endpoint gets no sshd
// identification, after the open it does; the node restarts under the held
// VM. It needs KVM and the node's real rules: nothing else shows that a held
// connection never reaches the guest.
func TestKVMEnvHold(t *testing.T) {
	imageDir, imageID := envkRequire(t)
	n := envkNewNode(t, imageDir, imageID, "eh")
	nodetest.Run(t, n.client, nodetest.Options{
		Resources:   &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10},
		BootTimeout: 3 * time.Minute,
		FenceWatch:  3 * time.Minute,
		Phase1:      nodetest.Phase1{Stop: true},
		Phase4:      nodetest.Phase4{Environment: true},
		RestartNode: n.restart,
		DialSSH:     n.dialSSH,
	})
}

// envkCredentials answers the guest's git credential calls the way the server
// does (node.proto: git_credentials): a POST of the guest's request to
// /api/bbraft/sandboxes/self/git-credential gets
// {"ok":true,"type":"git_credential","username":...,"password":...}.
type envkCredentials struct {
	mu    sync.Mutex
	token string
	hosts []string
	done  chan struct{}
	stop  context.CancelFunc
}

const envkCredentialPath = "/api/bbraft/sandboxes/self/git-credential"

// envkServeCredentials opens a GuestCalls stream on c and answers on it until
// the test ends.
func envkServeCredentials(t *testing.T, c nodev1.NodeClient, token string) *envkCredentials {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	st, err := c.GuestCalls(ctx)
	if err != nil {
		cancel()
		t.Fatalf("GuestCalls: %v", err)
	}
	cr := &envkCredentials{token: token, done: make(chan struct{}), stop: cancel}
	go func() {
		defer close(cr.done)
		for {
			call, err := st.Recv()
			if err != nil {
				return
			}
			res := &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 404, ContentType: "application/json", Body: []byte(`{"ok":false}`)}
			if call.GetMethod() == "POST" && call.GetPath() == envkCredentialPath {
				var req struct {
					Protocol, Host string
				}
				_ = json.Unmarshal(call.GetBody(), &req)
				cr.mu.Lock()
				cr.hosts = append(cr.hosts, req.Protocol+"://"+req.Host)
				token := cr.token
				cr.mu.Unlock()
				body, _ := json.Marshal(map[string]any{"ok": true, "type": "git_credential", "username": "x-access-token", "password": token})
				res = &nodev1.GuestCallResult{CallId: call.GetCallId(), Status: 200, ContentType: "application/json", Body: body}
			}
			_ = st.Send(res)
		}
	}()
	t.Cleanup(func() { cancel(); <-cr.done })
	return cr
}

// set changes the token the next calls get.
func (cr *envkCredentials) set(token string) {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	cr.token = token
}

// asked is how many calls the guest has made.
func (cr *envkCredentials) asked() int {
	cr.mu.Lock()
	defer cr.mu.Unlock()
	return len(cr.hosts)
}

// envkCredentialCommand prints the sha256 of the password git's credential
// machinery gets for the git server (the helper asks the platform), or nothing.
const envkCredentialCommand = `printf 'protocol=https\nhost=` + envkGitAddr + `\n\n' | git credential fill 2>/dev/null | sed -n 's/^password=//p' | tr -d '\n' | sha256sum | cut -c1-64`

// envkPressure fills the guest's RAM until what could be swapped or written
// back is: a tmpfs file of what it allows, a second hog of anonymous memory,
// and then a sync. It reports what each really held (file_mb, hog_mb) next to
// what was asked (file_want_mb, hog_want_mb), because a dd or an awk that
// failed must not pass for pressure.
const envkPressure = `kb=$(awk '/MemAvailable/ {print int($2 * 0.6)}' /proc/meminfo)
shm=$(df -m --output=size /dev/shm | tail -n 1 | tr -d ' ')
want=$((kb / 1024))
[ "$want" -gt $((shm * 9 / 10)) ] && want=$((shm * 9 / 10))
dd if=/dev/urandom of=/dev/shm/envk-pressure bs=1M count="$want" status=none 2>/dev/null
echo "file_want_mb=$want"
echo "file_mb=$(( $(stat -c %s /dev/shm/envk-pressure 2>/dev/null || echo 0) / 1048576 ))"
echo hog_want_mb=400
awk 'BEGIN { s = "x"; while (length(s) < 1048576) s = s s; n = 0; for (i = 0; i < 400; i++) { a[i] = s i; n++ }; print "hog_mb=" n; system("sleep 4") }'
sync
rm -f /dev/shm/envk-pressure
sync
echo pressure-done`

// envkCheckPressure fails the test unless the pressure held at least 90% of
// what it asked, for the file and for the hog.
func envkCheckPressure(t *testing.T, out string) {
	t.Helper()
	got := map[string]int{}
	for line := range strings.SplitSeq(out, "\n") {
		if key, value, ok := strings.Cut(strings.TrimSpace(line), "="); ok {
			if n, err := strconv.Atoi(value); err == nil {
				got[key] = n
			}
		}
	}
	if !strings.Contains(out, "pressure-done") {
		t.Fatalf("the memory pressure did not finish: %q", out)
	}
	for _, p := range [][2]string{{"file_mb", "file_want_mb"}, {"hog_mb", "hog_want_mb"}} {
		if want := got[p[1]]; want < 100 || got[p[0]]*10 < want*9 {
			t.Fatalf("the memory pressure held %d MiB (%s), asked %d MiB (%s): not enough pressure; output %q", got[p[0]], p[0], want, p[1], out)
		}
	}
	t.Logf("memory pressure: %v", got)
}

// envkStopVM stops id and fails the test unless it is STOPPED.
func envkStopVM(t *testing.T, c nodev1.NodeClient, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	vm, err := c.StopVM(ctx, &nodev1.StopVMRequest{SandboxId: id, GraceSeconds: 20})
	if err != nil || vm.GetState() != nodev1.VMState_VM_STATE_STOPPED {
		t.Fatalf("StopVM %s: %v, %v", id, vm.GetState(), err)
	}
}

// TestKVMEnvNotOnDisk: a value planted by the test is in a variable, a secret
// file and a git credential; Exec, a detached process and an SSH session use
// it; the guest is put under memory pressure and synced; a local snapshot and
// one to the object store are saved and restored; the VMs stop. Neither the
// value nor its base64 form is then in the raw disk, in any chunk of the object
// store (decoded), in the whole node data directory, in the node's log at
// debug level, or in the restored VMs' disks. The search proves itself: an
// ordinary file with another planted value, written by the guest and synced,
// is found in the raw disk, in the decoded chunks and in the restored disks.
// The commands print hashes only, as captured output is stored by design.
// Only KVM shows what a real guest keeps in swap, page cache and disk.
func TestKVMEnvNotOnDisk(t *testing.T) {
	imageDir, imageID := envkRequire(t)
	n := envkNewNode(t, imageDir, imageID, "eo")
	c := n.client
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Minute)
	defer cancel()
	values := map[string]string{
		"variable": envkRandom(t, 24), "file": envkRandom(t, 24), "git credential": envkRandom(t, 24),
		"control": envkRandom(t, 24),
	}
	const control = "control"

	id := n.create(t, true, nil)
	envkPut(t, c, id, envkShowPath, []byte(envkShowScript))
	creds := envkServeCredentials(t, c, values["git credential"])
	envkApply(t, c, &nodev1.ApplyEnvironmentRequest{
		SandboxId: id, Revision: 1, OpenIngress: true, GitCredentials: true,
		Env:   map[string]string{"ENVK_SECRET": values["variable"]},
		Files: []*nodev1.SecretFile{{Path: ".envk/token", Contents: []byte(values["file"])}},
	})
	a := n.access(ctx, t, id)
	n.tp.waitReachable(t, net.JoinHostPort(a.ssh.GetHost(), a.port), true, 2*time.Minute)

	want := map[string]string{
		"ENVK_SECRET": envkSum([]byte(values["variable"])), "@.envk/token": envkSum([]byte(values["file"])),
	}
	show := "bash " + envkShowPath + " ENVK_SECRET @.envk/token"
	wantCredential := envkSum([]byte(values["git credential"]))

	// Exec.
	envkWantShow(t, "Exec", envkParseShow(envkExec(t, c, id, show, nil).Stdout), want)
	// The helper's first answer may precede the registration of the stream.
	if err := envkWait(ctx, time.Minute, "the git credential through Exec", func() bool {
		return strings.TrimSpace(envkExec(t, c, id, envkCredentialCommand, nil).Stdout) == wantCredential
	}); err != nil {
		t.Fatal(err)
	}
	// A detached process, captured: it uses the values and prints hashes.
	cmd := outkProcess(t, c, id, 1, show+"; "+envkCredentialCommand+"; sleep 1", 0)
	outkPoll(t, 2*time.Minute, "the detached process to end", func() bool {
		r, err := c.ReadCommandOutput(ctx, &nodev1.ReadCommandOutputRequest{SandboxId: id, CommandId: cmd, Stream: outkStdout, Offset: 1 << 20})
		return err == nil && r.GetDone()
	})
	data, _, _ := outkReadAll(t, c, id, cmd, outkStdout)
	envkWantShow(t, "a detached process", envkParseShow(string(data)), want)
	if !strings.Contains(string(data), wantCredential) {
		t.Errorf("a detached process did not get the git credential: %q", data)
	}
	// An SSH session, with and without a terminal.
	for _, tty := range []bool{false, true} {
		res := n.sshCommand(t, a, tty, map[bool]string{false: show + "; " + envkCredentialCommand}[tty], map[bool]string{true: show + "; " + envkCredentialCommand + "; exit\n"}[tty])
		envkWantShow(t, fmt.Sprintf("SSH (terminal %v)", tty), envkParseShow(res.Stdout), want)
		if !strings.Contains(res.Stdout, wantCredential) {
			t.Errorf("SSH (terminal %v) did not get the git credential", tty)
		}
	}
	if creds.asked() == 0 {
		t.Error("the platform was never asked for a git credential")
	}

	// The control: an ordinary file the guest writes and syncs.
	envkPut(t, c, id, "envk-ordinary.txt", []byte("ordinary "+values[control]+"\n"))
	envkExec(t, c, id, "sync", nil)

	// Memory pressure, then sync.
	envkCheckPressure(t, envkExec(t, c, id, envkPressure, nil).Stdout)
	envkWantShow(t, "after the pressure", envkParseShow(envkExec(t, c, id, show, nil).Stdout), want)

	// A local snapshot, one to the object store, a restore of each.
	snap := "envk-" + id
	if _, err := c.SaveSnapshot(ctx, &nodev1.SaveSnapshotRequest{SandboxId: id, SnapshotId: snap}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	t.Cleanup(func() {
		_, _ = c.DeleteSnapshot(context.Background(), &nodev1.DeleteSnapshotRequest{SnapshotId: snap})
	})
	gen, err := c.SnapshotVM(ctx, &nodev1.SnapshotVMRequest{SandboxId: id, ChainId: uuid.NewV7().String(), Generation: 0})
	if err != nil {
		t.Fatalf("SnapshotVM: %v", err)
	}
	restore := func(req *nodev1.CreateVMRequest) string {
		t.Helper()
		req.SandboxId = ids.Sandbox()
		req.Resources = &nodev1.Resources{Vcpus: 2, MemoryMib: 2048, DiskGib: 10}
		n.tp.track(req.SandboxId)
		if _, err := c.CreateVM(ctx, req); err != nil {
			t.Fatalf("CreateVM (restore): %v", err)
		}
		t.Cleanup(func() { n.deleteVM(t, req.SandboxId) })
		return req.SandboxId
	}
	local := restore(&nodev1.CreateVMRequest{FromSnapshot: snap})
	remote := restore(&nodev1.CreateVMRequest{FromManifest: gen.GetManifestKey(), Eager: true})
	for _, copyID := range []string{local, remote} {
		res := envkExec(t, c, copyID, "cat envk-ordinary.txt; echo \"${ENVK_SECRET-unset}\"; ls -A .envk 2>&1 | head -c 100", nil)
		if !strings.Contains(res.Stdout, "ordinary "+values[control]) || strings.Contains(res.Stdout, values["variable"]) {
			t.Errorf("a restored VM reads %d bytes that are not its disk's ordinary file and no environment", len(res.Stdout))
		}
	}

	// Stop every VM; what they wrote is on their disks now.
	for _, vmID := range []string{id, local, remote} {
		envkStopVM(t, c, vmID)
	}

	disks := map[string]string{"the raw disk": id, "the disk of the local restore": local, "the disk of the object store restore": remote}
	for what, vmID := range disks {
		sc := newEnvkScanner(values)
		if err := sc.scanFile(n.rawDisk(t, vmID)); err != nil {
			t.Fatalf("scan %s: %v", what, err)
		}
		sc.want(t, what, control)
		sc.wantNot(t, what, control)
	}
	sc := newEnvkScanner(values)
	chunks, err := sc.scanStore(n.cfg.StoreDir)
	if err != nil {
		t.Fatalf("scan the object store: %v", err)
	}
	if chunks == 0 {
		t.Error("the object store holds no chunk: nothing was searched")
	}
	sc.want(t, "the decoded chunks of the object store", control)
	sc.wantNot(t, "the object store", control)

	sc = newEnvkScanner(values)
	files, err := sc.scanTree(n.tp.dataDir)
	if err != nil {
		t.Fatalf("scan the data directory: %v", err)
	}
	t.Logf("scanned %d files of the data directory and %d chunks", files, chunks)
	sc.want(t, "the node data directory", control)
	sc.wantNot(t, "the node data directory", control)

	sc = newEnvkScanner(values)
	if err := sc.scanFile(n.logPath()); err != nil {
		t.Fatalf("scan the node's log: %v", err)
	}
	sc.wantNot(t, "the node's log at debug level")
}

// envkCloneCommand clones the test repository into dir trusting only the
// test's CA, bounded, and prints the commit and the remote URL a clone has.
func envkCloneCommand(g *envkGit, dir string) string {
	return fmt.Sprintf("GIT_SSL_CAINFO=/home/user/envk-ca.pem timeout 60 git clone -q %s %s && git -C %s rev-parse HEAD && git -C %s config --get remote.origin.url",
		g.URL, dir, dir, dir)
}

// TestKVMGitCredential: git over https against a server of the test (its own
// CA, which the guest trusts for this test only, and basic auth with a
// planted token that the test hands out to the guest's helper the way the
// server does). With access on, `git clone` works in Exec and over SSH. With
// access off it fails within a bound, without waiting for a terminal, and says
// so on stderr, and the platform is not asked. A token the server refuses
// fails the clone. The token is nowhere on the guest's disk (no
// ~/.git-credentials, no URL with it in .git/config, not in the raw disk) and
// not in the node's log. It needs KVM: the guest's git, TLS and helper.
func TestKVMGitCredential(t *testing.T) {
	imageDir, imageID := envkRequire(t)
	n := envkNewNode(t, imageDir, imageID, "eg")
	c := n.client
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Minute)
	defer cancel()
	token := "tok-" + envkRandom(t, 24)
	control := envkRandom(t, 24)
	srv := n.gitServer(t, token)
	creds := envkServeCredentials(t, c, token)

	id := n.create(t, true, nil)
	envkPut(t, c, id, "envk-ca.pem", srv.CA)
	envkPut(t, c, id, "envk-ordinary.txt", []byte("ordinary "+control+"\n"))
	envkExec(t, c, id, "sync", nil)
	apply := func(rev uint64, access, open bool) {
		t.Helper()
		envkApply(t, c, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: rev, GitCredentials: access, OpenIngress: open,
			Env: map[string]string{"ENVK_REV": fmt.Sprint(rev)}})
	}
	apply(1, true, true)
	a := n.access(ctx, t, id)
	n.tp.waitReachable(t, net.JoinHostPort(a.ssh.GetHost(), a.port), true, 2*time.Minute)

	clone := func(how string, res envkResult) {
		t.Helper()
		lines := strings.Fields(res.Stdout)
		if res.Exit != 0 || len(lines) != 2 || lines[0] != srv.Head || lines[1] != srv.URL {
			t.Errorf("%s: clone exits %d with %q (%s), want the commit %s and the plain URL", how, res.Exit, res.Stdout, res.Stderr, srv.Head)
		}
	}
	// Access on. The first call may precede the registration of the stream.
	var execRes *nodetest.Result
	if err := envkWait(ctx, time.Minute, "the first clone", func() bool {
		execRes = envkExec(t, c, id, envkCloneCommand(srv, "clone-exec"), nil)
		if execRes.Exit.GetExitCode() == 0 {
			return true
		}
		envkExec(t, c, id, "rm -rf clone-exec", nil)
		return false
	}); err != nil {
		t.Fatalf("%v (stderr %q)", err, execRes.Stderr)
	}
	clone("Exec", envkResult{Stdout: execRes.Stdout, Stderr: execRes.Stderr})
	clone("SSH", n.sshCommand(t, a, false, envkCloneCommand(srv, "clone-ssh"), ""))
	if creds.asked() == 0 {
		t.Error("the platform was never asked for the credential")
	}

	// Access off: it fails, does not wait for a terminal, and says why on stderr.
	asked := creds.asked()
	apply(2, false, false)
	saysWhy := func(stderr string) bool {
		lower := strings.ToLower(stderr)
		for _, word := range []string{"username", "authentication", "credential", "terminal", "could not read"} {
			if strings.Contains(lower, word) {
				return true
			}
		}
		return false
	}
	begin := time.Now()
	res := envkExec(t, c, id, envkCloneCommand(srv, "off-exec"), nil)
	if took := time.Since(begin); res.Exit.GetExitCode() == 0 || took > 45*time.Second || !saysWhy(res.Stderr) {
		t.Errorf("a clone without access (Exec): exit %d after %v, stderr %q; want a failure within 45 s that says why", res.Exit.GetExitCode(), took, res.Stderr)
	}
	begin = time.Now()
	off := n.sshCommand(t, a, false, envkCloneCommand(srv, "off-ssh"), "")
	if took := time.Since(begin); off.Exit == 0 || took > 45*time.Second || !saysWhy(off.Stderr) {
		t.Errorf("a clone without access (SSH): exit %d after %v, stderr %q; want a failure within 45 s that says why", off.Exit, took, off.Stderr)
	}
	if creds.asked() != asked {
		t.Errorf("the guest asked the platform %d times although git access is off", creds.asked()-asked)
	}

	// Access on, a token the server refuses: the platform is asked, the clone fails.
	apply(3, true, false)
	asked = creds.asked()
	creds.set("wrong-" + envkRandom(t, 16))
	if res := envkExec(t, c, id, envkCloneCommand(srv, "wrong-exec"), nil); res.Exit.GetExitCode() == 0 {
		t.Error("a clone with a token the server refuses worked")
	}
	if creds.asked() == asked {
		t.Error("the refused clone never asked the platform: it failed for another reason")
	}
	creds.set(token)

	// Nothing of it on the guest's disk.
	res = envkExec(t, c, id, `test ! -e ~/.git-credentials && echo no-credentials-file
if git -C clone-exec config --list --local | grep -qiE 'x-access|password'; then echo config-has-credentials; else echo config-clean; fi`, nil)
	if !strings.Contains(res.Stdout, "no-credentials-file") || !strings.Contains(res.Stdout, "config-clean") {
		t.Errorf("a credential is on the guest's disk: %q", res.Stdout)
	}
	envkPut(t, c, id, "envk-ordinary-2.txt", []byte("ordinary "+control+"\n"))
	envkExec(t, c, id, "sync", nil)
	envkStopVM(t, c, id)
	sc := newEnvkScanner(map[string]string{"token": token, "control": control})
	if err := sc.scanFile(n.rawDisk(t, id)); err != nil {
		t.Fatalf("scan the raw disk: %v", err)
	}
	sc.want(t, "the raw disk", "control")
	sc.wantNot(t, "the raw disk", "control")
	sc = newEnvkScanner(map[string]string{"token": token})
	if err := sc.scanFile(n.logPath()); err != nil {
		t.Fatalf("scan the node's log: %v", err)
	}
	sc.wantNot(t, "the node's log at debug level")
}

// TestKVMOldGuest: a VM from an image older than the environment (see the
// variable in the file's comment). ApplyEnvironment with a revision is
// UNIMPLEMENTED and leaves the VM as it was, hold included; revision 0 opens
// the ingress; the capture of an Exec and of a detached process is complete;
// the VM reports revision 0. It needs KVM and that image: only a guest agent
// that predates the environment shows the node's side of the fallback.
func TestKVMOldGuest(t *testing.T) {
	imageDir, imageID := envkRequire(t)
	oldDir := os.Getenv("BBRAFT_TEST_OLD_IMAGE_DIR")
	if oldDir == "" {
		if os.Getenv("BBRAFT_TEST_REQUIRE_ALL") == "1" {
			t.Fatal("BBRAFT_TEST_OLD_IMAGE_DIR is not set: no image older than the environment")
		}
		t.Skip("set BBRAFT_TEST_OLD_IMAGE_DIR to a collection holding an image older than the environment")
	}
	allowUnpinned, err := kvmNetUnpinnedOptIn()
	if err != nil {
		t.Fatal(err)
	}
	oldID := kvmNetPickImage(t, oldDir, allowUnpinned)
	if oldID == imageID && oldDir == imageDir {
		t.Fatalf("BBRAFT_TEST_OLD_IMAGE_DIR holds the image of the other tests, %s", oldID)
	}
	// The older image is read from a cold disk on a fresh test machine: the
	// node's verify of it (hashing, qemu-img) gets envkColdReadyWait. Its size
	// and the helper's time to readiness go to the log, with the node's
	// "image verified" line, to compare with the round's disk baseline.
	base, err := os.Stat(filepath.Join(oldDir, oldID, "root.qcow2"))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("older image %s: root.qcow2 is %d bytes (%.1f GiB)", oldID, base.Size(), float64(base.Size())/(1<<30))
	n := envkNewNodeWithin(t, oldDir, oldID, "ed", envkColdReadyWait)
	c := n.client
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	id := n.create(t, true, nil)

	state := func(when string, held bool) {
		t.Helper()
		vm, err := c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
		if err != nil {
			t.Fatalf("GetVM: %v", err)
		}
		if vm.GetEnvironmentRevision() != 0 || vm.GetIngressHeld() != held {
			t.Errorf("%s: revision %d, ingress held %v; want 0 and %v", when, vm.GetEnvironmentRevision(), vm.GetIngressHeld(), held)
		}
	}
	state("a fresh VM of the old image", true)
	_, err = c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{
		SandboxId: id, Revision: 5, Env: map[string]string{"A": "1"}, OpenIngress: true,
		Files: []*nodev1.SecretFile{{Path: "f", Contents: []byte("x")}},
	})
	if status.Code(err) != codes.Unimplemented {
		t.Errorf("ApplyEnvironment with a revision: %v, want UNIMPLEMENTED", err)
	}
	state("after UNIMPLEMENTED, with open_ingress in the request", true)
	if res := envkExec(t, c, id, `echo "${A-unset}"; test -e f && echo file || echo nofile`, nil); res.Stdout != "unset\nnofile\n" {
		t.Errorf("the refused call changed the VM: %q", res.Stdout)
	}
	if err := n.dialSSH(ctx, t, n.access(ctx, t, id).ssh); err == nil {
		t.Error("an SSH connection reached the held VM of the old image")
	}
	res, err := c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{SandboxId: id, OpenIngress: true})
	if err != nil || res.GetRevision() != 0 {
		t.Errorf("revision 0 with open_ingress: %v, %v", res, err)
	}
	state("after revision 0", false)
	if err := n.dialSSH(ctx, t, n.access(ctx, t, id).ssh); err != nil {
		t.Errorf("after the open: %v", err)
	}

	// Capture of an Exec and of a detached process is complete.
	const n0, n1 = 1<<20 + 5, 256<<10 + 13
	want0, want1 := outkPattern(0, n0), outkPattern(1, n1)
	execCmd := outkCommandID()
	exec, err := nodetest.Exec(ctx, c, &nodev1.ExecRequest{
		SandboxId: id, Command: outkBoth(n0, n1) + "; exit 7", CommandId: execCmd, TimeoutSeconds: 300,
		Capture: &nodev1.Capture{Enabled: true},
	})
	if err != nil || exec.Exit.GetExitCode() != 7 {
		t.Fatalf("Exec: %v, %v", exec, err)
	}
	procCmd := outkProcess(t, c, id, 1, outkBoth(n0, n1)+"; exit 3", 0)
	outkPoll(t, 5*time.Minute, "the detached process to end", func() bool {
		r, err := c.ReadCommandOutput(ctx, &nodev1.ReadCommandOutputRequest{SandboxId: id, CommandId: procCmd, Stream: outkStdout, Offset: n0})
		return err == nil && r.GetDone()
	})
	for _, tc := range []struct {
		name, cmd string
		stream    nodev1.OutputStream
		want      []byte
	}{
		{"Exec stdout", execCmd, outkStdout, want0}, {"Exec stderr", execCmd, outkStderr, want1},
		{"process stdout", procCmd, outkStdout, want0}, {"process stderr", procCmd, outkStderr, want1},
	} {
		got, size, done := outkReadAll(t, c, id, tc.cmd, tc.stream)
		outkWantBytes(t, tc.name, got, tc.want)
		if size != int64(len(tc.want)) || !done {
			t.Errorf("%s: size %d done %v, want %d and done", tc.name, size, done, len(tc.want))
		}
	}
	state("at the end", false)

	// It knows nothing of process lists: the call says so, and the samples
	// leave the VM out instead of failing for all.
	if _, err := c.ListProcesses(ctx, &nodev1.ListProcessesRequest{SandboxId: id}); status.Code(err) != codes.Unimplemented {
		t.Errorf("ListProcesses of the old guest: %v, want UNIMPLEMENTED", err)
	}
	if st, err := c.SandboxStats(ctx, &nodev1.SandboxStatsRequest{}); err != nil || len(st.GetSamples()) != 0 {
		t.Errorf("SandboxStats with only the old guest: %v, %v", st, err)
	}
}

// TestKVMEnvFullDisk: a start must never end with the ingress held for good.
// With the guest's root disk full (filled as root) an apply with a variable
// and a file under a new directory of the home directory succeeds, the file is
// skipped as NOT_WRITABLE, the variable is in force, the ingress is open by
// that very call and a real SSH login works and sees the variable. A second
// VM, with the same full disk, is opened by revision 0 alone. It needs KVM: a
// full disk of a real guest and sshd.
func TestKVMEnvFullDisk(t *testing.T) {
	imageDir, imageID := envkRequire(t)
	n := envkNewNode(t, imageDir, imageID, "ef")
	c := n.client
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()

	// fullVM is a held VM with a key, whose root disk is then full.
	fullVM := func() (string, *envkAccess) {
		t.Helper()
		id := n.create(t, true, nil)
		// The key goes in while there is room.
		a := n.access(ctx, t, id)
		if err := n.dialSSH(ctx, t, a.ssh); err == nil {
			t.Fatal("an SSH connection reached the held VM")
		}
		fill := `sudo -n sh -c 'n=$(df --output=avail -B1 / | tail -n 1); fallocate -l "$n" /envk-fill.bin; dd if=/dev/zero of=/envk-fill-2.bin bs=1M 2>/dev/null; true'; sync; df --output=avail -B1 / | tail -n 1`
		res := envkExec(t, c, id, fill, nil)
		if left := strings.TrimSpace(res.Stdout); left != "0" {
			t.Fatalf("the disk is not full: %q left (%q)", left, res.Stderr)
		}
		return id, a
	}
	heldNow := func(id string) bool {
		t.Helper()
		vm, err := c.GetVM(ctx, &nodev1.GetVMRequest{SandboxId: id})
		if err != nil {
			t.Fatalf("GetVM: %v", err)
		}
		return vm.GetIngressHeld()
	}
	works := func(a *envkAccess, want string) {
		t.Helper()
		if err := envkWait(ctx, time.Minute, "an SSH identification", func() bool { return n.dialSSH(ctx, t, a.ssh) == nil }); err != nil {
			t.Fatal(err)
		}
		res := n.sshCommand(t, a, false, `echo "ssh-works-$((6*7))-${ENVK_FULL-unset}"`, "")
		if res.Exit != 0 || strings.TrimSpace(res.Stdout) != want {
			t.Errorf("a real SSH login on a full disk: exit %d, %q, %q; want %q", res.Exit, res.Stdout, res.Stderr, want)
		}
	}

	// The apply opens by itself.
	value := envkRandom(t, 8)
	id, a := fullVM()
	res, err := c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{
		SandboxId: id, Revision: 1, OpenIngress: true, Env: map[string]string{"ENVK_FULL": value},
		Files: []*nodev1.SecretFile{{Path: "deep/dir/file.txt", Contents: []byte("x")}},
	})
	if err != nil {
		t.Fatalf("the apply on a full disk: %v", err)
	}
	if res.GetRevision() != 1 || len(res.GetSkipped()) != 1 ||
		res.GetSkipped()[0].GetPath() != "deep/dir/file.txt" || res.GetSkipped()[0].GetReason() != nodev1.SkipReason_SKIP_REASON_NOT_WRITABLE {
		t.Errorf("the apply on a full disk answered %v, want revision 1 and deep/dir/file.txt skipped as NOT_WRITABLE", res)
	}
	if heldNow(id) {
		t.Error("the apply that asked for it did not open the ingress")
	}
	works(a, "ssh-works-42-"+value)

	// Revision 0 alone.
	id2, a2 := fullVM()
	if _, err := c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{
		SandboxId: id2, Revision: 1, Env: map[string]string{"ENVK_FULL": value},
		Files: []*nodev1.SecretFile{{Path: "deep/dir/file.txt", Contents: []byte("x")}},
	}); err != nil {
		t.Fatalf("the apply on a full disk, without open_ingress: %v", err)
	}
	if !heldNow(id2) {
		t.Fatal("an apply without open_ingress opened the ingress")
	}
	opened, err := c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{SandboxId: id2, OpenIngress: true})
	if err != nil {
		t.Fatalf("revision 0 with open_ingress on a full disk: %v", err)
	}
	if opened.GetRevision() != 1 || heldNow(id2) {
		t.Errorf("revision 0 answered revision %d (want the one in force, 1), still held %v", opened.GetRevision(), heldNow(id2))
	}
	works(a2, "ssh-works-42-"+value)
}

// TestEnvkScanner: the search for a value finds it plainly and in base64 at
// every alignment, across the border of two blocks, in a sparse file after a
// hole, in a decoded chunk of a store and across two chunks of a disk; it finds
// nothing that is not there. It runs everywhere: the KVM tests trust it.
func TestEnvkScanner(t *testing.T) {
	value := envkRandom(t, 20)
	other := envkRandom(t, 20)
	b64 := func(skip int) string {
		return base64.StdEncoding.EncodeToString([]byte(strings.Repeat("q", skip) + value))
	}
	for _, tc := range []struct {
		name string
		data func() []byte
		want bool
	}{
		{"plain", func() []byte { return []byte("..." + value + "...") }, true},
		{"base64, aligned", func() []byte { return []byte(b64(0)) }, true},
		{"base64, shifted by one", func() []byte { return []byte("xx" + b64(1)) }, true},
		{"base64, shifted by two", func() []byte { return []byte("x" + b64(2)) }, true},
		{"other value", func() []byte { return []byte(other + base64.StdEncoding.EncodeToString([]byte(other))) }, false},
		{"half of it", func() []byte { return []byte(value[:20]) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newEnvkScanner(map[string]string{"v": value})
			if err := s.scanStream(bytes.NewReader(tc.data()), "mem"); err != nil {
				t.Fatal(err)
			}
			if got := len(s.found["v"])+len(s.found["v (base64)"]) > 0; got != tc.want {
				t.Errorf("found %v, want %v", s.found, tc.want)
			}
		})
	}

	// Across the border of two blocks, at every offset around it.
	const block = 8 << 20
	for _, off := range []int{block - len(value), block - len(value)/2, block - 1, block, block + 1} {
		data := make([]byte, block+4096)
		copy(data[off:], value)
		s := newEnvkScanner(map[string]string{"v": value})
		if err := s.scanStream(bytes.NewReader(data), "mem"); err != nil {
			t.Fatal(err)
		}
		if len(s.found["v"]) == 0 {
			t.Errorf("a value at %d of a stream with blocks of %d was not found", off, block)
		}
	}

	// A file with a hole before the value, and one with the value in the first
	// block; and a tree.
	dir := t.TempDir()
	sparse := filepath.Join(dir, "sparse.raw")
	f, err := os.Create(sparse)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(64 << 20); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte(value), 40<<20+17); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if err := os.WriteFile(filepath.Join(dir, "plain.txt"), []byte("a "+other+" b"), 0o644); err != nil {
		t.Fatal(err)
	}
	s := newEnvkScanner(map[string]string{"v": value, "o": other})
	files, err := s.scanTree(dir)
	if err != nil || files != 2 {
		t.Fatalf("scanTree = %d, %v", files, err)
	}
	if got := s.found["v"]; len(got) != 1 || got[0] != sparse {
		t.Errorf("the value in a sparse file: found in %v", got)
	}
	if got := s.found["o"]; len(got) != 1 || got[0] != filepath.Join(dir, "plain.txt") {
		t.Errorf("the other value: found in %v", got)
	}
}

// TestEnvkScannerStore: the search decodes the chunks of an object store
// before it looks, and follows a manifest's chunks in disk order, so that a
// value across the border of two chunks is found; compressed objects hide it.
func TestEnvkScannerStore(t *testing.T) {
	value := envkRandom(t, 20)
	dir := t.TempDir()
	first := bytes.Repeat([]byte{'a'}, snapformat.ChunkSize)
	second := bytes.Repeat([]byte{'b'}, 1000)
	copy(first[len(first)-15:], value[:15])
	copy(second, value[15:])
	m := &snapformat.Manifest{
		Version: snapformat.Version, ChainID: uuid.NewV7().String(), SandboxID: ids.Sandbox(), Image: "img",
		DiskBytes: uint64(len(first) + len(second)), ChunkSize: snapformat.ChunkSize, CreatedAt: time.Now(),
	}
	for i, data := range [][]byte{first, second} {
		h, obj, err := snapformat.EncodeChunk(data)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Join(dir, "chunks"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "chunks", h.String()), obj, 0o644); err != nil {
			t.Fatal(err)
		}
		m.Chunks = append(m.Chunks, snapformat.Entry{Index: uint64(i), Hash: h})
	}
	enc, err := snapformat.EncodeManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	key := filepath.Join(dir, filepath.FromSlash(snapformat.ManifestKey(m.ChainID, 0)))
	if err := os.MkdirAll(filepath.Dir(key), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, enc, 0o644); err != nil {
		t.Fatal(err)
	}
	s := newEnvkScanner(map[string]string{"v": value})
	chunks, err := s.scanStore(dir)
	if err != nil || chunks != 2 {
		t.Fatalf("scanStore = %d chunks, %v", chunks, err)
	}
	places := s.found["v"]
	if len(places) != 1 || !strings.Contains(places[0], "(disk order)") {
		t.Errorf("a value across two chunks was found in %v, want only the disk-order stream", places)
	}
}

// TestEnvironmentValuesFake runs the guest-facing part of TestKVMEnvSSH and
// TestKVMEnvNotOnDisk against the fake launcher, whose guest runs the real
// guest service and real shells on the host: the values of an environment
// (quotes, newlines, empty, 128 KiB, a file with every byte) read back by hash
// through Exec and a detached process, a second revision without a variable,
// and the node's data directory and its debug log hold none of them, shown by
// a scanner that finds a control planted in the same directory. It cannot show
// SSH, a disk or a snapshot: that is KVM. BBRAFT_TEST_FAKE_NODETEST=1.
func TestEnvironmentValuesFake(t *testing.T) {
	requireFakeConformance(t)
	h := conformanceHarness(t)
	c := startNodeClient(t, h)
	id := outkCreate(t, c)
	envkPut(t, c, id, envkShowPath, []byte(envkShowScript))
	vals := newEnvkValueSet(t)
	envkApply(t, c, vals.request(id, 100, false))
	show := func(when string, without ...string) {
		t.Helper()
		want := vals.want(without...)
		envkWantShow(t, when+" through Exec", envkParseShow(envkExec(t, c, id, vals.command(), nil).Stdout), want)
		cmd := outkProcess(t, c, id, uint32(len(when)), vals.command(), 0)
		outkPoll(t, time.Minute, "the process to end", func() bool {
			r, err := c.ReadCommandOutput(t.Context(), &nodev1.ReadCommandOutputRequest{SandboxId: id, CommandId: cmd, Stream: outkStdout, Offset: 1 << 20})
			return err == nil && r.GetDone()
		})
		data, _, _ := outkReadAll(t, c, id, cmd, outkStdout)
		envkWantShow(t, when+" through a detached process", envkParseShow(string(data)), want)
	}
	show("first revision")
	envkApply(t, c, vals.request(id, 101, false, envkTricky))
	show("second revision", envkTricky)

	control := envkRandom(t, 24)
	if err := os.WriteFile(filepath.Join(h.dataDir, "envk-control.txt"), []byte(control), 0o644); err != nil {
		t.Fatal(err)
	}
	sc := newEnvkScanner(map[string]string{"tricky": vals.tricky, "big": vals.big, "secret": string(vals.secret), "control": control})
	// The fake guest keeps its environment store below vms/<id>/guest, where a
	// real one has its RAM.
	if _, err := sc.scanTreeExcept(h.dataDir, func(path string) bool {
		return filepath.Base(path) == "guest" && filepath.Base(filepath.Dir(filepath.Dir(path))) == "vms"
	}); err != nil {
		t.Fatal(err)
	}
	sc.want(t, "the data directory", "control")
	sc.wantNot(t, "the data directory", "control")
}

// TestEnvkParseShow: the lines of the show script are found in terminal output
// that has escape sequences (bracketed paste, a window title) before, between
// and after them, carriage returns, and the echo of the typed command.
func TestEnvkParseShow(t *testing.T) {
	sum := envkSum([]byte("v"))
	out := "\x1b[?2004hbash envk-show.sh A B\r\n\x1b[?2004l\rA=" + sum + "\r\n\x1b]0;title\x07B=unset\r\n" +
		"\x1b[?2004h@f=missing\r\nnot=a line\r\n@g=" + sum + "\x1b[?2004l\r\n"
	got := envkParseShow(out)
	want := map[string]string{"A": sum, "B": "unset", "@f": "missing", "@g": sum}
	if len(got) != len(want) {
		t.Errorf("parsed %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q (parsed %v)", k, got[k], v, got)
		}
	}
}
