package server

// Sharing, and what a person leaves behind when they lose the use of a
// sandbox, through the real roles: SSH keys, logins, history, memory snapshots
// and raw ports. The evidence is what the fake node has: its authorized keys,
// its disk and its publications. They need BBRAFT_TEST_DATABASE_URL (newRunEnv
// skips without it). Every helper carries the shareRun prefix.

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/binary"
	"encoding/json/v2"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/nodelink"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// shareRunHooks are what a test does around the calls of the fake node. A nil
// one does nothing.
type shareRunHooks struct {
	// add runs before AddSSHKey reaches the fake.
	add func()
	// remove answers RemoveSSHKeys in place of the fake when it returns an error.
	remove func() error
	// open runs before a call that opens the ingress.
	open func(sandboxID string)
	// apply runs before every ApplyEnvironment.
	apply func(req *nodev1.ApplyEnvironmentRequest)
	// keysExec answers the server's own command in place of its script when it
	// returns an error.
	keysExec func() error
	// unpublish answers UnpublishPort in place of the fake when it returns an
	// error.
	unpublish func() error
}

// shareRunNode is the fake node with hooks. The server's own commands run
// their script on the fake's directory, never on the machine of the test.
type shareRunNode struct {
	*nodefake.Node
	root string

	mu    sync.Mutex
	hooks shareRunHooks
}

func (n *shareRunNode) set(hooks shareRunHooks) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.hooks = hooks
}

func (n *shareRunNode) get() shareRunHooks {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.hooks
}

func (n *shareRunNode) AddSSHKey(ctx context.Context, req *nodev1.AddSSHKeyRequest) (*nodev1.SSHAccess, error) {
	if hook := n.get().add; hook != nil {
		hook()
	}
	return n.Node.AddSSHKey(ctx, req)
}

func (n *shareRunNode) RemoveSSHKeys(ctx context.Context, req *nodev1.RemoveSSHKeysRequest) (*nodev1.RemoveSSHKeysResponse, error) {
	if hook := n.get().remove; hook != nil {
		if err := hook(); err != nil {
			return nil, err
		}
	}
	return n.Node.RemoveSSHKeys(ctx, req)
}

func (n *shareRunNode) ApplyEnvironment(ctx context.Context, req *nodev1.ApplyEnvironmentRequest) (*nodev1.ApplyEnvironmentResponse, error) {
	hooks := n.get()
	if hooks.apply != nil {
		hooks.apply(req)
	}
	if hooks.open != nil && req.GetOpenIngress() {
		hooks.open(req.GetSandboxId())
	}
	return n.Node.ApplyEnvironment(ctx, req)
}

func (n *shareRunNode) UnpublishPort(ctx context.Context, req *nodev1.UnpublishPortRequest) (*nodev1.UnpublishPortResponse, error) {
	if hook := n.get().unpublish; hook != nil {
		if err := hook(); err != nil {
			return nil, err
		}
	}
	return n.Node.UnpublishPort(ctx, req)
}

func (n *shareRunNode) Exec(req *nodev1.ExecRequest, stream grpc.ServerStreamingServer[nodev1.ExecEvent]) error {
	script := req.GetEnv()["BBRAFT_SCRIPT"]
	if script == "" {
		return n.Node.Exec(req, stream)
	}
	if hook := n.get().keysExec; hook != nil {
		if err := hook(); err != nil {
			return err
		}
	}
	out, err := exec.CommandContext(stream.Context(), "/bin/bash", "--noprofile", "--norc", "-c",
		script, "script", shareRunHome(n.root, req.GetSandboxId())).Output()
	code := int32(0)
	if exit, ok := errors.AsType[*exec.ExitError](err); ok {
		code = int32(exit.ExitCode())
	} else if err != nil {
		return status.Error(codes.Internal, "the script did not run")
	}
	if err := stream.Send(&nodev1.ExecEvent{Event: &nodev1.ExecEvent_Stdout{Stdout: out}}); err != nil {
		return err
	}
	return stream.Send(&nodev1.ExecEvent{Event: &nodev1.ExecEvent_Exit_{Exit: &nodev1.ExecEvent_Exit{ExitCode: &code}}})
}

// shareRunHome is /home/user of a sandbox of the fake node with that root.
func shareRunHome(root, id string) string { return filepath.Join(root, "vms", id, "home", "user") }

// shareRunStart is accessRunStartWith on a node with hooks.
func shareRunStart(t *testing.T, tweak func(*config.Config)) (accessRun, *shareRunNode) {
	t.Helper()
	var node *shareRunNode
	r := accessRunStartNode(t, tweak, func(env *runEnv) {
		env.nodeRoot = t.TempDir()
		env.node = nodefake.New(runTestNodeID, env.nodeRoot)
		node = &shareRunNode{Node: env.node, root: env.nodeRoot}
		server := grpc.NewServer(nodelink.ServerOptions()...)
		nodev1.RegisterNodeServer(server, node)
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = nodelink.Serve(ctx, nodelink.DialConfig{
				Addr: env.listeners.Node.Addr().String(), NodeID: runTestNodeID, Token: env.nodeToken,
				Log: testLogger(), MinBackoff: 10 * time.Millisecond, MaxBackoff: 50 * time.Millisecond,
			}, server)
		}()
		t.Cleanup(func() {
			cancel()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("the node did not stop")
			}
		})
	})
	return r, node
}

// shareRunKey is a public key of its own for every seed. No private half is
// used anywhere.
func shareRunKey(seed byte) string {
	public := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{seed}, ed25519.SeedSize)).Public().(ed25519.PublicKey)
	blob := binary.BigEndian.AppendUint32(nil, uint32(len("ssh-ed25519")))
	blob = append(blob, "ssh-ed25519"...)
	blob = binary.BigEndian.AppendUint32(blob, uint32(len(public)))
	blob = append(blob, public...)
	return "ssh-ed25519 " + base64.StdEncoding.EncodeToString(blob)
}

// The keys of the two people.
var (
	shareRunPersonKey = shareRunKey(0x51)
	shareRunMateKey   = shareRunKey(0x52)
)

// shareRunAuthorized is the authorized key list of a sandbox's VM.
func shareRunAuthorized(r accessRun, id string) string {
	data, err := os.ReadFile(filepath.Join(shareRunHome(r.nodeRoot, id), ".ssh", "authorized_keys"))
	if errors.Is(err, fs.ErrNotExist) {
		return ""
	}
	if err != nil {
		r.t.Errorf("read the authorized keys: %v", err)
	}
	return string(data)
}

// shareRunAdd adds a key through the API and proves it is on the VM.
func shareRunAdd(r accessRun, key, id, public string) {
	r.t.Helper()
	got := r.do(http.MethodPost, api.PathSandboxes+"/"+id+"/sshkey", key, `{"key":"`+public+`"}`, nil)
	if got.status != http.StatusOK || !strings.Contains(shareRunAuthorized(r, id), public) {
		r.t.Fatalf("control: add an SSH key = %d %s, want 200 and the key on the VM", got.status, got.body)
	}
}

// shareRunPost sends a POST to a route of the sandbox and wants the status.
func shareRunPost(r accessRun, key, id, route, body string, want int) runResponse {
	r.t.Helper()
	got := r.do(http.MethodPost, api.PathSandboxes+"/"+id+"/"+route, key, body, nil)
	if got.status != want {
		r.t.Fatalf("%s = %d %s, want %d", route, got.status, got.body, want)
	}
	return got
}

// shareRunStop stops the sandbox with key and waits until it is stopped.
func shareRunStop(r accessRun, key, id string) {
	r.t.Helper()
	shareRunPost(r, key, id, "stop", `{}`, http.StatusAccepted)
	r.lifecycleRunWaitState(id, "archived", 15*time.Second)
}

// shareRunResume resumes the sandbox with key and waits until it is ready.
func shareRunResume(r accessRun, key, id string) {
	r.t.Helper()
	shareRunPost(r, key, id, "resume", `{}`, http.StatusAccepted)
	r.procidWaitReady(r.key, id)
}

// shareRunBody is a create in the org's wallet with that visibility.
func shareRunBody(r accessRun, visibility string) string {
	return `{"type":"small","org":"` + db.OrgWireID(r.org.ID) + `","visibility":"` + visibility + `"}`
}

// shareRunSandbox makes a ready sandbox of person in the org's wallet.
func shareRunSandbox(r accessRun, visibility string) string {
	r.t.Helper()
	id := r.create(r.key, shareRunBody(r, visibility), nil)
	r.procidWaitReady(r.key, id)
	return id
}

// shareRunWithKeys makes a shared sandbox with a key of both people on it.
func shareRunWithKeys(r accessRun) string {
	r.t.Helper()
	id := shareRunSandbox(r, "shared")
	shareRunAdd(r, r.key, id, shareRunPersonKey)
	shareRunAdd(r, r.mateKey, id, shareRunMateKey)
	return id
}

// shareRunKeyGone waits until the mate's key is off the VM and fails if the
// creator's went with it.
func shareRunKeyGone(r accessRun, id, why string) {
	r.t.Helper()
	r.waitFor(10*time.Second, "the mate's SSH key to leave the running VM: "+why, func() bool {
		return !strings.Contains(shareRunAuthorized(r, id), shareRunMateKey)
	})
	if !strings.Contains(shareRunAuthorized(r, id), shareRunPersonKey) {
		r.t.Errorf("%s: the creator's SSH key went too", why)
	}
}

// shareRunRemoveMate takes the mate out of the org.
func shareRunRemoveMate(r accessRun) {
	r.t.Helper()
	if err := r.store.RemoveMember(r.t.Context(), r.person.ID, r.org.ID, r.mate.ID); err != nil {
		r.t.Fatal(err)
	}
}

// TestRunSSHKeyOfRemovedMemberRunning: a member who is removed, leaves or is
// suspended loses their SSH key on a running sandbox at once, and the
// creator's stays.
func TestRunSSHKeyOfRemovedMemberRunning(t *testing.T) {
	for name, lose := range map[string]func(accessRun) error{
		"removed": func(r accessRun) error {
			return r.store.RemoveMember(r.t.Context(), r.person.ID, r.org.ID, r.mate.ID)
		},
		"left": func(r accessRun) error {
			return r.store.RemoveMember(r.t.Context(), r.mate.ID, r.org.ID, r.mate.ID)
		},
		"suspended": func(r accessRun) error {
			_, err := r.store.SetSuspended(r.t.Context(), r.mate.ID, true)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			r, _ := shareRunStart(t, nil)
			id := shareRunWithKeys(r)
			if err := lose(r); err != nil {
				t.Fatal(err)
			}
			shareRunKeyGone(r, id, name)
		})
	}
}

// TestRunSSHKeyOfRemovedMemberStopped: the key of a member who was removed
// while the sandbox was stopped is gone at its next start before the ingress
// opens.
func TestRunSSHKeyOfRemovedMemberStopped(t *testing.T) {
	r, node := shareRunStart(t, nil)
	id := shareRunWithKeys(r)
	shareRunStop(r, r.key, id)
	shareRunRemoveMate(r)
	if !strings.Contains(shareRunAuthorized(r, id), shareRunMateKey) {
		t.Fatal("control: the stopped sandbox's disk does not have the key")
	}

	opened := make(chan string, 16)
	node.set(shareRunHooks{open: func(sandboxID string) {
		if sandboxID == id {
			opened <- shareRunAuthorized(r, id)
		}
	}})
	shareRunResume(r, r.key, id)
	select {
	case keys := <-opened:
		if strings.Contains(keys, shareRunMateKey) {
			t.Error("the ingress opened with the removed member's SSH key in place")
		}
		if !strings.Contains(keys, shareRunPersonKey) {
			t.Error("the creator's SSH key went too")
		}
	default:
		t.Fatal("control: the start opened no ingress")
	}
}

// TestRunSSHKeyAddedWhileRemoved: a member is removed while their own sshkey
// call is on its way to the VM. The call is not answered with a success, and
// the key does not stay.
func TestRunSSHKeyAddedWhileRemoved(t *testing.T) {
	r, node := shareRunStart(t, nil)
	id := shareRunSandbox(r, "shared")
	shareRunAdd(r, r.key, id, shareRunPersonKey)

	arrived, proceed := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(proceed) })
	defer release()
	arrive := sync.OnceFunc(func() { close(arrived) })
	node.set(shareRunHooks{add: func() {
		arrive()
		<-proceed
	}})

	type sent struct {
		response runResponse
		err      error
	}
	done := make(chan sent, 1)
	go func() {
		response, err := orgPersonalRunSend(r, http.MethodPost, api.PathSandboxes+"/"+id+"/sshkey", r.mateKey,
			`{"key":"`+shareRunMateKey+`"}`)
		done <- sent{response, err}
	}()
	select {
	case <-arrived:
	case got := <-done:
		t.Fatalf("control: the call ended before it reached the node: %d %s, %v", got.response.status, got.response.body, got.err)
	case <-time.After(10 * time.Second):
		t.Fatal("control: the call did not reach the node")
	}
	shareRunRemoveMate(r)
	release()
	got := <-done
	if got.err != nil {
		t.Fatal(got.err)
	}
	if got.response.status == http.StatusOK {
		t.Error("the sshkey call of a removed member was answered with a success")
	}
	shareRunKeyGone(r, id, "added while the member was removed")
}

// TestRunSSHKeyRemovalFallback: when the guest cannot remove one key, because
// it predates the call or because a symbolic link is in the way, the whole key
// file goes: at once on a running sandbox, before the ingress opens on a
// stopped one. A link goes itself, what it points to stays.
func TestRunSSHKeyRemovalFallback(t *testing.T) {
	for _, answer := range []struct {
		name string
		code codes.Code
		link string // what is made a symbolic link, "" nothing
	}{
		{"old guest", codes.Unimplemented, ""},
		{"linked key file", codes.InvalidArgument, ".ssh/authorized_keys"},
		{"linked directory", codes.InvalidArgument, ".ssh"},
	} {
		for _, running := range []bool{true, false} {
			name := answer.name + "/stopped"
			if running {
				name = answer.name + "/running"
			}
			t.Run(name, func(t *testing.T) {
				r, node := shareRunStart(t, nil)
				id := shareRunWithKeys(r)
				home := shareRunHome(r.nodeRoot, id)
				target := ""
				if answer.link != "" {
					target = filepath.Join(home, "elsewhere")
					if err := os.Rename(filepath.Join(home, answer.link), target); err != nil {
						t.Fatal(err)
					}
					if err := os.Symlink(target, filepath.Join(home, answer.link)); err != nil {
						t.Fatal(err)
					}
				}
				var openedWithKey bool
				var mu sync.Mutex
				node.set(shareRunHooks{
					remove: func() error { return status.Error(answer.code, "planted answer") },
					open: func(string) {
						mu.Lock()
						defer mu.Unlock()
						openedWithKey = openedWithKey || strings.Contains(shareRunAuthorized(r, id), shareRunMateKey)
					},
				})
				if running {
					shareRunRemoveMate(r)
					r.waitFor(10*time.Second, "the key file to go", func() bool { return shareRunAuthorized(r, id) == "" })
				} else {
					shareRunStop(r, r.key, id)
					shareRunRemoveMate(r)
					shareRunResume(r, r.key, id)
				}
				mu.Lock()
				defer mu.Unlock()
				if openedWithKey {
					t.Error("the ingress opened with the removed member's SSH key in place")
				}
				if keys := shareRunAuthorized(r, id); keys != "" {
					t.Error("the key file is still there")
				}
				if target != "" {
					if _, err := os.Lstat(target); err != nil {
						t.Errorf("what the link pointed to: %v, want it left alone", err)
					}
				}
			})
		}
	}
}

// TestRunSSHKeyRemovalImpossible: when neither the guest's call nor the command
// removes the key, a running sandbox is stopped and a stopped one does not
// open.
func TestRunSSHKeyRemovalImpossible(t *testing.T) {
	r, node := shareRunStart(t, nil)
	id := shareRunWithKeys(r)
	opened := make(chan struct{}, 16)
	node.set(shareRunHooks{
		remove:   func() error { return status.Error(codes.Unimplemented, "planted answer") },
		keysExec: func() error { return status.Error(codes.Internal, "planted failure") },
		open:     func(string) { opened <- struct{}{} },
	})
	shareRunRemoveMate(r)
	r.lifecycleRunWaitState(id, "archived", 30*time.Second)

	shareRunPost(r, r.key, id, "resume", `{}`, http.StatusAccepted)
	r.waitFor(30*time.Second, "the refused start to end", func() bool {
		row, err := r.store.Sandbox(t.Context(), r.org.ID, id)
		return err == nil && (row.State == db.StateArchived || row.State == db.StateError)
	})
	if len(opened) != 0 {
		t.Error("the ingress opened although the removed member's SSH key could not be removed")
	}
}

// TestRunUnshareRemovesKeys: unshare takes the teammates' keys off the running
// sandbox, never the creator's, and closes the sandbox to them at once.
func TestRunUnshareRemovesKeys(t *testing.T) {
	r, _ := shareRunStart(t, nil)
	id := shareRunWithKeys(r)
	shareRunPost(r, r.mateKey, id, "unshare", "", http.StatusForbidden)
	shareRunPost(r, r.key, id, "unshare", "", http.StatusOK)
	got := shareRunPost(r, r.mateKey, id, "commands", `{"command":"true"}`, http.StatusForbidden)
	if code := accessRunCode(t, got); code != apierr.CodeSandboxPrivate {
		t.Errorf("a teammate's command after unshare is refused with %q, want %q", code, apierr.CodeSandboxPrivate)
	}
	shareRunKeyGone(r, id, "unshare")
}

// shareRunPlanted are the logins the creator leaves in a sandbox's home, by
// file. Every value holds "planted-", and what is not a login holds "kept-".
var shareRunPlanted = map[string]string{
	".aws/credentials": "[default]\naws_secret_access_key = planted-aws\n",
	".git-credentials": "https://bot:planted-git@git.example.com\n",
	".npmrc":           "//registry.example/:_authToken=planted-npm\ncolor=kept-npm\n",
	// Git's own places for a login, in the global configuration and in a
	// repository: a rewrite rule, a header and the address of a remote.
	".gitconfig": "[user]\n\tname = kept-name\n" +
		"[url \"https://planted-global-token@git.example.com/\"]\n\tinsteadOf = https://git.example.com/\n" +
		"[http]\n\textraHeader = Authorization: Bearer planted-global-header\n",
	"repo/.git/config": "[core]\n\tbare = false\n[remote \"origin\"]\n" +
		"\turl = https://planted-remote-token@git.example.com/kept-owner/repo.git\n" +
		"\tpushurl = https://planted-push-token@git.example.com/kept-owner/repo.git\n" +
		"[url \"https://planted-repo-token@git.example.com/\"]\n\tinsteadOf = https://git.example.com/\n" +
		"[http \"https://git.example.com/\"]\n\textraHeader = Authorization: Basic planted-repo-header\n",
}

// shareRunFind lists the files of the sandbox's VM that hold text, in its home
// and in the memory of its secret files.
func shareRunFind(r accessRun, id, text string) []string {
	r.t.Helper()
	var found []string
	root := filepath.Join(r.nodeRoot, "vms", id)
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}
		data, err := os.ReadFile(path)
		if err == nil && bytes.Contains(data, []byte(text)) {
			rel, _ := filepath.Rel(root, path)
			found = append(found, rel)
		}
		return err
	})
	if err != nil {
		r.t.Fatal(err)
	}
	slices.Sort(found)
	return found
}

// TestRunSharePlantedLogins: a sandbox that holds its creator's logins is
// shared, and a teammate starts it. None of the logins is on its disk or in its
// environment then, and nobody but the creator could use it before.
func TestRunSharePlantedLogins(t *testing.T) {
	r, _ := shareRunStart(t, nil)
	if _, err := r.store.PutGitCredential(t.Context(), r.mate.ID, "git.example.com", "bot", orgPersonalRunGitToken); err != nil {
		t.Fatal(err)
	}
	orgPersonalRunEnvironment(r, r.mateKey, "", "mine",
		`{"envContents":"FROM_ENVIRONMENT=planted-variable\n","secretFiles":[{"path":".config/app/key","contents":"planted-file"}]}`)
	id := r.create(r.mateKey, `{"type":"small","org":"`+db.OrgWireID(r.org.ID)+
		`","environment":"mine","visibility":"private","env":{"OWN":"planted-own"}}`, nil)
	r.procidWaitReady(r.mateKey, id)
	home := shareRunHome(r.nodeRoot, id)
	for name, contents := range shareRunPlanted {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(home, name)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(home, name), []byte(contents), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if found := shareRunFind(r, id, "planted-"); len(found) != len(shareRunPlanted)+1 {
		t.Fatalf("control: the logins are in %q, want the %d planted files and the secret file", found, len(shareRunPlanted))
	}
	if env, _ := r.node.Environment(id); env.Env["OWN"] != "planted-own" || env.Env["FROM_ENVIRONMENT"] != "planted-variable" {
		t.Fatal("control: the creator's variables are not in the sandbox")
	}
	if status, token := orgPersonalRunGit(r, id); status != http.StatusOK || !token {
		t.Fatalf("control: git credential in the creator's sandbox = %d, want 200 with the token", status)
	}

	shared := shareRunPost(r, r.mateKey, id, "share", "", http.StatusOK)
	var answer struct {
		RestartRequired bool `json:"restartRequired"`
	}
	if err := json.Unmarshal(shared.body, &answer); err != nil || !answer.RestartRequired {
		t.Errorf("share of a running sandbox with logins says %s, want restartRequired", shared.body)
	}
	early := shareRunPost(r, r.key, id, "commands", `{"command":"env"}`, http.StatusForbidden)
	if code := accessRunCode(t, early); code != apierr.CodeSandboxPrivate {
		t.Errorf("a teammate's command before the restart is refused with %q, want %q", code, apierr.CodeSandboxPrivate)
	}

	shareRunStop(r, r.mateKey, id)
	shareRunResume(r, r.key, id)
	if _, result := r.lifecycleRunCommand(id, "env"); strings.Contains(result.Stdout, "planted-") {
		t.Error("a teammate's command has a login of the creator in its environment")
	}
	if env, _ := r.node.Environment(id); len(env.Env) != 0 || len(env.Files) != 0 || env.GitCredentials {
		t.Errorf("the restarted sandbox has %d variables, %d secret files and git credentials %v, want none",
			len(env.Env), len(env.Files), env.GitCredentials)
	}
	if status, token := orgPersonalRunGit(r, id); status == http.StatusOK || token {
		t.Errorf("git credential in the shared sandbox = %d, want none", status)
	}
	if found := shareRunFind(r, id, "planted-"); len(found) != 0 {
		t.Errorf("the creator's logins are still in %q", found)
	}
	for _, name := range []string{".npmrc", ".gitconfig", "repo/.git/config"} {
		if data, err := os.ReadFile(filepath.Join(home, name)); err != nil || !bytes.Contains(data, []byte("kept-")) {
			t.Errorf("%s lost what is no login: %v", name, err)
		}
	}
	// A remote keeps its address and loses the login in it.
	repository, err := os.ReadFile(filepath.Join(home, "repo/.git/config"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range []string{
		"\n\turl = https://git.example.com/kept-owner/repo.git\n",
		"\n\tpushurl = https://git.example.com/kept-owner/repo.git\n",
	} {
		if !bytes.Contains(repository, []byte(line)) {
			t.Errorf("the repository's remote does not read %q after the wipe", strings.TrimSpace(line))
		}
	}
	row, err := r.store.Sandbox(t.Context(), r.org.ID, id)
	if err != nil || row.HoldsCreatorLogins || row.WipePending || !row.NoEnv {
		t.Errorf("after the wiped start: holds logins %v, wipe pending %v, no env %v, %v",
			row.HoldsCreatorLogins, row.WipePending, row.NoEnv, err)
	}
}

// shareRunOption is the share with the wipe option.
func shareRunOption(r accessRun, key, id string) runResponse {
	r.t.Helper()
	path := strings.Replace(api.PathSandboxShareOptions, "{"+api.ParamSandboxID+"}", id, 1)
	got := r.do(http.MethodPost, path, key, `{"wipe":true}`, nil)
	if got.status != http.StatusOK {
		r.t.Fatalf("share with the wipe option = %d %s, want 200", got.status, got.body)
	}
	return got
}

// TestRunShareWipeOption: a login that the creator typed in by hand is not the
// server's to know. The plain share leaves it for the others to read; with the wipe
// option nobody else uses the sandbox until a start has wiped it, also when it was
// shared before, and the SSH keys of the others leave it at once.
func TestRunShareWipeOption(t *testing.T) {
	for _, sharedFirst := range []bool{false, true} {
		name := "private"
		if sharedFirst {
			name = "shared before"
		}
		t.Run(name, func(t *testing.T) {
			// The sweep also removes keys that are due: only the share's own job is
			// in time here.
			r, _ := shareRunStart(t, func(cfg *config.Config) { cfg.Lifecycle.ReaperSeconds = 60 })
			var id string
			if sharedFirst {
				id = shareRunWithKeys(r)
			} else {
				id = shareRunSandbox(r, "private")
			}
			const typed = "typed-in-by-hand"
			login := filepath.Join(shareRunHome(r.nodeRoot, id), ".git-credentials")
			if err := os.WriteFile(login, []byte("https://"+typed+"@git.example.com\n"), 0o600); err != nil {
				t.Fatal(err)
			}
			if sharedFirst {
				shareRunPost(r, r.key, id, "share", "", http.StatusOK)
				shareRunCommand(r, r.mateKey, id, "true")
				if found := shareRunFind(r, id, typed); len(found) != 1 {
					t.Fatalf("control: after a plain share the login is in %q, want its file", found)
				}
			}

			answer := shareRunOption(r, r.key, id)
			var got struct {
				RestartRequired bool `json:"restartRequired"`
			}
			if err := json.Unmarshal(answer.body, &got); err != nil || !got.RestartRequired {
				t.Errorf("share with the wipe option of a running sandbox says %s, want restartRequired", answer.body)
			}
			early := r.do(http.MethodPost, api.PathSandboxes+"/"+id+"/commands", r.mateKey, `{"command":"true"}`, nil)
			if early.status != http.StatusForbidden || accessRunCode(t, early) != apierr.CodeSandboxPrivate {
				t.Errorf("a teammate's command before the wipe = %d, want 403 %s", early.status, apierr.CodeSandboxPrivate)
			}
			if sharedFirst {
				shareRunKeyGone(r, id, "a share with the wipe option")
			}

			shareRunStop(r, r.key, id)
			shareRunResume(r, r.mateKey, id)
			if found := shareRunFind(r, id, typed); len(found) != 0 {
				t.Errorf("the login typed in by hand is still in %q", found)
			}
			shareRunCommand(r, r.mateKey, id, "echo after-the-wipe")
			shareRunAdd(r, r.mateKey, id, shareRunMateKey)
		})
	}
}

// TestRunShareWipeUnsupported: a guest that predates the wipe never opens a
// shared sandbox to teammates, and the wipe stays due. The guest that refused has
// the call's revision in force and would answer a repeat of it as done, so
// nothing follows that call: the VM stops.
func TestRunShareWipeUnsupported(t *testing.T) {
	r, node := shareRunStart(t, nil)
	calls := make(chan *nodev1.ApplyEnvironmentRequest, 64)
	record := func(req *nodev1.ApplyEnvironmentRequest) { calls <- req }
	node.set(shareRunHooks{apply: record})
	id := r.create(r.key, `{"type":"small","org":"`+db.OrgWireID(r.org.ID)+
		`","visibility":"private","env":{"OWN":"planted-own"}}`, nil)
	r.procidWaitReady(r.key, id)
	shareRunPost(r, r.key, id, "share", "", http.StatusOK)
	shareRunStop(r, r.key, id)

	var inForce uint64
	for range len(calls) {
		inForce = max(inForce, (<-calls).GetRevision())
	}
	if inForce == 0 {
		t.Fatal("control: the first start put no revision in force")
	}
	r.node.GuestIgnoresWipe = true
	opened := make(chan struct{}, 16)
	node.set(shareRunHooks{apply: record, open: func(string) { opened <- struct{}{} }})
	shareRunPost(r, r.mateKey, id, "resume", `{}`, http.StatusAccepted)
	var row db.Sandbox
	r.waitFor(30*time.Second, "the refused start to end", func() bool {
		var err error
		row, err = r.store.Sandbox(t.Context(), r.org.ID, id)
		return err == nil && (row.State == db.StateArchived || row.State == db.StateError)
	})
	if len(opened) != 0 {
		t.Error("the ingress opened although the logins were not wiped")
	}
	if n := len(calls); n != 1 {
		t.Errorf("the refused start made %d ApplyEnvironment calls, want the wipe alone", n)
	}
	for range len(calls) {
		if req := <-calls; !req.GetWipeCreatorLogins() || req.GetRevision() <= inForce || req.GetOpenIngress() {
			t.Errorf("a call of the refused start: wipe %v, revision %d after %d, open %v; want a wipe with a higher revision and the ingress held",
				req.GetWipeCreatorLogins(), req.GetRevision(), inForce, req.GetOpenIngress())
		}
	}
	vm, err := r.node.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if status.Code(err) != codes.NotFound && (err != nil || vm.GetState() != nodev1.VMState_VM_STATE_STOPPED) {
		t.Errorf("the VM of the refused start: %v, %v; want it stopped", vm.GetState(), err)
	}
	if !row.WipePending || !row.HoldsCreatorLogins {
		t.Errorf("after the refused start: wipe pending %v, holds logins %v, want both", row.WipePending, row.HoldsCreatorLogins)
	}
}

// shareRunCommand runs a command with key and returns its id in the history.
func shareRunCommand(r accessRun, key, id, command string) string {
	r.t.Helper()
	shareRunPost(r, key, id, "commands", `{"command":"`+command+`","timeoutSeconds":5}`, http.StatusOK)
	var commandID string
	if err := r.store.Pool().QueryRow(r.t.Context(),
		`SELECT id FROM command_records WHERE sandbox_id = $1 AND command = $2`, id, command).Scan(&commandID); err != nil {
		r.t.Fatalf("control: %q is not in the history: %v", command, err)
	}
	return commandID
}

// TestRunPrivateHistory: a teammate, an admin of the org included, reads what
// was run while the sandbox was shared and nothing of what was run while it was
// private; its creator reads all of it.
func TestRunPrivateHistory(t *testing.T) {
	r, _ := shareRunStart(t, nil)
	id := shareRunSandbox(r, "private")
	before := shareRunCommand(r, r.key, id, "echo before-the-share")
	shareRunPost(r, r.key, id, "share", "", http.StatusOK)
	during := shareRunCommand(r, r.mateKey, id, "echo while-shared")
	shareRunPost(r, r.key, id, "unshare", "", http.StatusOK)
	after := shareRunCommand(r, r.key, id, "echo after-the-unshare")

	history := api.PathSandboxes + "/" + id + "/command-history"
	check := func(who, key string, want map[string]bool) {
		t.Helper()
		list := r.do(http.MethodGet, history, key, "", nil)
		if list.status != http.StatusOK {
			t.Fatalf("%s: the list = %d %s, want 200", who, list.status, list.body)
		}
		for command, readable := range want {
			if got := bytes.Contains(list.body, []byte(command)); got != readable {
				t.Errorf("%s: the list has %s: %v, want %v", who, command, got, readable)
			}
			status := http.StatusNotFound
			if readable {
				status = http.StatusOK
			}
			for _, path := range []string{history + "/" + command, history + "/" + command + "/logs"} {
				if got := r.do(http.MethodGet, path, key, "", nil); got.status != status {
					t.Errorf("%s: GET %s = %d, want %d", who, path, got.status, status)
				}
			}
		}
	}
	all := map[string]bool{before: true, during: true, after: true}
	some := map[string]bool{before: false, during: true, after: false}
	check("the creator", r.key, all)
	check("a member", r.mateKey, some)
	r.exec(`UPDATE org_members SET role = 'admin' WHERE org_id = $1 AND account_id = $2`, r.org.ID, r.mate.ID)
	check("an admin", r.mateKey, some)
}

// TestRunPrivateProcess: a command that its creator started while the sandbox was
// private stays theirs once it is shared: a teammate can use the sandbox, and gets
// the answer of an unknown process for that one.
func TestRunPrivateProcess(t *testing.T) {
	r, _ := shareRunStart(t, nil)
	id := shareRunSandbox(r, "private")
	private := shareRunDetached(r, r.key, id, "sleep 121")
	shareRunPost(r, r.key, id, "share", "", http.StatusOK)
	shared := shareRunDetached(r, r.mateKey, id, "sleep 122")
	for _, test := range []struct {
		name, method, key, path string
		status                  int
	}{
		{"the creator reads their own", http.MethodGet, r.key, private, http.StatusOK},
		{"a teammate reads a shared one", http.MethodGet, r.mateKey, shared, http.StatusOK},
		{"a teammate reads a private one", http.MethodGet, r.mateKey, private, http.StatusNotFound},
		{"a teammate attaches to a private one", http.MethodGet, r.mateKey, private + "/stream", http.StatusNotFound},
		{"a teammate stops a private one", http.MethodDelete, r.mateKey, private, http.StatusNotFound},
	} {
		if got := r.do(test.method, test.path, test.key, "", nil); got.status != test.status {
			t.Errorf("%s: %d, want %d", test.name, got.status, test.status)
		}
	}
}

// shareRunDetached starts a detached command with key and returns the path of its
// process.
func shareRunDetached(r accessRun, key, id, command string) string {
	r.t.Helper()
	shareRunPost(r, key, id, "commands", `{"command":"`+command+`","detached":true}`, http.StatusOK)
	var process string
	if err := r.store.Pool().QueryRow(r.t.Context(),
		`SELECT process_id::text FROM command_records WHERE sandbox_id = $1 AND command = $2`, id, command).Scan(&process); err != nil {
		r.t.Fatalf("control: %q has no process: %v", command, err)
	}
	return api.PathSandboxes + "/" + id + "/commands/" + process
}

// TestRunUnshareEndsOpenStreams: what a teammate has open ends at the next check
// after the sandbox is made private: the stream of their own command and the
// output they follow of a detached one. The creator's goes on. A command that
// became private ends it too while the sandbox is shared, as it is when it is
// shared again before the check.
func TestRunUnshareEndsOpenStreams(t *testing.T) {
	r, _ := shareRunStart(t, nil)
	id := shareRunSandbox(r, "shared")
	command := shareRunDetached(r, r.key, id, "sleep 123") + "/stream"

	followed := membersRunOpen(r, http.MethodGet, command, r.mateKey, "")
	membersRunStillOpen(t, "control: a teammate's follow of a shared command", followed)
	r.exec(`UPDATE command_records SET private = true WHERE sandbox_id = $1`, id)
	membersRunEnds(t, "a teammate's follow of a command that became private", followed, apierr.CodeSandboxPrivate)
	r.exec(`UPDATE command_records SET private = false WHERE sandbox_id = $1`, id)

	followed = membersRunOpen(r, http.MethodGet, command, r.mateKey, "")
	ran := membersRunOpen(r, http.MethodPost, api.PathSandboxes+"/"+id+"/commands", r.mateKey,
		`{"command":"sleep 124","stream":true,"timeoutSeconds":60}`)
	own := membersRunOpen(r, http.MethodGet, command, r.key, "")
	membersRunStillOpen(t, "control: a teammate's follow before the unshare", followed)
	membersRunStillOpen(t, "control: a teammate's command before the unshare", ran)
	shareRunPost(r, r.key, id, "unshare", "", http.StatusOK)
	membersRunEnds(t, "a teammate's follow after the unshare", followed, apierr.CodeSandboxPrivate)
	membersRunEnds(t, "a teammate's command after the unshare", ran, apierr.CodeSandboxPrivate)
	membersRunStillOpen(t, "the creator's follow after the unshare", own)
}

// shareRunMemory turns memory snapshots on.
func shareRunMemory(cfg *config.Config) {
	cfg.Lifecycle.MemorySnapshots, cfg.Lifecycle.MemoryExpiry = true, time.Hour
}

// shareRunSuspend suspends the sandbox with key and proves its memory is kept.
func shareRunSuspend(r accessRun, key, id string) {
	r.t.Helper()
	if got := r.do(http.MethodPost, "/api/bbraft/sandboxes/"+id+"/suspend", key, `{}`, nil); got.status != http.StatusAccepted {
		r.t.Fatalf("suspend = %d %s, want 202", got.status, got.body)
	}
	r.lifecycleRunWaitState(id, "archived", 15*time.Second)
	if got := shareRunMemoryView(r, r.key, id); got.Memory == nil || got.Memory.State != "kept" {
		r.t.Fatalf("control: the suspended sandbox keeps no memory: %+v", got)
	}
}

// shareRunMemoryView reads GET .../memory.
func shareRunMemoryView(r accessRun, key, id string) (view api.SandboxMemoryResponse) {
	r.t.Helper()
	got := r.do(http.MethodGet, "/api/bbraft/sandboxes/"+id+"/memory", key, "", nil)
	if err := json.Unmarshal(got.body, &view); err != nil || got.status != http.StatusOK {
		r.t.Fatalf("read the memory view: %d, %v", got.status, err)
	}
	return view
}

// TestRunMemoryOnlyForStopper: an org's sandbox goes on from its memory only
// for the person who stopped it; for anyone else it boots its disk.
func TestRunMemoryOnlyForStopper(t *testing.T) {
	r, _ := shareRunStart(t, shareRunMemory)
	id := shareRunSandbox(r, "shared")
	for _, test := range []struct{ name, stopper, resumer, from string }{
		{"the stopper", r.key, r.key, db.MemoryRestoredMemory},
		{"a teammate", r.key, r.mateKey, db.MemoryRestoredDisk},
		{"the creator after a teammate's stop", r.mateKey, r.key, db.MemoryRestoredDisk},
	} {
		shareRunSuspend(r, test.stopper, id)
		shareRunResume(r, test.resumer, id)
		view := shareRunMemoryView(r, r.key, id)
		if view.LastResume == nil || view.LastResume.RestoredFrom != test.from {
			t.Errorf("a resume by %s started from %+v, want %s", test.name, view.LastResume, test.from)
		}
	}
}

// TestRunShareErasesMemory: the memory of a stopped sandbox does not outlive
// its share.
func TestRunShareErasesMemory(t *testing.T) {
	r, _ := shareRunStart(t, shareRunMemory)
	id := shareRunSandbox(r, "private")
	shareRunSuspend(r, r.key, id)
	shareRunPost(r, r.key, id, "share", "", http.StatusOK)
	if view := shareRunMemoryView(r, r.key, id); view.Memory != nil {
		t.Errorf("the shared sandbox still has a memory snapshot in state %s", view.Memory.State)
	}
}

// TestRunMemoryViewHidesPrivateCommands: the memory view of a private sandbox
// does not show a teammate the commands it was suspended with.
func TestRunMemoryViewHidesPrivateCommands(t *testing.T) {
	r, _ := shareRunStart(t, shareRunMemory)
	id := shareRunSandbox(r, "private")
	shareRunPost(r, r.key, id, "commands", `{"command":"sleep 120 # planted-command","detached":true}`, http.StatusOK)
	shareRunSuspend(r, r.key, id)
	if own := shareRunMemoryView(r, r.key, id); len(own.SuspendedCommands) != 1 {
		t.Fatalf("control: the creator sees %d suspended commands, want 1", len(own.SuspendedCommands))
	}
	if got := shareRunMemoryView(r, r.mateKey, id); len(got.SuspendedCommands) != 0 {
		t.Errorf("a teammate sees %d suspended commands of a private sandbox, want none", len(got.SuspendedCommands))
	}
}

// TestRunSetupTextOnlyForCreator: what a sandbox's setup printed is its
// creator's: no route shows it to a teammate.
func TestRunSetupTextOnlyForCreator(t *testing.T) {
	r, _ := shareRunStart(t, nil)
	body := strings.TrimSuffix(shareRunBody(r, "private"), "}") + `,"setupScript":"echo planted-setup >&2; exit 3"}`
	id := r.create(r.key, body, nil)
	r.procidWaitReady(r.key, id)
	routes := []string{
		api.PathSandboxes + "/" + id, api.PathSandboxes + "?org=" + db.OrgWireID(r.org.ID),
		"/api/bbraft/sandboxes/" + id + "/setup",
	}
	r.waitFor(15*time.Second, "control: the creator to read the setup's text", func() bool {
		return !slices.ContainsFunc(routes, func(path string) bool {
			return !bytes.Contains(r.do(http.MethodGet, path, r.key, "", nil).body, []byte("planted-setup"))
		})
	})
	for _, path := range routes {
		if got := r.do(http.MethodGet, path, r.mateKey, "", nil); bytes.Contains(got.body, []byte("planted-setup")) {
			t.Errorf("GET %s shows a teammate what the creator's setup printed", path)
		}
	}
}

// shareRunPublished is how many raw ports the node forwards to the sandbox.
func shareRunPublished(r accessRun, id string) int {
	r.t.Helper()
	vm, err := r.node.GetVM(r.t.Context(), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		r.t.Fatal(err)
	}
	return len(vm.GetPublishedPorts())
}

// TestRunSuspensionClosesRawPorts: the node forwards no raw port of a suspended
// person's or organization's running sandbox, also when its first answer is a
// failure, and forwards them again once the suspension is lifted.
func TestRunSuspensionClosesRawPorts(t *testing.T) {
	r, node := shareRunStart(t, nil)
	inOrg := shareRunSandbox(r, "shared")
	own := r.create(r.mateKey, `{"type":"small","org":"personal"}`, nil)
	r.procidWaitReady(r.mateKey, own)
	for _, test := range []struct {
		name, key, id string
		account       uuid.UUID
	}{
		{"organization", r.key, inOrg, r.org.ID},
		{"person", r.mateKey, own, r.mate.ID},
	} {
		t.Run(test.name, func(t *testing.T) {
			opened := r.do(http.MethodPost, "/api/bbraft/sandboxes/"+test.id+"/ports", test.key, `{"port":5432}`, nil)
			if opened.status != http.StatusOK || shareRunPublished(r, test.id) != 1 {
				t.Fatalf("control: open a raw port = %d %s", opened.status, opened.body)
			}
			failed := false // under the node's calls, which the job makes one at a time
			node.set(shareRunHooks{unpublish: func() error {
				if failed {
					return nil
				}
				failed = true
				return status.Error(codes.Unavailable, "planted failure")
			}})
			if _, err := r.store.SetSuspended(t.Context(), test.account, true); err != nil {
				t.Fatal(err)
			}
			r.waitFor(15*time.Second, "the node to forward no raw port of the suspended account", func() bool {
				return shareRunPublished(r, test.id) == 0
			})
			if _, err := r.store.SetSuspended(t.Context(), test.account, false); err != nil {
				t.Fatal(err)
			}
			r.waitFor(15*time.Second, "the node to forward the raw port again", func() bool {
				return shareRunPublished(r, test.id) == 1
			})
		})
	}
}
