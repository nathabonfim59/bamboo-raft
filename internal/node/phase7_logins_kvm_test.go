package node

import (
	"context"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/ssh"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// loginsKVMToken stands for the creator's logins in the guest.
const loginsKVMToken = "planted-login-kvm-5521"

// TestKVMLogins: RemoveSSHKeys and wipe_creator_logins on a real VM and a real
// tap network. It needs what the environment tests need (environment_kvm_test.go)
// and runs in the logins stage of phase5-kvm-round.sh.
func TestKVMLogins(t *testing.T) {
	imageDir, imageID := envkRequire(t)
	n := envkNewNode(t, imageDir, imageID, "lg")
	t.Run("RemoveSSHKeys", func(t *testing.T) { loginsKVMKeys(t, n) })
	t.Run("Wipe", func(t *testing.T) { loginsKVMWipe(t, n) })
}

// loginsKVMKeys: once a key is removed sshd refuses it, while another key and a
// session that was open keep working. Only KVM has the real sshd.
func loginsKVMKeys(t *testing.T, n *envkNode) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	id := n.create(t, false, nil)
	a := n.access(ctx, t, id)
	n.tp.waitReachable(t, net.JoinHostPort(a.ssh.GetHost(), a.port), true, 2*time.Minute)
	other := *n
	other.keyPath, other.publicKey = kvmNetSSHKey(t, kvmNetMkdirTemp(t, n.tp.workDir, "other-", n.tp.uid, n.tp.gid), n.tp.uid, n.tp.gid)
	kvmNetAddSSHKey(ctx, t, n.client, id, other.publicKey)

	login := func(when string, n *envkNode, want bool) {
		t.Helper()
		res := n.sshCommand(t, a, false, "echo logged-$((6*7))", "")
		if got := res.Exit == 0 && strings.Contains(res.Stdout, "logged-42"); got != want {
			t.Errorf("%s: login %v, want %v (exit %d: %s)", when, got, want, res.Exit, res.Stderr)
		}
		if !want && !strings.Contains(res.Stderr, "Permission denied") {
			t.Errorf("%s: refused with %q, want Permission denied", when, res.Stderr)
		}
	}
	remove := func(want uint32) {
		t.Helper()
		key, _, _, _, err := ssh.ParseAuthorizedKey([]byte(n.publicKey))
		if err != nil {
			t.Fatal(err)
		}
		res, err := n.client.RemoveSSHKeys(ctx, &nodev1.RemoveSSHKeysRequest{SandboxId: id, Fingerprints: []string{ssh.FingerprintSHA256(key)}})
		if err != nil {
			t.Fatalf("RemoveSSHKeys: %v", err)
		}
		if res.GetRemovedLines() != want {
			t.Errorf("RemoveSSHKeys removed %d lines, want %d", res.GetRemovedLines(), want)
		}
	}
	login("the first key before", n, true)
	login("the second key before", &other, true)
	open := n.session(t, a)
	if out := open.run(t, "echo ready-$((6*7))", time.Minute); !strings.Contains(out, "ready-42") {
		t.Fatalf("the session says %q", out)
	}

	remove(1)
	login("the removed key", n, false)
	login("the key that stays", &other, true)
	if out := open.run(t, "echo still-$((6*7))", time.Minute); !strings.Contains(out, "still-42") {
		t.Errorf("the session opened before the removal does not answer: %q", out)
	}
	if got := envkExec(t, n.client, id, "stat -c '%a %U' .ssh/authorized_keys", nil).Stdout; got != "600 user\n" {
		t.Errorf("authorized_keys is %q, want mode 600 of user", got)
	}
	remove(0)
	kvmNetAddSSHKey(ctx, t, n.client, id, n.publicKey)
	login("the key added again", n, true)
}

// loginsKVMGit makes real repositories: a direct child of the home directory, a
// deeper one and a bare one.
const loginsKVMGit = `set -e
cd ~
git init -q app; git init -q src/deep/lib; git init -q --bare bare.git
for r in app src/deep/lib bare.git; do
	git -C $r remote add origin "$REMOTE"
	git -C $r config http.extraHeader "Authorization: Basic $TOKEN"
	git -C $r config credential.helper store
	git -C $r config user.name U
done
sudo mkdir -p /var/tmp/logins-aws
printf %s "$TOKEN" | sudo tee /var/tmp/logins-aws/credentials > /dev/null
ln -s /var/tmp/logins-aws .aws
printf %s "$TOKEN" | sudo tee .netrc > /dev/null
sudo chmod 600 .netrc
chmod 600 .gitconfig .npmrc`

// loginsKVMWipe: a planted home directory loses exactly the listed logins, and
// the VM the variables of its creation, before the ingress opens. Only KVM has
// the agent as root, the real git and files of another owner.
func loginsKVMWipe(t *testing.T, n *envkNode) {
	const at = loginsKVMToken + "@"
	id := n.create(t, true, map[string]string{"CREATOR": loginsKVMToken})
	creator := func() string {
		return envkExec(t, n.client, id, `printf %s "${CREATOR-unset}"`, nil).Stdout
	}
	if got := creator(); got != loginsKVMToken {
		t.Fatalf("CREATOR before the wipe = %q", got)
	}
	gone := []string{
		".git-credentials", ".config/git/credentials", ".config/gh/hosts.yml", ".config/gcloud/credentials.db", ".config/gcloud/access_tokens.db",
		".config/gcloud/application_default_credentials.json", ".config/gcloud/legacy_credentials/u/adc.json",
	}
	for _, p := range gone {
		envkPut(t, n.client, id, p, []byte(loginsKVMToken))
	}
	files := []struct{ path, before, after, stat string }{
		{".gitconfig", "[user]\n\tname = U\n[credential]\n\thelper = store\n[url \"https://" + at + "git.example/\"]\n\tinsteadOf = https://git.example/\n[alias]\n\tst = status\n",
			"[user]\n\tname = U\n[alias]\n\tst = status\n", "600 user"},
		{".config/git/config", "[credential \"https://git.example\"]\n\tusername = u\n[core]\n\teditor = vi\n", "[core]\n\teditor = vi\n", "644 user"},
		{".npmrc", "registry=https://registry.example/\n//registry.example/:_authToken=" + loginsKVMToken + "\n", "registry=https://registry.example/\n", "600 user"},
		{".docker/config.json", "{\n\t\"auths\": {\"registry.example\": {\"auth\": \"" + loginsKVMToken + "\"}},\n\t\"credsStore\": \"desktop\"\n}\n",
			"{\n\t\"auths\": {},\n\t\"credsStore\": \"desktop\"\n}\n", "644 user"},
		{".config/gh/config.yml", "editor: vi\n", "editor: vi\n", "644 user"},
		{"notes.txt", "[credential]\nkept\n", "[credential]\nkept\n", "644 user"},
	}
	for _, f := range files {
		envkPut(t, n.client, id, f.path, []byte(f.before))
	}
	env := map[string]string{"TOKEN": loginsKVMToken, "REMOTE": "https://" + at + "git.example/o/r.git"}
	if res := envkExec(t, n.client, id, loginsKVMGit, env); res.Exit.GetExitCode() != 0 {
		t.Fatalf("plant: exit %d: %s", res.Exit.GetExitCode(), res.Stderr)
	}

	res := envkApply(t, n.client, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 1, WipeCreatorLogins: true, OpenIngress: true})
	if !res.GetWiped() || res.GetRevision() != 1 {
		t.Fatalf("ApplyEnvironment = %v, want wiped at revision 1", res)
	}
	if vm, err := n.client.GetVM(t.Context(), &nodev1.GetVMRequest{SandboxId: id}); err != nil || vm.GetIngressHeld() {
		t.Errorf("after the wipe: ingress held %v, %v", vm.GetIngressHeld(), err)
	}
	for _, p := range append(gone, ".config/gcloud/legacy_credentials", ".netrc", ".aws") {
		if got := envkExec(t, n.client, id, "stat "+p+" 2>/dev/null; readlink "+p, nil).Stdout; got != "" {
			t.Errorf("%s is still there: %q", p, got)
		}
	}
	for _, f := range files {
		if got := envkExec(t, n.client, id, "cat "+f.path, nil).Stdout; got != f.after {
			t.Errorf("%s = %q, want %q", f.path, got, f.after)
		}
		if got := envkExec(t, n.client, id, "stat -c '%a %U' "+f.path, nil).Stdout; got != f.stat+"\n" {
			t.Errorf("%s has mode and owner %q, want %q", f.path, got, f.stat)
		}
	}
	if got := envkExec(t, n.client, id, "cat /var/tmp/logins-aws/credentials", nil).Stdout; got != loginsKVMToken {
		t.Errorf("the target of the .aws symlink = %q, want it untouched", got)
	}
	for _, r := range []string{"app", "src/deep/lib", "bare.git"} {
		out := envkExec(t, n.client, id, fmt.Sprintf("cd %s && git config --local --get remote.origin.url; git config --local --get user.name; "+
			"git config --local --get http.extraHeader; git config --local --get credential.helper", filepath.Join("/home/user", r)), nil)
		if want := "https://git.example/o/r.git\nU\n"; out.Stdout != want {
			t.Errorf("git reads %q from the repository %s, want %q (%s)", out.Stdout, r, want, out.Stderr)
		}
	}
	if got := envkExec(t, n.client, id, "sudo grep -rlF "+loginsKVMToken+" /home/user", nil).Stdout; got != "" {
		t.Errorf("files that still hold a login: %q", got)
	}

	if got := creator(); got != "unset" {
		t.Errorf("CREATOR after the wipe = %q, want unset", got)
	}
	envkStopVM(t, n.client, id)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	if _, err := n.client.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if got := creator(); got != "unset" {
		t.Errorf("CREATOR after the next start = %q, want unset", got)
	}
}
