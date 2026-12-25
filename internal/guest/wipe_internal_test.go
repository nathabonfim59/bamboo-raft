package guest

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// put writes a file under the home directory with its directories.
func (vm *environVM) put(name, data string, mode os.FileMode) {
	vm.t.Helper()
	p := filepath.Join(vm.home, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		vm.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(data), 0o600); err != nil {
		vm.t.Fatal(err)
	}
	if err := os.Chmod(p, mode); err != nil {
		vm.t.Fatal(err)
	}
}

// want requires the contents and the mode of a file under the home directory.
func (vm *environVM) want(name, data string, mode os.FileMode) {
	vm.t.Helper()
	p := filepath.Join(vm.home, name)
	got, err := os.ReadFile(p)
	if err != nil {
		vm.t.Error(err)
		return
	}
	fi, err := os.Stat(p)
	if err != nil {
		vm.t.Error(err)
		return
	}
	if string(got) != data || fi.Mode().Perm() != mode {
		vm.t.Errorf("%s = %q mode %o, want %q mode %o", name, got, fi.Mode().Perm(), data, mode)
	}
}

// gone requires that nothing is at the names, not even a dangling link.
func (vm *environVM) gone(names ...string) {
	vm.t.Helper()
	for _, name := range names {
		if _, err := os.Lstat(filepath.Join(vm.home, name)); !errors.Is(err, unix.ENOENT) && !errors.Is(err, unix.ENOTDIR) {
			vm.t.Errorf("%s is still there (%v)", name, err)
		}
	}
}

func wipeRequest(rev uint64) *guestv1.ApplyEnvironmentRequest {
	return &guestv1.ApplyEnvironmentRequest{Revision: rev, WipeCreatorLogins: true}
}

// mustWipe applies a wipe at rev and requires that it says so.
func (vm *environVM) mustWipe(rev uint64) {
	vm.t.Helper()
	if res := vm.apply(wipeRequest(rev)); !res.GetWiped() || res.GetRevision() != rev {
		vm.t.Fatalf("the wipe = %v, want wiped at revision %d", res, rev)
	}
}

const wipeTestGitConfig = "[user]\n\tname = U\n[credential]\n\thelper = " + wipeTestLogin + "\n[remote \"origin\"]\n\turl = https://" + wipeTestLogin + "@h/r\n"

const wipeTestGitConfigClean = "[user]\n\tname = U\n[remote \"origin\"]\n\turl = https://h/r\n"

// TestWipeHome: every listed path under the home directory, the neighbours that
// stay, and the modes. The scrub that a wipe implies runs too.
func TestWipeHome(t *testing.T) {
	vm := newEnvironVM(t)
	whole := []string{
		".git-credentials", ".config/git/credentials", ".config/gh/hosts.yml", ".netrc", ".aws/credentials",
		".config/gcloud/credentials.db", ".config/gcloud/access_tokens.db", ".config/gcloud/application_default_credentials.json",
		".config/gcloud/legacy_credentials/u@h/adc.json", ".config/gcloud/legacy_credentials/deep/er/x",
		".codex/auth.json", ".codex/.credentials.json", ".codex/secrets/codex_auth.age", ".codex/secrets/mcp_oauth.age",
		".claude/.credentials.json", ".claude/backups/.claude.json.backup.1", ".config/anthropic/credentials/default.json",
		".gemini/oauth_creds.json", ".gemini/gemini-credentials.json", ".gemini/mcp-oauth-tokens.json", ".gemini/mcp-oauth-tokens-v2.json",
		".gemini/a2a-oauth-tokens.json", ".gemini/google_accounts.json",
		".local/share/opencode/auth.json", ".local/share/opencode/mcp-auth.json",
		".local/share/opencode/opencode.db", ".local/share/opencode/opencode.db-wal", ".local/share/opencode/opencode.db-shm",
		".local/share/opencode/opencode-next.db", ".local/share/opencode/opencode-next.db-wal", ".local/share/opencode/opencode-next.db-shm",
		".azure/msal_token_cache.json", ".azure/msal_token_cache.bin", ".azure/service_principal_entries.json", ".azure/service_principal_entries.bin",
		".azure/accessTokens.json", ".azure/azureProfile.json",
		".pi/agent/auth.json", ".prime/agent/auth.json",
		".ssh/id_ed25519", // the scrub's
	}
	kept := []string{
		".ssh/authorized_keys", ".ssh/config", ".aws/config", ".config/gcloud/properties", ".config/gh/config.yml", "notes",
		".codex/config.toml", ".claude/settings.json", ".config/anthropic/configs/default.json", ".gemini/settings.json",
		".config/opencode/opencode.json", ".local/share/opencode/log/a.log", ".local/share/other/auth.json", ".azure/config",
		".pi/agent/models.json", ".prime/agent/models.json",
	}
	for _, p := range whole {
		vm.put(p, wipeTestLogin, 0o400)
	}
	for _, p := range kept {
		vm.put(p, "kept", 0o640)
	}
	vm.put(".gitconfig", wipeTestGitConfig, 0o604)
	vm.put(".config/git/config", wipeTestGitConfig, 0o640)
	vm.put(".npmrc", "a=b\n_authToken="+wipeTestLogin+"\n", 0o600)
	vm.put(".docker/config.json", `{"auths":{"r":{"auth":"`+wipeTestLogin+`"}},"x":1}`, 0o600)
	vm.put(".claude.json", `{"a": 1, "primaryApiKey": "`+wipeTestLogin+`", "mcpServers": {"x": {}}}`, 0o600)
	vm.mustWipe(1)
	vm.gone(append(whole, ".config/gcloud/legacy_credentials", ".codex/secrets", ".claude/backups", ".config/anthropic/credentials")...)
	for _, p := range kept {
		vm.want(p, "kept", 0o640)
	}
	vm.want(".gitconfig", wipeTestGitConfigClean, 0o604)
	vm.want(".config/git/config", wipeTestGitConfigClean, 0o640)
	vm.want(".npmrc", "a=b\n", 0o600)
	vm.want(".docker/config.json", `{"auths":{},"x":1}`, 0o600)
	vm.want(".claude.json", `{"a": 1, "mcpServers": {"x": {}}}`, 0o600)
	if got := vm.sh("grep -rl " + wipeTestLogin + " . || true; find . -name '.bbraft-wipe-*'"); got != "" {
		t.Errorf("after the wipe: %q", got)
	}
}

// TestWipeOnlyOnRequest: a scrub alone removes only what it did before, and an
// apply without either touches nothing.
func TestWipeOnlyOnRequest(t *testing.T) {
	vm := newEnvironVM(t)
	for _, p := range []string{".git-credentials", ".netrc"} {
		vm.put(p, wipeTestLogin, 0o600)
	}
	if res := vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1}); res.GetWiped() {
		t.Error("an apply without a wipe says wiped")
	}
	vm.want(".git-credentials", wipeTestLogin, 0o600)
	if res := vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 2, Scrub: true}); res.GetWiped() {
		t.Error("a scrub says wiped")
	}
	vm.gone(".git-credentials")
	vm.want(".netrc", wipeTestLogin, 0o600)
}

// TestWipeRepeated: the revision in force answers with its first result, also
// after the agent restarted, and wipes nothing again; a late call wipes
// nothing either.
func TestWipeRepeated(t *testing.T) {
	vm := newEnvironVM(t)
	vm.mustWipe(3)
	vm.put(".netrc", "new", 0o600)
	for _, restart := range []bool{false, true} {
		if restart {
			vm.boot()
		}
		vm.mustWipe(3)
		if res := vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 3}); !res.GetWiped() {
			t.Errorf("restart %v: the revision without the flag = %v, want the first result", restart, res)
		}
		if res := vm.apply(wipeRequest(2)); res.GetWiped() || res.GetRevision() != 3 {
			t.Errorf("restart %v: a late wipe = %v, want revision 3, not wiped", restart, res)
		}
		vm.want(".netrc", "new", 0o600)
	}
	vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 4})
	if res := vm.apply(wipeRequest(4)); res.GetWiped() {
		t.Errorf("a repeat of a revision that did not wipe = %v", res)
	}
	vm.want(".netrc", "new", 0o600)
}

// TestWipeSymlinks: a symlink at a listed path, or on the way to one, goes
// itself. Its target stays, inside the home directory and out of it, whether
// the link is relative or absolute.
func TestWipeSymlinks(t *testing.T) {
	for _, tt := range []struct{ name, link, below string }{
		{"a file", ".netrc", ""},
		{"a rewritten file", ".gitconfig", ""},
		{"a directory to remove", ".config/gcloud/legacy_credentials", "adc.json"},
		{"on the way", ".aws", "credentials"},
		{"high on the way", ".config", "gh/hosts.yml"},
		{"on the way to a rewritten file", ".docker", "config.json"},
		{"a tool's directory", ".claude", ".credentials.json"},
		{"deep on the way", ".local/share/opencode", "opencode.db"},
		{"a repository's .git", "repo/.git", "config"},
		{"a repository's config", "repo/.git/config", ""},
		{"a submodule", "repo/.git/modules/sub", "config"},
	} {
		for where, dir := range map[string]string{"inside": "target", "outside": "../outside"} {
			for _, abs := range []bool{false, true} {
				t.Run(tt.name+"/"+where+map[bool]string{false: "/relative", true: "/absolute"}[abs], func(t *testing.T) {
					vm := newEnvironVM(t)
					target := filepath.Join(dir, "t")
					vm.put(filepath.Join(target, tt.below), wipeTestGitConfig, 0o600)
					link := filepath.Join(vm.home, tt.link)
					if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
						t.Fatal(err)
					}
					to := filepath.Join(vm.home, target)
					if !abs {
						var err error
						if to, err = filepath.Rel(filepath.Dir(link), to); err != nil {
							t.Fatal(err)
						}
					}
					if err := os.Symlink(to, link); err != nil {
						t.Fatal(err)
					}
					vm.mustWipe(1)
					vm.gone(tt.link)
					vm.want(filepath.Join(target, tt.below), wipeTestGitConfig, 0o600)
				})
			}
		}
	}
}

// TestWipeRepositories: the configuration of every repository that is a direct
// child of the home directory, with its worktrees and submodules. A symlinked
// child is neither followed nor removed.
func TestWipeRepositories(t *testing.T) {
	vm := newEnvironVM(t)
	configs := []string{
		"app/.git/config", "app/.git/config.worktree", "app/.git/worktrees/w/config.worktree",
		"app/.git/modules/one/config", "app/.git/modules/libs/two/config", "app/.git/modules/one/modules/three/config",
		".github/.git/config", "bare.git/config", ".git/config",
	}
	for _, dir := range []string{".git", "bare.git", "app/.git", "app/.git/modules/one", "app/.git/modules/one/modules/three"} {
		vm.put(dir+"/HEAD", "ref: refs/heads/main\n", 0o644)
		vm.put(dir+"/objects/info/x", "", 0o644)
		vm.put(dir+"/refs/heads/main", "", 0o644)
	}
	for _, p := range configs {
		vm.put(p, wipeTestGitConfig, 0o644)
	}
	kept := []string{"app/config", "app/.git/hooks/config", "app/src/config", "../outside/.git/config"}
	for _, p := range kept {
		vm.put(p, wipeTestGitConfig, 0o644)
	}
	vm.put("linked-worktree/.git", "gitdir: ../app/.git/worktrees/w\n", 0o644)
	vm.sh("ln -s ../outside child; ln -s nowhere dangling; mkfifo pipe")
	vm.mustWipe(1)
	for _, p := range configs {
		vm.want(p, wipeTestGitConfigClean, 0o644)
	}
	for _, p := range kept {
		vm.want(p, wipeTestGitConfig, 0o644)
	}
	vm.want("linked-worktree/.git", "gitdir: ../app/.git/worktrees/w\n", 0o644)
	if got := vm.sh("readlink child dangling"); got != "../outside\nnowhere\n" {
		t.Errorf("the user's links: %q", got)
	}
}

// TestWipeOtherEntries: a listed file that is something else goes, and a
// directory where a file is rewritten stays.
func TestWipeOtherEntries(t *testing.T) {
	vm := newEnvironVM(t)
	vm.sh("mkfifo .npmrc .netrc; mkdir -p .gitconfig/x .git-credentials/x; touch .aws .docker")
	vm.put("repo/.git/config/x", "x", 0o600)
	vm.mustWipe(1)
	vm.gone(".npmrc", ".netrc", ".git-credentials")
	if got := vm.sh("ls -d .gitconfig/x .aws .docker repo/.git/config/x"); got != ".aws\n.docker\n.gitconfig/x\nrepo/.git/config/x\n" {
		t.Errorf("left: %q", got)
	}
}

// TestWipeUnchangedFileStays: a file without a login is not written.
func TestWipeUnchangedFileStays(t *testing.T) {
	vm := newEnvironVM(t)
	vm.put(".gitconfig", wipeTestGitConfigClean, 0o400)
	before, err := os.Stat(filepath.Join(vm.home, ".gitconfig"))
	if err != nil {
		t.Fatal(err)
	}
	vm.mustWipe(1)
	after, err := os.Stat(filepath.Join(vm.home, ".gitconfig"))
	if err != nil || !os.SameFile(before, after) {
		t.Errorf("the file was replaced (%v)", err)
	}
}

// TestWipeLargeConfig: a .claude.json that grew to 8 MiB is rewritten and does
// not fail the wipe.
func TestWipeLargeConfig(t *testing.T) {
	vm := newEnvironVM(t)
	rest := `"history": "` + strings.Repeat("x", 8<<20) + `"}`
	vm.put(".claude.json", `{"primaryApiKey": "`+wipeTestLogin+`",`+rest, 0o600)
	vm.mustWipe(1)
	got, err := os.ReadFile(filepath.Join(vm.home, ".claude.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "{"+rest {
		t.Errorf("a large .claude.json has %d bytes after the wipe, want %d", len(got), len(rest)+1)
	}
}

// TestWipeFails: what can't be removed or rewritten fails the call, with no
// environment in force and no contents in the error or the log; once it can,
// the same call succeeds.
func TestWipeFails(t *testing.T) {
	large := "[credential]\n\thelper = " + wipeTestLogin + "\n" + strings.Repeat("#", maxWipeFile)
	for _, tt := range []struct{ name, file, data, locked string }{
		{"a file to remove", ".aws/credentials", wipeTestLogin, ".aws"},
		{"a file to rewrite", ".config/git/config", wipeTestGitConfig, ".config/git"},
		{"a repository's config", "repo/.git/config", wipeTestGitConfig, "repo/.git"},
		{"a submodule's config", "repo/.git/modules/a/config", wipeTestGitConfig, "repo/.git/modules/a"},
		{"a deeper repository's config", "src/x/.git/config", wipeTestGitConfig, "src/x/.git"},
		{"a deeper repository's config too large", "src/x/.git/config", large, ""},
		{"a file too large", ".gitconfig", large, ""},
		{"a repository's config too large", "repo/.git/config", large, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.locked != "" && os.Geteuid() == 0 {
				t.Skip("root can write to any directory")
			}
			vm := newEnvironVM(t)
			vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 1, Env: map[string]string{"OLD": "1"}})
			vm.put(tt.file, tt.data, 0o600)
			if tt.locked != "" {
				dir := filepath.Join(vm.home, tt.locked)
				if err := os.Chmod(dir, 0o500); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { os.Chmod(dir, 0o700) })
			}
			_, err := vm.svc.ApplyEnvironment(t.Context(), wipeRequest(2))
			if status.Code(err) != codes.Internal || !strings.Contains(err.Error(), "wipe the creator's logins") {
				t.Fatalf("the wipe: %v, want INTERNAL that names it", err)
			}
			if strings.Contains(err.Error()+vm.log.String(), wipeTestLogin) {
				t.Error("the error or the log quotes a login")
			}
			if vm.revision() != 0 || vm.vars() != nil {
				t.Errorf("after a failed wipe: revision %d, variables %q", vm.revision(), vm.vars())
			}
			if tt.locked != "" {
				err = os.Chmod(filepath.Join(vm.home, tt.locked), 0o700)
			} else {
				err = os.Remove(filepath.Join(vm.home, tt.file))
			}
			if err != nil {
				t.Fatal(err)
			}
			vm.mustWipe(2)
			if got := vm.sh("grep -rl " + wipeTestLogin + " . || true"); got != "" {
				t.Errorf("after the repeat: %q", got)
			}
		})
	}
}

// TestWipeCancelled: a caller that is gone ends the wipe with its status.
func TestWipeCancelled(t *testing.T) {
	vm := newEnvironVM(t)
	vm.put(".netrc", wipeTestLogin, 0o600)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := vm.svc.wipeLogins(ctx); status.Code(err) != codes.Canceled {
		t.Errorf("wipeLogins: %v, want CANCELED", err)
	}
	vm.want(".netrc", wipeTestLogin, 0o600)
}

// TestWipeThenPlaces: secret files of the same call are placed after the wipe,
// also at a path the wipe removes.
func TestWipeThenPlaces(t *testing.T) {
	vm := newEnvironVM(t)
	vm.put(".netrc", wipeTestLogin, 0o600)
	req := wipeRequest(1)
	req.Files = []*nodev1.SecretFile{environFile(".netrc", "the team's")}
	if res := vm.apply(req); len(res.GetSkipped()) != 0 || !res.GetWiped() {
		t.Fatalf("the wipe = %v", res)
	}
	if got := vm.sh("cat .netrc"); got != "the team's" {
		t.Errorf(".netrc = %q", got)
	}
}

// TestRootWipeOwners: the agent is root. It wipes files of anyone, and a
// rewritten file keeps its owner and mode.
func TestRootWipeOwners(t *testing.T) {
	vm := newEnvironRootVM(t)
	vm.put(".netrc", wipeTestLogin, 0o600)
	vm.put(".gitconfig", wipeTestGitConfig, 0o640)
	vm.put("repo/.git/config", wipeTestGitConfig, 0o604)
	if err := os.Chmod(filepath.Join(vm.home, "repo/.git"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chown(filepath.Join(vm.home, "repo/.git/config"), environRootUID, 65534); err != nil {
		t.Fatal(err)
	}
	vm.mustWipe(1)
	vm.gone(".netrc")
	vm.want(".gitconfig", wipeTestGitConfigClean, 0o640)
	vm.want("repo/.git/config", wipeTestGitConfigClean, 0o604)
	for name, want := range map[string][2]uint32{".gitconfig": {0, 0}, "repo/.git/config": {environRootUID, 65534}} {
		var st unix.Stat_t
		if err := unix.Lstat(filepath.Join(vm.home, name), &st); err != nil {
			t.Fatal(err)
		}
		if got := [2]uint32{st.Uid, st.Gid}; got != want {
			t.Errorf("%s belongs to %v, want %v", name, got, want)
		}
	}
}
