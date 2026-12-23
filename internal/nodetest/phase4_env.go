package nodetest

// Phase 4 environments: variables and secret files reach commands, stay off
// the disk and are replaced as a whole.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// plantedSecret is the value the cases look for where it must not be.
const plantedSecret = "planted-secret-value-0451"

func (s *suite) apply(t *testing.T, req *nodev1.ApplyEnvironmentRequest) *nodev1.ApplyEnvironmentResponse {
	t.Helper()
	res, err := s.c.ApplyEnvironment(s.ctx(t), req)
	if err != nil {
		t.Fatalf("ApplyEnvironment(revision %d): %v", req.Revision, err)
	}
	return res
}

func (s *suite) vm(t *testing.T, id string) *nodev1.VM {
	t.Helper()
	vm, err := s.c.GetVM(s.ctx(t), &nodev1.GetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("GetVM: %v", err)
	}
	return vm
}

// remove deletes a VM before its test ends. The cleanup of create then deletes
// it once more, which is no error.
func (s *suite) remove(t *testing.T, id string) {
	t.Helper()
	if _, err := s.c.DeleteVM(s.ctx(t), &nodev1.DeleteVMRequest{SandboxId: id}); err != nil {
		t.Fatalf("DeleteVM(%s): %v", id, err)
	}
}

func secretFile(path, contents string) *nodev1.SecretFile {
	return &nodev1.SecretFile{Path: path, Contents: []byte(contents)}
}

// skips formats skipped files as "path:REASON ...".
func skips(files []*nodev1.SkippedFile) string {
	var out []string
	for _, f := range files {
		out = append(out, fmt.Sprintf("%s:%s", f.Path, strings.TrimPrefix(f.Reason.String(), "SKIP_REASON_")))
	}
	return strings.Join(out, " ")
}

func (s *suite) testEnvironment(t *testing.T) {
	id := s.create(t, &nodev1.CreateVMRequest{Env: map[string]string{"FROM_VM": "vm", "BOTH": "vm"}}).SandboxId
	if vm := s.vm(t, id); vm.EnvironmentRevision != 0 || vm.IngressHeld {
		t.Errorf("a fresh VM has revision %d, ingress held %v", vm.EnvironmentRevision, vm.IngressHeld)
	}
	t.Run("Apply", func(t *testing.T) { s.testEnvApply(t, id) })
	t.Run("Revisions", func(t *testing.T) { s.testEnvRevisions(t, id) })
	t.Run("Paths", func(t *testing.T) { s.testEnvPaths(t, id) })
	t.Run("NotWritable", func(t *testing.T) { s.testEnvNotWritable(t, id) })
	t.Run("Scrub", func(t *testing.T) { s.testEnvScrub(t, id) })
	t.Run("Largest", func(t *testing.T) { s.testEnvLargest(t, id) })
	t.Run("Errors", func(t *testing.T) { s.testEnvErrors(t, id) })
	// The cases below have VMs of their own, and each reserves its whole disk.
	s.remove(t, id)
	t.Run("NotInSnapshot", s.testEnvNotInSnapshot)
	if s.opts.Phase1.Stop {
		t.Run("EndsWithStop", s.testEnvEndsWithStop)
	}
	if s.opts.Phase2.Reset {
		t.Run("EndsWithReset", s.testEnvEndsWithReset)
	}
	t.Run("HoldIngress", s.testEnvHoldIngress)
}

func (s *suite) testEnvApply(t *testing.T, id string) {
	tricky := "two\nlines, 'quotes' \"double\" $HOME `id` \\ end "
	res := s.apply(t, &nodev1.ApplyEnvironmentRequest{
		SandboxId: id, Revision: 10,
		Env: map[string]string{"TRICKY": tricky, "BOTH": "environment", "CALL": "environment", "EMPTY": ""},
		Files: []*nodev1.SecretFile{
			secretFile(".env", plantedSecret),
			{Path: "conf/deep/key.bin", Contents: []byte{0, 1, 0xff, '\n'}, Mode: 0o640},
		},
	})
	if res.Revision != 10 || len(res.Skipped) != 0 {
		t.Errorf("response %v, want revision 10 and nothing skipped", res)
	}
	if got := s.vm(t, id).EnvironmentRevision; got != 10 {
		t.Errorf("VM.environment_revision = %d", got)
	}
	show := `printf '%s|%s|%s|%s|%s' "$TRICKY" "$BOTH" "$CALL" "$FROM_VM" "${EMPTY-unset}"`
	want := tricky + "|vm|call|vm|"
	res2, err := Exec(s.ctx(t), s.c, &nodev1.ExecRequest{SandboxId: id, Command: show, Env: map[string]string{"CALL": "call"}})
	if err != nil || res2.Stdout != want {
		t.Errorf("Exec sees %q, %v; want %q", res2.Stdout, err, want)
	}
	if s.opts.Phase1.Processes {
		if _, err := s.c.StartProcess(s.ctx(t), &nodev1.StartProcessRequest{SandboxId: id, ProcessId: 1, Command: show, Env: map[string]string{"CALL": "call"}}); err != nil {
			t.Fatal(err)
		}
		waitOutput(t, s.ctx(t), s.c, id, 1, want)
	}
	if got := s.exec(t, id, "cat .env").Stdout; got != plantedSecret {
		t.Errorf(".env reads %q", got)
	}
	if got := s.exec(t, id, "od -An -tx1 conf/deep/key.bin | tr -d ' \n'; stat -L -c ' %a' conf/deep/key.bin .env").Stdout; got != "0001ff0a 640\n 600\n" {
		t.Errorf("the binary file and the modes read %q", got)
	}
	if got := s.exec(t, id, "test -L .env && test -L conf/deep/key.bin && echo links").Stdout; got != "links\n" {
		t.Error("secret files are not symlinks: their contents may be on the disk")
	}
	if s.opts.Phase1.Files {
		_, _, err := ReadFile(s.ctx(t), s.c, &nodev1.ReadFileRequest{SandboxId: id, Path: ".env"})
		wantCode(t, err, codes.InvalidArgument)
	}
}

func (s *suite) testEnvRevisions(t *testing.T, id string) {
	ctx := s.ctx(t)
	req := func(rev uint64, v string) *nodev1.ApplyEnvironmentRequest {
		return &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: rev, Env: map[string]string{"V": v},
			Files: []*nodev1.SecretFile{secretFile("v.txt", v), secretFile("/abs", v)}}
	}
	check := func(want string) {
		t.Helper()
		if got := s.exec(t, id, `echo "$V $(cat v.txt)"`).Stdout; got != want+" "+want+"\n" {
			t.Errorf("in force: %q, want %s", got, want)
		}
	}
	first := s.apply(t, req(20, "a"))
	check("a")
	// Full replacement: what revision 10 set is gone.
	if got := s.exec(t, id, `echo "${TRICKY-unset}"; ls -A . conf/deep`).Stdout; !strings.HasPrefix(got, "unset\n") || strings.Contains(got, ".env\n") || strings.Contains(got, "key.bin") {
		t.Errorf("left of the revision before: %q", got)
	}
	again := s.apply(t, req(20, "a"))
	if again.Revision != 20 || skips(again.Skipped) != skips(first.Skipped) || skips(first.Skipped) != "/abs:ABSOLUTE" {
		t.Errorf("replay = %v, first was %v", again, first)
	}
	_, err := s.c.ApplyEnvironment(ctx, req(20, "b"))
	wantCode(t, err, codes.AlreadyExists)
	check("a")
	if res := s.apply(t, req(19, "late")); res.Revision != 20 {
		t.Errorf("a late call returned revision %d, want 20", res.Revision)
	}
	check("a")
	if res := s.apply(t, req(21, "c")); res.Revision != 21 {
		t.Errorf("revision %d, want 21", res.Revision)
	}
	check("c")

	// A file the user put in the symlink's place is the user's.
	s.exec(t, id, "rm v.txt; echo mine > v.txt")
	if res := s.apply(t, req(22, "d")); skips(res.Skipped) != "v.txt:EXISTS /abs:ABSOLUTE" {
		t.Errorf("skipped %q", skips(res.Skipped))
	}
	s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 23})
	if got := s.exec(t, id, `cat v.txt; echo "${V-unset}"`).Stdout; got != "mine\nunset\n" {
		t.Errorf("after an empty environment: %q", got)
	}
}

func (s *suite) testEnvPaths(t *testing.T, id string) {
	s.exec(t, id, "ln -s /tmp outside; ln -s .. up; mkdir -p dir real; ln -s real inside; echo f > plain")
	long := strings.Repeat("x", 1025)
	longName := strings.Repeat("n", 256) // a file system takes 255
	res := s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 30, Files: []*nodev1.SecretFile{
		secretFile("", "x"), secretFile("/home/user/abs", "x"), secretFile("../up.txt", "x"), secretFile("a/../../b", "x"),
		secretFile("outside/o.txt", "x"), secretFile("up/u.txt", "x"), secretFile("dir", "x"), secretFile("plain", "x"),
		secretFile("plain/p.txt", "x"), secretFile(long, "x"),
		secretFile(longName, "x"), secretFile(longName+"/f", "x"), secretFile("dir/"+longName, "x"),
		secretFile("dir/"+longName[1:], "longest"), secretFile(longName[1:]+"/f", "parent"),
		secretFile("inside/i.txt", "linked"), secretFile("./ok/../fine.txt", "fine"),
	}})
	want := ":INVALID /home/user/abs:ABSOLUTE ../up.txt:ESCAPES a/../../b:ESCAPES outside/o.txt:ESCAPES up/u.txt:ESCAPES " +
		"dir:EXISTS plain:EXISTS plain/p.txt:NOT_A_DIRECTORY " + long + ":INVALID " +
		longName + ":INVALID " + longName + "/f:INVALID dir/" + longName + ":INVALID"
	if got := skips(res.Skipped); got != want {
		t.Errorf("skipped\n%s\nwant\n%s", got, want)
	}
	if got := s.exec(t, id, "cat real/i.txt fine.txt dir/"+longName[1:]+" "+longName[1:]+"/f plain").Stdout; got != "linkedfinelongestparentf\n" {
		t.Errorf("the usable files read %q", got)
	}
	if got := s.exec(t, id, "ls outside/o.txt ../up.txt ../u.txt ../b 2>/dev/null | wc -l").Stdout; strings.TrimSpace(got) != "0" {
		t.Error("a secret file escaped /home/user")
	}
}

// testEnvNotWritable: a path on a file system that refuses it is skipped, and
// the rest of the set is in force.
func (s *suite) testEnvNotWritable(t *testing.T, id string) {
	if s.opts.ReadOnlyDir == nil {
		t.Skip("no Options.ReadOnlyDir: nothing makes a directory unwritable")
	}
	s.exec(t, id, "mkdir readonly")
	undo, err := s.opts.ReadOnlyDir(s.ctx(t), t, s.c, id, "readonly")
	if err != nil {
		t.Fatalf("ReadOnlyDir: %v", err)
	}
	undone := false
	defer func() {
		if !undone {
			undo()
		}
	}()
	req := &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 35, Env: map[string]string{"NW": "set"}, Files: []*nodev1.SecretFile{
		secretFile("nw-before.txt", "b"), secretFile("readonly/f.txt", plantedSecret), secretFile("readonly/new/g.txt", plantedSecret), secretFile("nw-after.txt", "a"),
	}}
	for _, call := range []string{"first call", "repeat"} {
		res := s.apply(t, req)
		if got := skips(res.Skipped); got != "readonly/f.txt:NOT_WRITABLE readonly/new/g.txt:NOT_WRITABLE" || res.Revision != 35 {
			t.Errorf("%s: revision %d, skipped %q", call, res.Revision, got)
		}
		if got := s.vm(t, id).EnvironmentRevision; got != 35 {
			t.Errorf("%s: VM.environment_revision = %d", call, got)
		}
		if got := s.exec(t, id, `cat nw-before.txt nw-after.txt; echo " $NW"`).Stdout; got != "ba set\n" {
			t.Errorf("%s: the other files and the variable read %q", call, got)
		}
	}
	undone = true
	if err := undo(); err != nil {
		t.Fatalf("make the directory writable again: %v", err)
	}
	req.Revision = 36
	if res := s.apply(t, req); res.Revision != 36 || len(res.Skipped) != 0 {
		t.Errorf("once it is writable: revision %d, skipped %q", res.Revision, skips(res.Skipped))
	}
	if got := s.exec(t, id, "cat readonly/f.txt readonly/new/g.txt").Stdout; got != plantedSecret+plantedSecret {
		t.Errorf("once it is writable the files read %q", got)
	}
}

func (s *suite) testEnvScrub(t *testing.T, id string) {
	longName := strings.Repeat("n", 256) // a file system takes 255
	s.exec(t, id, "mkdir -p .ssh .config/gh olddir; echo k > .ssh/id_ed25519; echo p > .ssh/id_ed25519.pub; echo a > .ssh/authorized_keys; "+
		"echo c > .git-credentials; echo h > .config/gh/hosts.yml; echo o > old.env; echo keep > keep.txt; ln -s keep.txt oldlink; echo l > olddir/"+longName[1:])
	s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 40, Env: map[string]string{"OLD": "1"}, Files: []*nodev1.SecretFile{secretFile("applied.txt", "x")}})
	if got := s.exec(t, id, "cat .git-credentials old.env").Stdout; got != "c\no\n" {
		t.Errorf("without scrub the user's files read %q", got)
	}
	res := s.apply(t, &nodev1.ApplyEnvironmentRequest{
		SandboxId: id, Revision: 41, Scrub: true,
		ScrubPaths: []string{"old.env", "oldlink", "missing", "olddir", "/etc/passwd", "../x",
			longName, longName + "/f", "olddir/" + longName, "olddir/" + longName[1:]},
		Files: []*nodev1.SecretFile{secretFile("old.env", "new"), secretFile("/abs", "x")},
	})
	if got := skips(res.Skipped); got != "/abs:ABSOLUTE olddir:IS_A_DIRECTORY /etc/passwd:ABSOLUTE ../x:ESCAPES "+
		longName+":INVALID "+longName+"/f:INVALID olddir/"+longName+":INVALID" {
		t.Errorf("skipped %q", got)
	}
	got := s.exec(t, id, `for f in .ssh/id_ed25519 .ssh/id_ed25519.pub .git-credentials .config/gh/hosts.yml oldlink applied.txt olddir/*; do [ -e $f ] || [ -L $f ] && echo $f; done; cat .ssh/authorized_keys keep.txt old.env; echo "${OLD-unset}"`).Stdout
	if got != "a\nkeep\nnewunset\n" {
		t.Errorf("after the scrub: %q", got)
	}
}

// testEnvLargest: the documented limits fit every hop's message size.
func (s *suite) testEnvLargest(t *testing.T, id string) {
	env := map[string]string{}
	for i := range 8 { // 8 * (4 + 131066) = 1 MiB - 16
		env[fmt.Sprintf("BIG%d", i)] = strings.Repeat("v", 128<<10-2-4)
	}
	res := s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 50, Env: env, Files: []*nodev1.SecretFile{
		secretFile("big.bin", strings.Repeat("b", 2<<20)),
	}})
	if len(res.Skipped) != 0 {
		t.Errorf("skipped %v", res.Skipped)
	}
	if got := s.exec(t, id, "echo ${#BIG7}; wc -c < big.bin").Stdout; strings.Join(strings.Fields(got), " ") != "131066 2097152" {
		t.Errorf("sizes %q", got)
	}
	s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 51})
}

func (s *suite) testEnvErrors(t *testing.T, id string) {
	ctx := s.ctx(t)
	many := map[string]string{}
	for i := range 1025 {
		many[fmt.Sprintf("V%d", i)] = ""
	}
	var files []*nodev1.SecretFile
	var paths []string
	for i := range 257 {
		paths = append(paths, fmt.Sprint(i))
		if i < 129 {
			files = append(files, secretFile(fmt.Sprint(i), ""))
		}
	}
	for what, req := range map[string]*nodev1.ApplyEnvironmentRequest{
		"revision 0":                {Env: map[string]string{"A": "b"}, OpenIngress: true},
		"revision 0 alone":          {},
		"bad name":                  {Revision: 60, Env: map[string]string{"1A": plantedSecret}},
		"name with =":               {Revision: 60, Env: map[string]string{"A=B": plantedSecret}},
		"NUL in a value":            {Revision: 60, Env: map[string]string{"A": plantedSecret + "\x00"}},
		"large value":               {Revision: 60, Env: map[string]string{"A": strings.Repeat("x", 128<<10-2)}},
		"many variables":            {Revision: 60, Env: many},
		"many files":                {Revision: 60, Files: files},
		"large files":               {Revision: 60, Files: []*nodev1.SecretFile{secretFile("a", strings.Repeat("x", 2<<20)), secretFile("b", "x")}},
		"a path twice":              {Revision: 60, Files: []*nodev1.SecretFile{secretFile("a", plantedSecret), secretFile("./a", "x")}},
		"bad mode":                  {Revision: 60, Files: []*nodev1.SecretFile{{Path: "a", Mode: 0o1777}}},
		"scrub_paths without scrub": {Revision: 60, ScrubPaths: []string{"a"}},
		"many scrub_paths":          {Revision: 60, Scrub: true, ScrubPaths: paths},
	} {
		req.SandboxId = id
		_, err := s.c.ApplyEnvironment(ctx, req)
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("%s: %v, want INVALID_ARGUMENT", what, err)
		}
		if err != nil && strings.Contains(err.Error(), plantedSecret) {
			t.Errorf("%s: the error quotes a secret", what)
		}
	}
	if got := s.vm(t, id).EnvironmentRevision; got != 51 {
		t.Errorf("a refused call changed the revision to %d", got)
	}
	_, err := s.c.ApplyEnvironment(ctx, &nodev1.ApplyEnvironmentRequest{SandboxId: ids.Sandbox(), Revision: 1})
	wantCode(t, err, codes.NotFound)
}

// testEnvNotInSnapshot: a copy of the disk has neither variables nor
// contents, even while the source runs with them.
func (s *suite) testEnvNotInSnapshot(t *testing.T) {
	ctx := s.groupCtx(t)
	src := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: src, Revision: 1, Env: map[string]string{"SECRET": plantedSecret},
		Files: []*nodev1.SecretFile{secretFile(".env", plantedSecret)}})
	s.exec(t, src, "echo data > data.txt; sync")
	snap := "envsnap-" + src
	if _, err := s.c.SaveSnapshot(ctx, &nodev1.SaveSnapshotRequest{SandboxId: src, SnapshotId: snap}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := s.c.DeleteSnapshot(ctx, &nodev1.DeleteSnapshotRequest{SnapshotId: snap}); err != nil {
			t.Errorf("cleanup DeleteSnapshot: %v", err)
		}
	})
	copies := []*nodev1.CreateVMRequest{{FromSnapshot: snap}}
	if s.opts.Phase2.Snapshots {
		copies = append(copies, &nodev1.CreateVMRequest{FromManifest: s.snapshot(t, src, newChain(), 0).ManifestKey})
	}
	for _, req := range copies {
		id := s.create(t, req).SandboxId
		if got := s.vm(t, id).EnvironmentRevision; got != 0 {
			t.Errorf("the copy has revision %d", got)
		}
		got := s.exec(t, id, `cat data.txt; echo "${SECRET-unset}"; cat .env 2>/dev/null || echo unreadable`).Stdout
		if got != "data\nunset\nunreadable\n" {
			t.Errorf("the copy reads %q", got)
		}
		// The dangling symlink is still recognized as no file of the user's.
		res := s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 1, Files: []*nodev1.SecretFile{secretFile(".env", "other")}})
		if len(res.Skipped) != 0 {
			t.Errorf("skipped %v", res.Skipped)
		}
		if got := s.exec(t, id, "cat .env").Stdout; got != "other" {
			t.Errorf("the copy's own .env reads %q", got)
		}
		s.remove(t, id) // a node may have no room for a second copy
	}
	if got := s.exec(t, src, "cat .env").Stdout; got != plantedSecret {
		t.Errorf("the source's .env reads %q", got)
	}
}

func (s *suite) testEnvEndsWithStop(t *testing.T) {
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{}).SandboxId
	req := &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 7, Env: map[string]string{"SECRET": plantedSecret},
		Files: []*nodev1.SecretFile{secretFile(".env", plantedSecret)}}
	s.apply(t, req)
	if vm := s.stop(t, id); vm.EnvironmentRevision != 0 {
		t.Errorf("a STOPPED VM has revision %d", vm.EnvironmentRevision)
	}
	_, err := s.c.ApplyEnvironment(ctx, req)
	wantCode(t, err, codes.FailedPrecondition)
	vm, err := s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("StartVM: %v", err)
	}
	if vm.EnvironmentRevision != 0 {
		t.Errorf("after StartVM the revision is %d", vm.EnvironmentRevision)
	}
	s.testEnvComesBack(t, id, req)
}

func (s *suite) testEnvEndsWithReset(t *testing.T) {
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{HoldIngress: true}).SandboxId
	req := &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 7, Env: map[string]string{"SECRET": plantedSecret},
		Files: []*nodev1.SecretFile{secretFile(".env", plantedSecret)}}
	s.apply(t, req)
	vm, err := s.c.ResetVM(ctx, &nodev1.ResetVMRequest{SandboxId: id})
	if err != nil {
		t.Fatalf("ResetVM: %v", err)
	}
	if vm.EnvironmentRevision != 0 || !vm.IngressHeld {
		t.Errorf("after ResetVM: revision %d, ingress held %v; want 0 and still held", vm.EnvironmentRevision, vm.IngressHeld)
	}
	s.testEnvComesBack(t, id, req)
}

// testEnvComesBack: after the guest's RAM was lost nothing of req is left,
// and the same revision applies again.
func (s *suite) testEnvComesBack(t *testing.T, id string, req *nodev1.ApplyEnvironmentRequest) {
	t.Helper()
	show := `echo "${SECRET-unset}"; cat .env 2>/dev/null || echo unreadable`
	if got := s.exec(t, id, show).Stdout; got != "unset\nunreadable\n" {
		t.Errorf("before the environment is applied again: %q", got)
	}
	if res := s.apply(t, req); res.Revision != req.Revision || len(res.Skipped) != 0 {
		t.Errorf("applied again: %v", res)
	}
	if got := s.exec(t, id, show).Stdout; got != plantedSecret+"\n"+plantedSecret {
		t.Errorf("after the environment was applied again: %q", got)
	}
}

func (s *suite) testEnvHoldIngress(t *testing.T) {
	ctx := s.groupCtx(t)
	id := s.create(t, &nodev1.CreateVMRequest{HoldIngress: true}).SandboxId
	var access *nodev1.SSHAccess
	check := func(when string, held bool) {
		t.Helper()
		if got := s.vm(t, id).IngressHeld; got != held {
			t.Errorf("%s: ingress_held %v, want %v", when, got, held)
		}
		if s.opts.DialSSH == nil {
			return
		}
		a, err := s.c.AddSSHKey(ctx, &nodev1.AddSSHKeyRequest{SandboxId: id, PublicKey: TestPublicKey(t, "hold")})
		if err != nil {
			t.Fatalf("%s: AddSSHKey: %v", when, err)
		}
		access = a
		if err := s.opts.DialSSH(ctx, t, access); (err != nil) != held {
			t.Errorf("%s: SSH connection: %v, held %v", when, err, held)
		}
	}
	check("after CreateVM", true)
	s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 5, Env: map[string]string{"A": "1"}})
	check("after ApplyEnvironment without open_ingress", true)
	s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 4, OpenIngress: true})
	check("after a late call", true)
	if s.opts.RestartNode != nil {
		if err := s.opts.RestartNode(ctx, t, s.c); err != nil {
			t.Fatalf("RestartNode: %v", err)
		}
		check("after a node restart", true)
		if got := s.vm(t, id).EnvironmentRevision; got != 5 {
			t.Errorf("after a node restart the revision is %d, want 5", got)
		}
	}
	if res := s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, OpenIngress: true}); res.Revision != 5 {
		t.Errorf("revision 0 returned %d, want the one in force, 5", res.Revision)
	}
	check("after revision 0 with open_ingress", false)
	if got := s.exec(t, id, "echo $A").Stdout; got != "1\n" {
		t.Errorf("opening the ingress changed the environment: A=%q", got)
	}
	if !s.opts.Phase1.Stop {
		return
	}
	start := func(hold bool) {
		t.Helper()
		if vm := s.stop(t, id); vm.IngressHeld {
			t.Error("a STOPPED VM holds its ingress")
		}
		if _, err := s.c.StartVM(ctx, &nodev1.StartVMRequest{SandboxId: id, HoldIngress: hold}); err != nil {
			t.Fatalf("StartVM: %v", err)
		}
	}
	start(true)
	check("after StartVM with hold_ingress", true)
	s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 6})
	s.apply(t, &nodev1.ApplyEnvironmentRequest{SandboxId: id, Revision: 6, OpenIngress: true})
	check("after the same revision with open_ingress", false)
	start(true)
	start(false)
	check("after StartVM without hold_ingress", false)
}
