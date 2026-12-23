package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/guest"
	"github.com/nathabonfim59/bamboo-raft/internal/guest/session"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

const (
	sessionSecret = "planted-secret-value-0451"
	sessionTricky = "two\nlines, 'quotes' \"double\" $HOME `id` $(id) \\ end \n\n"
)

// sessionStoreDir is the environment store as a plain directory.
type sessionStoreDir struct{}

func (sessionStoreDir) Mounted(dir string) (bool, error) {
	_, err := os.Stat(dir)
	return err == nil, nil
}
func (sessionStoreDir) Mount(dir string) error { return os.Mkdir(dir, 0o755) }

type sessionNoFreezer struct{}

func (sessionNoFreezer) Freeze() error { return nil }
func (sessionNoFreezer) Thaw() error   { return nil }

// sessionApply puts variables in force in the store at dir with an agent that
// is gone when it returns: sessions never need one.
func sessionApply(t *testing.T, dir string, env map[string]string) {
	t.Helper()
	home := t.TempDir()
	svc, err := guest.New(guest.Config{UID: os.Getuid(), GID: os.Getgid(), NoSetGroups: true, HomeRoot: home, TmpRoot: home,
		Freezer: sessionNoFreezer{}, EnvDir: dir, EnvMounter: sessionStoreDir{}})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Shutdown(context.Background())
	ping, err := svc.Ping(t.Context(), &guestv1.PingRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ApplyEnvironment(t.Context(), &guestv1.ApplyEnvironmentRequest{Revision: ping.GetEnvironmentRevision() + 1, Env: env}); err != nil {
		t.Fatal(err)
	}
}

// sessionBreak withdraws the set, as a failed apply does.
func sessionBreak(t *testing.T, dir string) {
	t.Helper()
	link := filepath.Join(dir, session.CurrentLink)
	if err := errors.Join(os.Remove(link), os.Symlink(session.BrokenTarget, link)); err != nil {
		t.Fatal(err)
	}
}

func sessionBuild(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "bbraft-guest")
	if out, err := exec.CommandContext(t.Context(), "go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

// TestSessionCommand runs the real program as sshd does, without sshd.
func TestSessionCommand(t *testing.T) {
	bin := sessionBuild(t)
	dir := filepath.Join(t.TempDir(), "env")
	run := func(command *string, stdin string) (string, string, int) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, bin, "session", "-store", dir, "-sftp", "echo the subsystem")
		cmd.Env = []string{"HOME=" + t.TempDir(), "PATH=/usr/bin:/bin", "SHLVL=1", "_=x", "OLDPWD=/nowhere"}
		if command != nil {
			cmd.Env = append(cmd.Env, "SSH_ORIGINAL_COMMAND="+*command)
		}
		cmd.Stdin = strings.NewReader(stdin)
		var stdout, stderr bytes.Buffer
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		if err := cmd.Run(); err != nil && cmd.ProcessState == nil {
			t.Fatal(err)
		}
		return stdout.String(), stderr.String(), cmd.ProcessState.ExitCode()
	}
	show := `printf '%s|%s|%s|%s' "${T-unset}" "${E-unset}" "${SSH_ORIGINAL_COMMAND-unset}" "${OLDPWD-unset}"; exit 7`

	if out, stderr, code := run(&show, ""); out != "unset|unset|unset|unset" || stderr != "" || code != 7 {
		t.Errorf("without a set: %q, %q, exit %d", out, stderr, code)
	}
	sessionApply(t, dir, map[string]string{"T": sessionTricky, "E": "", "SECRET": sessionSecret})
	if out, stderr, code := run(&show, ""); out != sessionTricky+"||unset|unset" || stderr != "" || code != 7 {
		t.Errorf("with a set: %q, %q, exit %d", out, stderr, code)
	}
	if out, _, code := run(nil, `printf %s "$SECRET"; exit 3`+"\n"); out != sessionSecret || code != 3 {
		t.Errorf("script on stdin: %q, exit %d", out, code)
	}

	sessionBreak(t, dir)
	for _, tt := range []struct {
		name    string
		command *string
		refused bool
	}{
		{"command", new("echo ran"), true},
		{"empty command", new(""), true},
		{"script on stdin", nil, true},
		{"looks like scp", new("scpx -t /nowhere"), true},
		{"sftp", new("echo the subsystem"), false},
		{"sftp from OpenSSH 9.6", new("echo the subsystem "), false},
		{"looks like sftp", new("echo the subsystem x"), true},
		{"scp", new("scp -t /nowhere/at/all"), false},
	} {
		out, stderr, code := run(tt.command, "echo ran\n")
		if tt.refused != (code == session.ExitBroken) || tt.refused && out != "" {
			t.Errorf("%s with a broken set: %q, exit %d, refused %v", tt.name, out, code, tt.refused)
		}
		if first, _, _ := strings.Cut(stderr, "\n"); !strings.HasPrefix(first, "bbraft: ") || strings.Contains(stderr, "SECRET") {
			t.Errorf("%s: stderr %q", tt.name, stderr)
		}
	}
}

// sessionHost is an sshd of the test's own on a loopback port. As in the image
// it runs as root with privilege separation, and for a user called user, who
// is the one that runs the test: in a user namespace that has both, where root
// is one of the user's subordinate ids. It has its own root directory, since
// sshd runs an AuthorizedKeysCommand only from directories that root owns, with
// its own user database, home directory and /run, so a session reads nothing of
// the machine's user.
type sessionHost struct {
	t          *testing.T
	base, home string
	store      string // at /run/bbraft/env for the sessions
	config     string // of ssh, scp and sftp; the host is called guest
	sftp       string // the sftp subsystem's command
	syslog     net.PacketConn
}

// newSessionHost starts sshd with the image's configuration; the parts that
// depend on the machine are replaced. Without wrapper, the two settings that
// put the wrapper in place are left out. It skips without sshd or namespaces.
func newSessionHost(t *testing.T, bin, shell string, wrapper bool) *sessionHost {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("needs an unprivileged user")
	}
	sshd, err := exec.LookPath("sshd")
	if err != nil {
		if sshd = "/usr/sbin/sshd"; exec.Command("test", "-x", sshd).Run() != nil {
			t.Skip("no sshd")
		}
	}
	if sshd, err = filepath.EvalSymlinks(sshd); err != nil {
		t.Fatal(err)
	}
	sftp := ""
	for _, p := range []string{"/usr/lib/openssh/sftp-server", "/usr/lib/ssh/sftp-server"} {
		if _, err := os.Stat(p); err == nil {
			sftp = p
		}
	}
	if sftp == "" {
		t.Skip("no sftp-server")
	}
	if shell, err = exec.LookPath(shell); err != nil {
		t.Skipf("no %v", err)
	}
	uid, gid := strconv.Itoa(os.Getuid()), strconv.Itoa(os.Getgid())
	namespace := []string{"-Umpf", "--kill-child", "--map-user=" + uid, "--map-users=auto", "--map-group=" + gid, "--map-groups=auto", "-S", "0", "-G", "0"}
	if out, err := exec.Command("unshare", append(namespace, "mount", "-t", "tmpfs", "none", "/mnt")...).CombinedOutput(); err != nil {
		t.Skipf("no user namespace with subordinate ids (newuidmap and /etc/subuid): %v %s", err, out)
	}

	h := &sessionHost{t: t, base: t.TempDir(), sftp: sftp}
	h.home, h.store, h.config = h.base+"/home", h.base+"/store", h.base+"/ssh_config"
	write := func(name, data string) {
		t.Helper()
		if err := errors.Join(os.MkdirAll(filepath.Dir(name), 0o700), os.WriteFile(name, []byte(data), 0o600)); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []string{h.home, h.store} {
		if err := os.Mkdir(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range []string{"host", "client"} {
		if out, err := exec.Command("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", h.base+"/"+key).CombinedOutput(); err != nil {
			t.Fatalf("ssh-keygen: %v\n%s", err, out)
		}
	}
	public, err := os.ReadFile(h.base + "/client.pub")
	if err != nil {
		t.Fatal(err)
	}
	write(h.home+"/.ssh/authorized_keys", string(public))
	for _, rc := range []string{".bashrc", ".zshrc"} {
		write(h.home+"/"+rc, "echo rc >> ~/rc.log; PS1='ready> '\n")
	}
	write(h.base+"/passwd", fmt.Sprintf("root:x:0:0::/root:/bin/sh\nsshd:x:74:74::/:/bin/false\nuser:x:%d:%d::%s:%s\n", os.Getuid(), os.Getgid(), h.home, shell))

	write(h.base+"/group", fmt.Sprintf("root:x:0:\ntty:x:5:\nsshd:x:74:\nuser:x:%d:\n", os.Getgid()))
	for _, name := range []string{"/passwd", "/group"} {
		if err := os.Chmod(h.base+name, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if h.syslog, err = net.ListenPacket("unixgram", h.base+"/syslog"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.syslog.Close() })

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := strconv.Itoa(ln.Addr().(*net.TCPAddr).Port)
	ln.Close()
	image, err := os.ReadFile("../../images/mkosi.extra/etc/ssh/sshd_config")
	if err != nil {
		t.Fatal(err)
	}
	config := string(image)
	const program, inRoot = "/usr/local/bin/bbraft-guest", "/opt/bbraft-guest"
	if strings.Count(config, program+" ") != 2 || strings.Count(config, " authorized-keys ") != 1 {
		t.Fatal("the image's sshd_config does not have the one AuthorizedKeysCommand that is expected")
	}
	config = strings.ReplaceAll(config, program+" ", inRoot+" ")
	config = strings.Replace(config, " authorized-keys ", " authorized-keys -log "+h.base+"/syslog ", 1)
	config = strings.ReplaceAll(config, "/usr/lib/openssh/sftp-server", sftp)
	replace := map[string]string{
		"Port": "Port " + port, "ListenAddress": "ListenAddress 127.0.0.1", "HostKey": "HostKey " + h.base + "/host",
		"PidFile": "PidFile none", "UsePAM": "UsePAM no",
	}
	if !wrapper {
		replace["AuthorizedKeysFile"], replace["AuthorizedKeysCommand"] = "AuthorizedKeysFile .ssh/authorized_keys", ""
		replace["AuthorizedKeysCommandUser"], replace["PermitUserEnvironment"] = "", "PermitUserEnvironment no"
	}
	for key, line := range replace {
		re := regexp.MustCompile(`(?m)^` + key + ` .*$`)
		if len(re.FindAllString(config, -1)) != 1 {
			t.Fatalf("the image's sshd_config has no single %s", key)
		}
		config = re.ReplaceAllLiteralString(config, line)
	}
	// Since 9.8, sshd shuts out an address after some refused logins; the
	// image's 9.6 does not know the setting.
	const penalties = "PerSourcePenalties no"
	if exec.Command(sshd, "-T", "-f", "/dev/null", "-h", h.base+"/host", "-o", penalties).Run() == nil {
		config += "\n" + penalties + "\n"
	}
	write(h.base+"/sshd_config", config)
	write(h.config, fmt.Sprintf("Host guest\n HostName 127.0.0.1\n Port %s\n User user\n IdentityFile %s/client\n IdentitiesOnly yes\n IdentityAgent none\n"+
		" StrictHostKeyChecking no\n UserKnownHostsFile /dev/null\n GlobalKnownHostsFile /dev/null\n LogLevel ERROR\n BatchMode yes\n", port, h.base))

	script, err := filepath.Abs("../../images/mkosi.extra/etc/profile.d/30-bbraft-env.sh")
	if err != nil {
		t.Fatal(err)
	}
	// sshd refuses directories that the group can write to, as a umask of 002
	// makes them.
	setup := `set -e
umask 022
R="$BASE/root"
mkdir "$R"
mount -t tmpfs -o mode=755 none "$R"
for d in /bin /sbin /lib /lib32 /lib64 /usr /etc /dev; do
	if [ -L "$d" ]; then cp -P "$d" "$R$d"
	elif [ -d "$d" ]; then mkdir "$R$d"; mount --rbind "$d" "$R$d"; fi
done
mkdir "$R/proc" "$R/run" "$R/opt" "$R/root" "$R/tmp"
chmod 1777 "$R/tmp"
mount -t proc none "$R/proc"
cp "$BIN" "$R/opt/bbraft-guest"
chmod 755 "$R/opt/bbraft-guest"
mkdir -p "$R/run/sshd" "$R/run/bbraft/env" "$R$BASE"
[ ! -d "$R/usr/share/empty.sshd" ] || mount -t tmpfs -o mode=755 none "$R/usr/share/empty.sshd"
mount --bind "$BASE" "$R$BASE"
mount --bind "$BASE/store" "$R/run/bbraft/env"
mount --bind "$BASE/passwd" "$R/etc/passwd"
mount --bind "$BASE/group" "$R/etc/group"
mount -t devpts -o newinstance,ptmxmode=0666,gid=5,mode=620 none "$R/dev/pts"
mount --bind "$R/dev/pts/ptmx" "$R/dev/ptmx"
echo 'welcome text' > "$R/run/motd.dynamic"
mount -t tmpfs none "$R/etc/profile.d"
cat "$SCRIPT" > "$R/etc/profile.d/30-bbraft-env.sh"
exec chroot "$R" timeout --foreground 600 "$SSHD" -D -e -f "$BASE/sshd_config"`
	log, err := os.Create(h.base + "/log")
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	cmd := exec.Command("unshare", append(namespace, "sh", "-c", setup)...)
	cmd.Env = []string{"PATH=/usr/sbin:/usr/bin:/sbin:/bin", "BASE=" + h.base, "SCRIPT=" + script, "SSHD=" + sshd, "BIN=" + bin}
	cmd.Stdout, cmd.Stderr = log, log
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) // and with its init, the namespace
		cmd.Wait()
	})
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		conn, err := net.Dial("tcp", "127.0.0.1:"+port)
		if err == nil {
			conn.Close()
			return h
		}
		if time.Now().After(deadline) {
			out, _ := os.ReadFile(h.base + "/log")
			t.Fatalf("sshd does not listen: %v\n%s", err, out)
		}
	}
}

// run starts a client program (ssh, scp, sftp) and returns what it printed.
func (h *sessionHost) run(stdin []byte, program string, args ...string) (stdout, stderr string, code int) {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(h.t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, program, append([]string{"-F", h.config}, args...)...)
	cmd.Env = []string{"PATH=/usr/bin:/bin", "TERM=xterm", "HOME=" + h.base}
	cmd.Stdin = bytes.NewReader(stdin)
	var out, errs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errs
	cmd.WaitDelay = time.Second
	if err := cmd.Run(); err != nil && (cmd.ProcessState == nil || ctx.Err() != nil) {
		h.t.Fatalf("%s %q: %v\n%s%s", program, args, err, out.String(), errs.String())
	}
	return out.String(), errs.String(), cmd.ProcessState.ExitCode()
}

func sessionEnv() map[string]string {
	return map[string]string{"T": sessionTricky, "E": "", "SECRET": sessionSecret, "BIG": strings.Repeat("b", 128<<10-5)}
}

func TestSessionSSH(t *testing.T) {
	bin := sessionBuild(t)
	h := newSessionHost(t, bin, "bash", true)
	sessionApply(t, h.store, sessionEnv())
	show := `printf '%s|%s|%s|%s' "$T" "${E-unset}" "$SECRET" "${#BIG}"`
	want := sessionTricky + "||" + sessionSecret + "|131067"

	t.Run("command", func(t *testing.T) {
		for _, command := range []string{show, "env -u T -u E -u SECRET -u BIG bash -lc " + sessionQuote(show), "env -u T -u E -u SECRET -u BIG sh -lc " + sessionQuote(show)} {
			if out, stderr, code := h.run(nil, "ssh", "guest", command); out != want || stderr != "" || code != 0 {
				t.Errorf("%s: %.300q, %q, exit %d", command, out, stderr, code)
			}
		}
	})
	t.Run("login shell keeps a call's value", func(t *testing.T) {
		if out, _, _ := h.run(nil, "ssh", "guest", `SECRET=call bash -lc 'echo $SECRET'`); out != "call\n" {
			t.Errorf("%q", out)
		}
	})
	t.Run("exit codes", func(t *testing.T) {
		for command, want := range map[string]int{"exit 0": 0, "exit 42": 42, "kill -TERM $$": 255, "no-such-command": 127} {
			if _, _, code := h.run(nil, "ssh", "guest", command); code != want {
				t.Errorf("%s: exit %d, want %d", command, code, want)
			}
		}
	})
	t.Run("binary stdin", func(t *testing.T) {
		data := make([]byte, 1<<20)
		rand.Read(data)
		if out, _, code := h.run(data, "ssh", "guest", "cat"); out != string(data) || code != 0 {
			t.Errorf("%d bytes came back, exit %d; or others", len(out), code)
		}
	})
	t.Run("interactive", func(t *testing.T) { sessionInteractive(t, h) })
	t.Run("copies", func(t *testing.T) { sessionCopies(t, h, "") })
	t.Run("forward", func(t *testing.T) { sessionForward(t, h) })

	t.Run("broken", func(t *testing.T) {
		sessionBreak(t, h.store)
		const warning = "bbraft: warning: the sandbox environment is incomplete; this session starts without its variables\n"
		for name, args := range map[string][]string{"command": {"guest", "echo ran"}, "command on a terminal": {"-tt", "guest", "echo ran"}, "script": {"guest"}} {
			out, stderr, code := h.run([]byte("echo ran\n"), "ssh", args...)
			if code != session.ExitBroken || strings.Contains("\n"+out, "\nran") || !strings.Contains(out+stderr, "incomplete") {
				t.Errorf("%s: %q, %q, exit %d", name, out, stderr, code)
			}
		}
		out, _, code := h.run([]byte("echo \"got-${SECRET-unset}\"; exit 5\n"), "ssh", "-tt", "guest")
		if !strings.Contains(out, strings.TrimSpace(warning)) || !strings.Contains(out, "got-unset") || code != 5 {
			t.Errorf("login: %q, exit %d", out, code)
		}
		sessionCopies(t, h, warning)
	})
}

// sessionInteractive logs in on a terminal.
func sessionInteractive(t *testing.T, h *sessionHost) {
	const typed = "echo \"got-$SECRET-${#BIG}\"; exit 6\n"
	out, _, code := h.run([]byte(typed), "ssh", "-tt", "guest")
	if !strings.Contains(out, "got-"+sessionSecret+"-131067") || code != 6 || !strings.Contains(out, "welcome text") {
		t.Errorf("%q, exit %d", out, code)
	}
	if err := os.WriteFile(h.home+"/.hushlogin", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if out, _, _ := h.run([]byte(typed), "ssh", "-tt", "guest"); strings.Contains(out, "welcome text") || !strings.Contains(out, "got-") {
		t.Errorf("with .hushlogin: %q", out)
	}
	if out, _, _ := h.run(nil, "ssh", "-tt", "guest", "true"); strings.Contains(out, "welcome text") {
		t.Errorf("a command got the welcome text: %q", out)
	}
}

// sessionCopies copies a file there and back with each program; scp -O
// shows warning; sshd drops what a subsystem writes to stderr.
func sessionCopies(t *testing.T, h *sessionHost, warning string) {
	data := make([]byte, 300_000)
	rand.Read(data)
	local := t.TempDir()
	if err := os.WriteFile(local+"/up", data, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, steps := range map[string][][]string{
		"scp":    {{"scp", local + "/up", "guest:remote file"}, {"scp", "guest:remote file", local + "/down"}},
		"scp -O": {{"scp", "-O", local + "/up", "guest:remote"}, {"scp", "-O", "guest:remote", local + "/down"}},
		"sftp":   {{"sftp", "guest"}},
	} {
		os.Remove(local + "/down")
		for _, step := range steps {
			_, stderr, code := h.run([]byte("put "+local+"/up there\nget there "+local+"/down\n"), step[0], step[1:]...)
			if code != 0 || strings.Contains(stderr, "bbraft") != (warning != "" && name == "scp -O") || !strings.Contains(stderr, warning) && name == "scp -O" {
				t.Errorf("%q: %q, exit %d", step, stderr, code)
			}
		}
		if got, err := os.ReadFile(local + "/down"); err != nil || !bytes.Equal(got, data) {
			t.Errorf("%s: %d bytes came back, %v", name, len(got), err)
		}
	}
}

// sessionForward opens a tunnel without a session (-N -L) to a listener here.
func sessionForward(t *testing.T, h *sessionHost) {
	target, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	go func() {
		for {
			conn, err := target.Accept()
			if err != nil {
				return
			}
			conn.Write([]byte("through"))
			conn.Close()
		}
	}()
	local, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := local.Addr().String()
	local.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "ssh", "-F", h.config, "-N", "-L", addr+":"+target.Addr().String(), "guest")
	cmd.Env = []string{"PATH=/usr/bin:/bin", "HOME=" + h.base}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer cmd.Wait()
	defer cancel()
	for ctx.Err() == nil {
		if conn, err := net.Dial("tcp", addr); err == nil {
			var buf bytes.Buffer
			buf.ReadFrom(conn)
			conn.Close()
			if buf.String() == "through" {
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Error("the tunnel never worked")
}

// TestSessionZsh: zsh as the user's login shell.
func TestSessionZsh(t *testing.T) {
	h := newSessionHost(t, sessionBuild(t), "zsh", true)
	sessionApply(t, h.store, sessionEnv())
	sessionInteractive(t, h)
	if out, stderr, code := h.run(nil, "ssh", "guest", `printf '%s|' "$T" "$SECRET"; [[ -n $ZSH_VERSION ]] && exit 9`); out != sessionTricky+"|"+sessionSecret+"|" || code != 9 {
		t.Errorf("%q, %q, exit %d", out, stderr, code)
	}
}

// sessionFacts prints what a process can tell about how it was started.
const sessionFacts = `echo "argv0=$0 flags=$- login=$(shopt -q login_shell && echo yes) shlvl=$SHLVL pwd=$PWD umask=$(umask)"
for i in 0 1 2; do test -t $i && echo "fd $i is a terminal"; echo "fd $i: $(readlink /proc/$$/fd/$i)"; done
echo "fds: $(cd /proc/$$/fd && echo *)"
set -- $(sed 's/.*) //' /proc/$$/stat); [ $3 = $$ ] && echo group leader; [ $4 = $$ ] && echo session leader; [ $6 = $$ ] && echo foreground; echo "tty_nr $5"
grep -E '^(Sig(Blk|Ign|Cgt)|ShdPnd|Groups|Cap|NoNewPrivs|Seccomp|Umask)' /proc/$$/status
ulimit -a; ulimit -Ha; nice; cat /proc/$$/oom_score_adj
test -t 0 && stty -a
env | sort
echo "parent: $(tr '\0' ' ' < /proc/$PPID/cmdline)"
exit
`

// TestSessionFacts compares a session through the wrapper with the same sshd
// without it. Without an environment only the welcome text may differ.
func TestSessionFacts(t *testing.T) {
	bin := sessionBuild(t)
	with, without := newSessionHost(t, bin, "bash", true), newSessionHost(t, bin, "bash", false)
	normal := func(h *sessionHost, out string) string {
		out = strings.ReplaceAll(strings.ReplaceAll(out, "\r", ""), h.base, "BASE")
		for pattern, with := range map[string]string{`(pipe|socket):\[\d+\]`: "$1", `(SSH_(?:CLIENT|CONNECTION)=).*`: "$1", `tty_nr \d{2,}`: "tty_nr N", `pts/\d+`: "PTS"} {
			out = regexp.MustCompile(pattern).ReplaceAllString(out, with)
		}
		return out
	}
	// A key with a command of its own goes past the wrapper: not even a
	// variable of sshd's configuration may show.
	for name, args := range map[string][]string{"own command": {"guest", "x"}, "own command -tt": {"-tt", "guest"}} {
		var got [2][]string
		for i, h := range []*sessionHost{with, without} {
			file := h.home + "/.ssh/authorized_keys"
			open, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(h.home+"/facts", []byte(sessionFacts), 0o600); err != nil {
				t.Fatal(err)
			}
			h.authorize(`command=". ./facts" ` + string(open))
			out, stderr, code := h.run(nil, "ssh", args...)
			h.authorize(string(open))
			if code != 0 || len(out) < 1000 {
				t.Fatalf("%s: %q, %q, exit %d", name, out, stderr, code)
			}
			log, _ := os.ReadFile(h.home + "/rc.log")
			os.Remove(h.home + "/rc.log")
			got[i] = append(strings.Split(normal(h, out+stderr), "\n"), fmt.Sprintf("~/.bashrc was read %d times", bytes.Count(log, []byte("rc\n"))))
		}
		for _, d := range sessionDiff(got[0], got[1]) {
			t.Errorf("%s: %s", name, d)
		}
	}
	for name, args := range map[string][]string{
		"command": {"guest", sessionFacts}, "command -tt": {"-tt", "guest", sessionFacts},
		"script": {"guest"}, "login -tt": {"-tt", "guest"},
	} {
		var got [2][]string
		for i, h := range []*sessionHost{with, without} {
			var stdin []byte
			if len(args) < 3 && args[len(args)-1] == "guest" {
				if err := os.WriteFile(h.home+"/facts", []byte(sessionFacts), 0o600); err != nil {
					t.Fatal(err)
				}
				stdin = []byte(". ./facts\n")
			}
			out, stderr, code := h.run(stdin, "ssh", args...)
			if code != 0 || len(out) < 1000 {
				t.Fatalf("%s: %q, %q, exit %d", name, out, stderr, code)
			}
			got[i] = strings.Split(normal(h, out+stderr), "\n")
			// Some builds of bash read ~/.bashrc for a command over SSH: then
			// once, not again for the shell that runs the wrapper.
			log, _ := os.ReadFile(h.home + "/rc.log")
			got[i] = append(got[i], fmt.Sprintf("~/.bashrc was read %d times", bytes.Count(log, []byte("rc\n"))))
			os.Remove(h.home + "/rc.log")
		}
		for _, d := range sessionDiff(got[0], got[1]) {
			if name == "login -tt" && d == "only with the wrapper: welcome text" {
				continue // here PAM is off and prints none
			}
			t.Errorf("%s: %s", name, d)
		}
	}
}

// sessionDiff lists the lines that only one side has.
func sessionDiff(with, without []string) (out []string) {
	for _, l := range with {
		if !slices.Contains(without, l) {
			out = append(out, "only with the wrapper: "+l)
		}
	}
	for _, l := range without {
		if !slices.Contains(with, l) {
			out = append(out, "only without: "+l)
		}
	}
	return out
}

func sessionQuote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

// TestProfileScript runs the image's profile script in every shell there is.
func TestProfileScript(t *testing.T) {
	image, err := os.ReadFile("../../images/mkosi.extra/etc/profile.d/30-bbraft-env.sh")
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "env")
	source := strings.ReplaceAll(string(image), session.DefaultDir, dir)
	if strings.Count(source, dir) < 2 {
		t.Fatal("the script does not use the store")
	}
	// The file goes away between the test and the read.
	pruned := regexp.MustCompile(`if \[ -r [^\]]*\]`).ReplaceAllString(source, "if true")
	if pruned == source {
		t.Fatal("the script has no test to take out")
	}
	shells := map[string][]string{}
	for name, argv := range map[string][]string{"bash": {"bash"}, "bash as sh": {"bash", "--posix"}, "dash": {"dash"}, "sh": {"sh"}} {
		if _, err := exec.LookPath(argv[0]); err == nil {
			shells[name] = argv
		}
	}
	run := func(argv []string, script string, env ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), argv[0], append(slices.Clone(argv[1:]), "-euc", script)...)
		cmd.Env = append([]string{"PATH=/usr/bin:/bin"}, env...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Errorf("%q: %v", argv, err)
		}
		return string(out)
	}
	show := "\nprintf '%s|%s|%s' \"${T-unset}\" \"${E-unset}\" \"${CALL-unset}\""
	for name, argv := range shells {
		if got := run(argv, source+show); got != "unset|unset|unset" {
			t.Errorf("%s without a set: %q", name, got)
		}
		if got := run(argv, pruned+show); got != "unset|unset|unset" {
			t.Errorf("%s with a set pruned meanwhile: %q", name, got)
		}
	}
	marker := filepath.Join(t.TempDir(), "executed")
	hostile := sessionTricky + "'; touch " + marker + "; echo '$(touch " + marker + ")`touch " + marker + "`"
	sessionApply(t, dir, map[string]string{"T": hostile, "E": "", "CALL": "set"})
	for name, argv := range shells {
		if got := run(argv, source+show, "CALL="); got != hostile+"||" {
			t.Errorf("%s: %q", name, got)
		}
		if got := run(argv, source+show); got != hostile+"||set" {
			t.Errorf("%s: %q", name, got)
		}
	}
	if _, err := os.Stat(marker); !errors.Is(err, fs.ErrNotExist) {
		t.Error("a value was executed")
	}
	sessionBreak(t, dir)
	for name, argv := range shells {
		if got := run(argv, source+show); got != "unset|unset|unset" {
			t.Errorf("%s with a broken set: %q", name, got)
		}
	}
	t.Logf("shells: %q", slices.Sorted(maps.Keys(shells)))
}

// TestProfileToolchain runs all the image's profile scripts in the order of
// /etc/profile: a GOTOOLCHAIN of the sandbox environment wins over the image's
// default, also in a login shell that nothing started with the variables.
func TestProfileToolchain(t *testing.T) {
	names, err := filepath.Glob("../../images/mkosi.extra/etc/profile.d/*.sh")
	if err != nil || len(names) < 3 {
		t.Fatalf("profile scripts: %q, %v", names, err)
	}
	dir := filepath.Join(t.TempDir(), "env")
	var script strings.Builder
	for _, name := range names { // sorted, as the shell's glob
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		script.WriteString(strings.ReplaceAll(string(data), session.DefaultDir, dir) + "\n")
	}
	script.WriteString(`printf '%s|%s' "${GOTOOLCHAIN-unset}" "$(env | grep -c ^GOTOOLCHAIN=)"`)
	check := func(what, want string, env ...string) {
		t.Helper()
		for _, shell := range []string{"bash", "sh"} {
			cmd := exec.CommandContext(t.Context(), shell, "-euc", script.String())
			cmd.Env = append([]string{"PATH=/usr/bin:/bin"}, env...)
			if out, err := cmd.CombinedOutput(); err != nil || string(out) != want+"|1" {
				t.Errorf("%s, %s: %q, %v; want %q", what, shell, out, err, want)
			}
		}
	}
	check("nothing set", "local")
	check("a command's value", "go1.26.0", "GOTOOLCHAIN=go1.26.0")
	check("set to nothing on purpose", "", "GOTOOLCHAIN=")
	sessionApply(t, dir, map[string]string{"GOTOOLCHAIN": "auto"})
	check("only in the set", "auto")
	check("a command's value over the set", "go1.26.0", "GOTOOLCHAIN=go1.26.0")
}

// authorize replaces the user's authorized_keys.
func (h *sessionHost) authorize(content string) {
	h.t.Helper()
	name := h.home + "/.ssh/authorized_keys"
	if err := errors.Join(os.RemoveAll(name), os.WriteFile(name, []byte(content), 0o600)); err != nil {
		h.t.Fatal(err)
	}
}

// logged returns what reached the system log since the last call.
func (h *sessionHost) logged() string {
	var out strings.Builder
	buf := make([]byte, 64<<10)
	for {
		h.syslog.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
		n, _, err := h.syslog.ReadFrom(buf)
		if err != nil {
			return out.String()
		}
		out.Write(append(buf[:n], '\n'))
	}
}

// sessionKeys are the client's key and certificates for it, the same on every
// host of a test.
type sessionKeys struct {
	dir                  string
	key, ca              string // public keys as lines, without a newline
	plainCert, forceCert string // file names
}

func newSessionKeys(t *testing.T) *sessionKeys {
	t.Helper()
	k := &sessionKeys{dir: t.TempDir()}
	keygen := func(args ...string) {
		t.Helper()
		if out, err := exec.Command("ssh-keygen", append([]string{"-q"}, args...)...).CombinedOutput(); err != nil {
			t.Fatalf("ssh-keygen %q: %v\n%s", args, err, out)
		}
	}
	read := func(name string) string {
		t.Helper()
		b, err := os.ReadFile(k.dir + "/" + name)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(string(b))
	}
	keygen("-t", "ed25519", "-N", "", "-C", "a comment", "-f", k.dir+"/key")
	keygen("-t", "ed25519", "-N", "", "-C", "ca", "-f", k.dir+"/ca")
	for name, options := range map[string][]string{"plain": nil, "force": {"-O", "force-command=echo CERT $SSH_ORIGINAL_COMMAND ${SECRET-none}"}} {
		keygen(append([]string{"-s", k.dir + "/ca", "-I", name, "-n", "user,other"}, append(options, k.dir+"/key.pub")...)...)
		if err := os.Rename(k.dir+"/key-cert.pub", k.dir+"/"+name+"-cert.pub"); err != nil {
			t.Fatal(err)
		}
	}
	k.key, k.ca = read("key.pub"), read("ca.pub")
	k.plainCert, k.forceCert = k.dir+"/plain-cert.pub", k.dir+"/force-cert.pub"
	return k
}

// TestSessionKeys: what the lines of authorized_keys say holds as without the
// wrapper. Every case runs against a plain sshd too, and only the sandbox
// variable may differ.
func TestSessionKeys(t *testing.T) {
	bin := sessionBuild(t)
	with, plain := newSessionHost(t, bin, "bash", true), newSessionHost(t, bin, "bash", false)
	sessionApply(t, with.store, map[string]string{"SECRET": sessionSecret})
	k := newSessionKeys(t)
	const (
		forced  = `command="echo KEY $SSH_ORIGINAL_COMMAND ${SECRET-none}" `
		forced2 = `command="echo OTHER $SSH_ORIGINAL_COMMAND ${SECRET-none}" `
		open    = "client <secret>\n" // the client's command ran, with the variables
		refused = "refused"
		limited = "KEY echo client ${SECRET-none} none\n"
	)
	key, ca := k.key+"\n", k.ca+"\n"
	tests := []struct {
		name, lines, cert, want string
		log                     string // what the log says, "" for nothing
	}{
		{name: "plain key", lines: key, want: open},
		{name: "command=", lines: forced + key, want: limited, log: "line 1: "},
		{name: "upper case", lines: strings.Replace(forced, "command", "COMMAND", 1) + key, want: limited, log: "line 1: "},
		{name: "restrict", lines: "restrict " + key, want: open},
		{name: "restrict and command=", lines: "restrict," + forced + key, want: limited, log: "line 1: "},
		{name: "command= and restrict", lines: strings.TrimSpace(forced) + ",restrict " + key, want: limited, log: "line 1: "},
		{name: "the key twice, command= first", lines: forced + key + key, want: limited, log: "line 1: "},
		{name: "the key twice, command= last", lines: key + forced + key, want: open, log: "line 2: "},
		{name: "two commands", lines: forced + key + forced2 + key, want: limited, log: "line 2: "},
		{name: "from elsewhere, then command=", lines: `from="192.0.2.1" ` + key + `from="127.0.0.1",` + forced + key, want: limited, log: "line 2: "},
		{name: "command= from elsewhere, then open", lines: `from="192.0.2.1",` + forced + key + key, want: open, log: "line 1: "},
		{name: "from elsewhere", lines: `from="192.0.2.1" ` + key, want: refused},
		{name: "expired", lines: `expiry-time="20200101" ` + key, want: refused},
		{name: "command= twice in a line, then another", lines: strings.TrimSpace(forced) + "," + forced + key + forced2 + key, want: strings.Replace(limited, "KEY", "OTHER", 1), log: "line 1: "},
		{name: "quotes and commas", lines: `command="echo KEY \"a, b\" 'c,d' ${SECRET-none}",no-pty ` + key, want: "KEY a, b c,d none\n", log: "line 1: "},
		{name: "command= inside a value", lines: `environment="X=a,command=\"echo no\" b",no-pty ` + key, want: open},
		{name: "command= inside a value and a real one", lines: `environment="X=\",command=",` + forced + key, want: limited, log: "line 1: "},
		{name: "command= in the comment", lines: key[:len(key)-1] + ` command="echo no"` + "\n", want: open},
		{name: "odd lines before", lines: "\n# comment\n  \ngarbage\nssh-ed25519 broken\nfrom=\"unclosed " + key + "unknown=\"x\" " + key + "\t " + key, want: open, log: "line 6: "},
		{name: "odd but good line", lines: "no-pty,,no-X11-forwarding " + key, want: "client none\n", log: "line 1: "},
		{name: "unknown option, then command=", lines: "future-option " + key + forced + key, want: limited, log: "line 2: "},
		{name: "options before blanks", lines: "\t no-pty \t " + key, want: open},
		{name: "CRLF", lines: strings.Join(strings.Fields(key)[:2], " ") + "\r\n", want: open},
		{name: "no newline at the end", lines: strings.TrimSpace(key), want: open},
		{name: "command= on another key", lines: forced + ca + key, want: open},
		{name: "another key only", lines: ca, want: refused},
		{name: "certificate", lines: "cert-authority " + ca, cert: k.plainCert, want: open},
		{name: "certificate, command= for the authority", lines: "cert-authority," + forced + ca, cert: k.plainCert, want: limited, log: "line 1: "},
		{name: "certificate with a command", lines: "cert-authority " + ca, cert: k.forceCert, want: strings.Replace(limited, "KEY", "CERT", 1), log: "line 1: "},
		{name: "certificate with a command, other lines", lines: forced + key + `cert-authority,principals="nobody" ` + ca + "cert-authority " + ca, cert: k.forceCert,
			want: strings.Replace(limited, "KEY", "CERT", 1), log: "line 3: "},
		{name: "two commands that differ", lines: "cert-authority," + forced + ca, cert: k.forceCert, want: refused, log: "line 1: "},
		{name: "principals of another", lines: `cert-authority,principals="nobody" ` + ca, cert: k.plainCert, want: refused},
		{name: "authority not marked", lines: ca, cert: k.plainCert, want: refused},
	}
	login := func(h *sessionHost, cert string, args ...string) (string, int) {
		t.Helper()
		// The client offers the certificate before the bare key.
		options := []string{"-o", "IdentityFile=" + k.dir + "/key"}
		if cert != "" {
			options = append(options, "-o", "CertificateFile="+cert)
		}
		config, err := os.ReadFile(h.config)
		if err != nil {
			t.Fatal(err)
		}
		own := strings.Replace(string(config), "IdentityFile "+h.base+"/client", "IdentityFile "+k.dir+"/key", 1)
		if err := os.WriteFile(h.base+"/key_config", []byte(own), 0o600); err != nil {
			t.Fatal(err)
		}
		defer func(config string) { h.config = config }(h.config)
		h.config = h.base + "/key_config"
		stdin := []byte("echo from-stdin ${SECRET-none}\n")
		if slices.Contains(args, "-tt") {
			stdin = nil // a terminal may echo it, or not if the command ends first
		}
		out, stderr, code := h.run(stdin, "ssh", append(options, args...)...)
		if code == 255 && strings.Contains(stderr, "Permission denied (publickey)") {
			return refused, code
		}
		return out, code
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, h := range []*sessionHost{with, plain} {
				h.authorize(tt.lines)
				want := strings.ReplaceAll(tt.want, "<secret>", "none")
				if h == with {
					want = strings.ReplaceAll(tt.want, "<secret>", sessionSecret)
				}
				h.logged()
				if got, code := login(h, tt.cert, "guest", "echo client ${SECRET-none}"); got != want {
					t.Errorf("wrapper %v: %q, exit %d; want %q", h == with, got, code, want)
				}
				log := h.logged()
				if h == plain || tt.log == "" {
					if log != "" {
						t.Errorf("wrapper %v: logged %q", h == with, log)
					}
					continue
				}
				if !strings.Contains(log, tt.log) {
					t.Errorf("logged %q, want %q", log, tt.log)
				}
				for _, private := range []string{strings.Fields(k.key)[1], "comment", "echo", "192.0.2.1", "unclosed"} {
					if strings.Contains(log, private) {
						t.Errorf("the log quotes %q: %s", private, log)
					}
				}
			}
		})
	}

	// Other requests on a limited key: the key's command runs and sees what
	// the client asked for.
	t.Run("requests", func(t *testing.T) {
		const show = `command="echo KEY \"${SSH_ORIGINAL_COMMAND-unset}\" ${SECRET-none}" `
		for _, tt := range []struct {
			name string
			args []string
			want string
		}{
			{"command", []string{"guest", "a  b"}, "KEY a  b none\n"},
			{"shell", []string{"guest"}, "KEY unset none\n"},
			{"shell on a terminal", []string{"-tt", "guest"}, "KEY unset none\r\n"},
			{"scp", []string{"guest", "scp -t file"}, "KEY scp -t file none\n"},
			{"sftp", []string{"-s", "guest", "sftp"}, "KEY " + with.sftp},
		} {
			var got [2]string
			for i, h := range []*sessionHost{with, plain} {
				h.authorize(show + key)
				got[i], _ = login(h, "", tt.args...)
			}
			if got[0] != got[1] || !strings.Contains(got[0], tt.want) {
				t.Errorf("%s: %q, plain sshd %q, want %q", tt.name, got[0], got[1], tt.want)
			}
		}
	})

	// A file that sshd would refuse, and links that it follows.
	// The wrapper follows the sshd of the image, where a group of the user's own
	// may write (user-group-modes.patch of Debian and Ubuntu). The sshd of this
	// machine may lack that patch, and then refuses those cases.
	t.Run("file", func(t *testing.T) {
		plain.authorize(key)
		if err := os.Chmod(plain.home+"/.ssh/authorized_keys", 0o620); err != nil {
			t.Fatal(err)
		}
		got, _ := login(plain, "", "guest", "echo patched")
		patched := got == "patched\n"
		t.Logf("the sshd here accepts a file that the user's own group can write: %v", patched)
		groups, err := os.ReadFile(with.base + "/group")
		if err != nil {
			t.Fatal(err)
		}
		const own = "\x00" // in log: open only with the rule of the image
		for _, tt := range []struct{ name, setup, want, log string }{
			{"own group can write", "chmod 620 .ssh/authorized_keys", open, own},
			{"own group everywhere", "chmod 664 .ssh/authorized_keys; chmod 775 .ssh .", open, own},
			{"own group, user named in it", "chmod 664 .ssh/authorized_keys; sed -i 's/^user:.*/&user/' ../group.new", open, own},
			{"second member, file", "chmod 620 .ssh/authorized_keys; sed -i 's/^user:.*/&user,sshd/' ../group.new", refused, "authorized_keys"},
			{"second member, directory", "chmod 770 .ssh; sed -i 's/^user:.*/&sshd/' ../group.new", refused, "bad ownership or modes"},
			{"second member, only the owner writes", "sed -i 's/^user:.*/&sshd/' ../group.new", open, ""},
			{"unknown group", "chmod 620 .ssh/authorized_keys; sed -i '/^user:/d' ../group.new", refused, "authorized_keys"},
			{"others can write", "chmod 602 .ssh/authorized_keys", refused, "authorized_keys"},
			{"others can read", "chmod 644 .ssh/authorized_keys", open, ""},
			{"the user can't read", "chmod 0 .ssh/authorized_keys", refused, "permission denied"},
			{"home open to others", "chmod 757 .", refused, "bad ownership or modes"},
			{"link", "mv .ssh/authorized_keys real; ln -s ../real .ssh/authorized_keys", open, ""},
			{"link into an open directory", "mkdir loose; chmod 777 loose; mv .ssh/authorized_keys loose/k; ln -s ../loose/k .ssh/authorized_keys", refused, "loose"},
			{"linked directory", "mv .ssh dot; ln -s dot .ssh", open, ""},
			{"FIFO", "rm .ssh/authorized_keys; mkfifo -m 600 .ssh/authorized_keys", refused, "not a regular file"},
			{"directory", "rm .ssh/authorized_keys; mkdir .ssh/authorized_keys", refused, "not a regular file"},
			{"device", "rm .ssh/authorized_keys; ln -s /dev/zero .ssh/authorized_keys", refused, "not a regular file"},
			{"missing", "rm .ssh/authorized_keys", refused, ""},
			{"no directory", "rm -r .ssh", refused, ""},
		} {
			ownGroup := tt.log == own
			if ownGroup {
				tt.log = ""
			}
			for _, h := range []*sessionHost{with, plain} {
				if err := os.Chmod(h.home, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := errors.Join(os.RemoveAll(h.home+"/.ssh"), os.RemoveAll(h.home+"/real"), os.RemoveAll(h.home+"/loose"), os.RemoveAll(h.home+"/dot"), os.Mkdir(h.home+"/.ssh", 0o700)); err != nil {
					t.Fatal(err)
				}
				h.authorize(key)
				if err := os.WriteFile(h.base+"/group.new", groups, 0o600); err != nil {
					t.Fatal(err)
				}
				cmd := exec.Command("sh", "-c", tt.setup)
				cmd.Dir = h.home
				if out, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("%s: %v\n%s", tt.setup, err, out)
				}
				// In place: the file is mounted over /etc/group.
				changed, err := os.ReadFile(h.base + "/group.new")
				if err := errors.Join(err, os.WriteFile(h.base+"/group", changed, 0o644)); err != nil {
					t.Fatal(err)
				}
				h.logged()
				want := strings.ReplaceAll(tt.want, "<secret>", "none")
				if h == with {
					want = strings.ReplaceAll(tt.want, "<secret>", sessionSecret)
				} else if ownGroup && !patched {
					want = refused
				}
				start := time.Now()
				if got, code := login(h, "", "guest", "echo client ${SECRET-none}"); got != want {
					t.Errorf("%s, wrapper %v: %q, exit %d; want %q", tt.name, h == with, got, code, want)
				}
				if took := time.Since(start); took > 10*time.Second {
					t.Errorf("%s, wrapper %v: took %v", tt.name, h == with, took)
				}
				if log := h.logged(); h == with && (tt.log == "" && log != "" || !strings.Contains(log, tt.log)) {
					t.Errorf("%s: logged %q, want %q", tt.name, log, tt.log)
				}
			}
		}
		for _, h := range []*sessionHost{with, plain} {
			if err := errors.Join(os.Chmod(h.home, 0o755), os.RemoveAll(h.home+"/.ssh"), os.Mkdir(h.home+"/.ssh", 0o700), os.WriteFile(h.base+"/group", groups, 0o644)); err != nil {
				t.Fatal(err)
			}
		}
	})

	// sshd reads to the end also when the first line matches.
	t.Run("long file", func(t *testing.T) {
		filler := strings.Repeat("# "+strings.Repeat("x", 97)+"\n", 50_000) // 5 MB
		for name, lines := range map[string]string{"key first": key + filler, "key last": filler + key} {
			with.authorize(lines)
			if got, code := login(with, "", "guest", "echo client ${SECRET-none}"); got != "client "+sessionSecret+"\n" {
				t.Errorf("%s: %q, exit %d", name, got, code)
			}
		}
	})
	t.Run("too large", func(t *testing.T) {
		filler := strings.Repeat("# "+strings.Repeat("x", 97)+"\n", 170_000) // 17 MB
		for lines, want := range map[string]string{key + filler: "client " + sessionSecret + "\n", filler + key: refused} {
			with.authorize(lines)
			with.logged()
			if got, code := login(with, "", "guest", "echo client ${SECRET-none}"); got != want {
				t.Errorf("%q, exit %d; want %q", got, code, want)
			}
			if log := with.logged(); !strings.Contains(log, "larger than") {
				t.Errorf("logged %q", log)
			}
		}
	})

	// A real transfer over a key that allows nothing else.
	t.Run("sftp only", func(t *testing.T) {
		with.authorize(`restrict,command="` + with.sftp + `" ` + key)
		local := t.TempDir() + "/up"
		if err := os.WriteFile(local, []byte("data"), 0o600); err != nil {
			t.Fatal(err)
		}
		_, stderr, code := with.run([]byte("put "+local+" there\n"), "sftp", "-i", k.dir+"/key", "guest")
		if got, err := os.ReadFile(with.home + "/there"); code != 0 || string(got) != "data" {
			t.Errorf("exit %d, %q, %v: %s", code, got, err, stderr)
		}
	})
}

// TestSessionUserEnvironment: PermitUserEnvironment lets in SHLVL and no other
// name, neither from a key's options nor from ~/.ssh/environment.
func TestSessionUserEnvironment(t *testing.T) {
	h := newSessionHost(t, sessionBuild(t), "bash", true)
	file := h.home + "/.ssh/authorized_keys"
	key, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"FOO", "PATH", "BASH_ENV", "LD_PRELOAD", "SHLVL2", "XSHLVL", "shlvl"}
	var options, lines strings.Builder
	for _, name := range names {
		fmt.Fprintf(&options, `environment="%s=/planted",`, name)
		fmt.Fprintf(&lines, "%s=/planted\n", name)
	}
	if err := os.WriteFile(h.home+"/.ssh/environment", []byte(lines.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	// bash counts SHLVL up by one. With the user's own number in front of a
	// command of their own it is theirs; plain sshd would not let it in.
	const show = `tr '\0' '\n' </proc/self/environ | grep -c '=/planted$'; echo "level $SHLVL"`
	for _, tt := range []struct{ name, options, want string }{
		{"through the wrapper", "", "0\nlevel 1\n"},
		{"SHLVL of the user's own", `environment="SHLVL=7",`, "0\nlevel 1\n"},
		{"own command", `command="` + strings.ReplaceAll(show, `"`, `\"`) + `",`, "0\nlevel 1\n"},
		{"own command and SHLVL", `environment="SHLVL=7",command="` + strings.ReplaceAll(show, `"`, `\"`) + `",`, "0\nlevel 8\n"},
	} {
		h.authorize(tt.options + options.String() + "no-pty " + string(key))
		if out, stderr, code := h.run(nil, "ssh", "guest", show); out != tt.want {
			t.Errorf("%s: %q, want %q (exit %d, %q)", tt.name, out, tt.want, code, stderr)
		}
	}
}

// TestAuthorizedKeysClosedPipe: sshd ignores all keys of a command that fails,
// so it is no failure when the reader goes away after the first line, or before.
func TestAuthorizedKeysClosedPipe(t *testing.T) {
	bin, home := sessionBuild(t), t.TempDir()
	if err := errors.Join(os.Chmod(home, 0o755), os.Mkdir(home+"/.ssh", 0o700),
		os.WriteFile(home+"/.ssh/authorized_keys", []byte("# first\n"+strings.Repeat("# filler\n", 600_000)), 0o600)); err != nil {
		t.Fatal(err)
	}
	for _, n := range []int{0, 8} {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(ctx, bin, "authorized-keys", "-home", home, "-log", home+"/none", "wrapper")
		cmd.Stdout = w
		if n == 0 {
			r.Close()
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		w.Close()
		if n > 0 {
			got := make([]byte, n)
			if _, err := io.ReadFull(r, got); err != nil || string(got) != "# first\n" {
				t.Errorf("read %q, %v", got, err)
			}
			r.Close()
		}
		if err := cmd.Wait(); err != nil {
			t.Errorf("after %d bytes: %v", n, err)
		}
	}
}

// TestAuthorizedKeysStuckLog: a system log that nobody reads costs a login a
// moment and nothing else.
func TestAuthorizedKeysStuckLog(t *testing.T) {
	bin, home := sessionBuild(t), t.TempDir()
	k := newSessionKeys(t)
	lines := strings.Repeat(`command="x" `+k.key+"\n", 20)
	if err := errors.Join(os.Chmod(home, 0o755), os.Mkdir(home+"/.ssh", 0o700), os.WriteFile(home+"/.ssh/authorized_keys", []byte(lines), 0o600)); err != nil {
		t.Fatal(err)
	}
	stuck, err := net.ListenPacket("unixgram", home+"/log")
	if err != nil {
		t.Fatal(err)
	}
	defer stuck.Close()
	// One sender reaches its own limit before that of the socket, so go on
	// until a new one can't send at all.
	for sent := 1; sent > 0; {
		fill, err := net.Dial("unixgram", home+"/log")
		if err != nil {
			t.Fatal(err)
		}
		defer fill.Close()
		fill.SetWriteDeadline(time.Now().Add(50 * time.Millisecond))
		for sent = 0; ; sent++ {
			if _, err := fill.Write([]byte("full")); err != nil {
				break
			}
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	start := time.Now()
	out, err := exec.CommandContext(ctx, bin, "authorized-keys", "-home", home, "-type", "ssh-ed25519", "-key", strings.Fields(k.key)[1], "-log", home+"/log", "wrapper").Output()
	if took := time.Since(start); err != nil || string(out) != lines || took > 10*time.Second {
		t.Errorf("%v after %v, output unchanged: %v", err, took, string(out) == lines)
	}
}
