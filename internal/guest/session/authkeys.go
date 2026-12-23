package session

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"golang.org/x/crypto/ssh"
	"golang.org/x/sys/unix"
)

const (
	// maxKeysFile bounds what is read of the keys file. sshd itself has no
	// limit; the agent's AddSSHKey stops at 4 MiB.
	maxKeysFile = 16 << 20
	// maxAccountFile bounds /etc/passwd and /etc/group.
	maxAccountFile = 1 << 20
	// keysReadTimeout bounds reading it, far below sshd's LoginGraceTime. Only
	// a file system that hangs needs it.
	keysReadTimeout = 10 * time.Second
	// keysLogTimeout bounds one message to the system log.
	keysLogTimeout = 200 * time.Millisecond
	// maxKeysLogged bounds the lines reported per run.
	maxKeysLogged = 8
	// maxKeyEnvironment is how many environment= options a line may have:
	// sshd refuses more than 1025, and the prefix adds one.
	maxKeyEnvironment = 1024
)

// Why the sessions of a key start without the sandbox variables.
const (
	reasonOwnCommand  = "the key has a command of its own"
	reasonUnreadable  = "the line can't be read with certainty"
	reasonCertCommand = "the certificate has a command of its own"
	reasonBadCert     = "the certificate can't be read"
)

// AuthorizedKeysMain is `bbraft-guest authorized-keys`, sshd's
// AuthorizedKeysCommand. It prints the user's ~/.ssh/authorized_keys and only
// ever adds to it: in front of the options of a line without a command= it
// puts one that runs COMMAND, the session wrapper. So sshd enforces all that
// the lines say, as if it had read the file itself.
//
//	-home DIR    the user's home directory (%h)
//	-type NAME   the type of the key the client offers (%t)
//	-key BASE64  that key (%k)
//	-log SOCKET  the system log
//	COMMAND...   the session wrapper
//
// sshd refuses a line with two command= and then goes on to the next, perhaps
// looser one. So a line that has one, or may have one, stays as it is, and so
// does the whole file for a certificate that forces a command: such a session
// starts as sshd alone would start it, without the sandbox variables. That is
// logged, by line number.
//
// A file that sshd would refuse (StrictModes) gives nothing. The exit code is 0
// but for wrong arguments, because sshd ignores all keys of a command that
// fails.
func AuthorizedKeysMain(args []string, stdout, stderr io.Writer) int {
	fset := flag.NewFlagSet("bbraft-guest authorized-keys", flag.ContinueOnError)
	fset.SetOutput(io.Discard)
	home := fset.String("home", "", "home directory of the user")
	keyType := fset.String("type", "", "type of the offered key")
	key := fset.String("key", "", "the offered key, base64")
	logSocket := fset.String("log", "/dev/log", "socket of the system log")
	err := fset.Parse(args)
	command := strings.Join(fset.Args(), " ")
	if err != nil || !filepath.IsAbs(*home) || command == "" || strings.ContainsAny(command, "\"\\\n\x00") {
		fmt.Fprintln(stderr, "bbraft: usage: bbraft-guest authorized-keys -home DIR [-type NAME] [-key BASE64] [-log SOCKET] COMMAND...")
		return 1
	}
	logf := func(format string, a ...any) { logAuth(*logSocket, fmt.Sprintf(format, a...)) }

	data, err := readKeysFile(*home, os.Getuid())
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return 0
	case errors.Is(err, errKeysTooLarge):
		logf("authorized_keys is larger than %d bytes: the keys after that are ignored", maxKeysFile)
	case err != nil:
		logf("authorized_keys is not used: %v", err)
		return 0
	}

	// sshd may close the pipe at any time. That is no failure.
	signal.Ignore(syscall.SIGPIPE)
	out := bufio.NewWriter(stdout)
	offered := parseOffered(*keyType, *key)
	prefix := `command="` + command + `",environment="SHLVL=1"`
	logged := 0
	number := 0
	for line := range bytes.Lines(data) {
		number++
		changed, reason := wrapKeyLine(line, prefix)
		if offered.forced != "" {
			changed, reason = line, offered.forced
		}
		if reason != "" && logged < maxKeysLogged && offered.in(line) {
			logged++
			logf("authorized_keys line %d: sessions of this key start without the sandbox variables: %s", number, reason)
		}
		if _, err := out.Write(changed); err != nil {
			return 0
		}
	}
	out.Flush()
	return 0
}

// wrapKeyLine puts the option list prefix in front of the options of one line
// of an authorized_keys file. A line that stays as it is although it may hold
// a key comes with the reason.
func wrapKeyLine(line []byte, prefix string) (changed []byte, reason string) {
	rest := bytes.TrimLeft(line, " \t")
	if len(rest) == 0 || rest[0] == '#' || rest[0] == '\n' {
		return line, ""
	}
	if bytes.IndexByte(rest, 0) >= 0 {
		return line, reasonUnreadable // the line ends there for sshd
	}
	separator := " "
	if !startsWithKey(rest) {
		n, hasCommand, ok := keyOptions(rest)
		if hasCommand {
			return line, reasonOwnCommand
		}
		if !ok || !startsWithKey(bytes.TrimLeft(rest[n:], " \t")) {
			return line, reasonUnreadable
		}
		separator = ","
	}
	indent := line[:len(line)-len(rest)]
	return fmt.Appendf(nil, "%s%s%s%s", indent, prefix, separator, rest), ""
}

// keyOptions reads the option list that s starts with, up to the first blank
// outside quotes. It knows the form of options and not their names, and is as
// strict as it can be: ok is false for all that is not name or name="value",
// separated by single commas. hasCommand is true if one of them is command,
// in any case of letters, also if what follows it is not ok.
func keyOptions(s []byte) (n int, hasCommand, ok bool) {
	environment := 0
	for {
		start := n
		for n < len(s) && (s[n] == '-' || '0' <= s[n] && s[n] <= '9' || 'a' <= s[n]|0x20 && s[n]|0x20 <= 'z') {
			n++
		}
		name := string(s[start:n])
		hasCommand = hasCommand || strings.EqualFold(name, "command")
		if name == "" {
			return n, hasCommand, false
		}
		if strings.EqualFold(name, "environment") {
			environment++
		}
		if bytes.HasPrefix(s[n:], []byte(`="`)) {
			n += 2
			for n < len(s) && s[n] != '"' {
				if s[n] == '\\' && n+1 < len(s) && s[n+1] == '"' {
					n++
				}
				n++
			}
			if n >= len(s) {
				return n, hasCommand, false // no closing quote
			}
			n++
		}
		switch {
		case n < len(s) && s[n] == ',':
			n++
		case n < len(s) && (s[n] == ' ' || s[n] == '\t'):
			return n, hasCommand, environment <= maxKeyEnvironment
		default:
			return n, hasCommand, false
		}
	}
}

// startsWithKey reports whether s starts with a public key: its type, blanks
// and its base64 form.
func startsWithKey(s []byte) bool {
	end := bytes.IndexAny(s, " \t")
	if end < 0 {
		return false
	}
	blob := bytes.TrimLeft(s[end:], " \t")
	if i := bytes.IndexAny(blob, " \t"); i >= 0 {
		blob = blob[:i]
	}
	key, err := parseKey(string(blob))
	return err == nil && key.Type() == string(s[:end])
}

func parseKey(blob string) (ssh.PublicKey, error) {
	raw, err := base64.StdEncoding.DecodeString(blob)
	if err != nil {
		return nil, err
	}
	return ssh.ParsePublicKey(raw)
}

// offeredKey is what the client wants to log in with.
type offeredKey struct {
	// listed is the base64 form that its line in the file has: of the key, or
	// of the authority that signed the certificate.
	listed string
	// forced is why no line may get a command: the certificate brings its own,
	// and sshd refuses two that differ.
	forced string
}

func parseOffered(keyType, blob string) offeredKey {
	key, err := parseKey(blob)
	if err != nil {
		if strings.Contains(keyType, "-cert-") {
			return offeredKey{forced: reasonBadCert}
		}
		return offeredKey{listed: blob}
	}
	cert, isCert := key.(*ssh.Certificate)
	if !isCert {
		return offeredKey{listed: blob}
	}
	o := offeredKey{listed: base64.StdEncoding.EncodeToString(cert.SignatureKey.Marshal())}
	if _, forced := cert.CriticalOptions["force-command"]; forced {
		o.forced = reasonCertCommand
	}
	return o
}

// in reports whether line is about the offered key.
func (o offeredKey) in(line []byte) bool {
	return o.listed != "" && bytes.Contains(line, []byte(o.listed))
}

// errKeysTooLarge comes with the lines that fit.
var errKeysTooLarge = errors.New("file too large")

// readKeysFile reads the keys file of the user uid, if sshd would.
func readKeysFile(home string, uid int) ([]byte, error) {
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	// If it hangs the process ends without it.
	go func() {
		data, err := readStrict(home, uid, accountFiles{"/etc/passwd", "/etc/group"})
		done <- result{data, err}
	}()
	select {
	case r := <-done:
		return r.data, r.err
	case <-time.After(keysReadTimeout):
		return nil, errors.New("reading it takes too long")
	}
}

func readStrict(home string, uid int, files accountFiles) ([]byte, error) {
	name := filepath.Join(home, ".ssh/authorized_keys")
	// Without O_NONBLOCK, opening a FIFO waits for a writer.
	f, err := os.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, errors.New("not a regular file")
	}
	if err := strictModes(name, home, fi, uid, files); err != nil {
		return nil, err
	}
	data, err := io.ReadAll(io.LimitReader(f, maxKeysFile+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxKeysFile {
		return data[:bytes.LastIndexByte(data[:maxKeysFile], '\n')+1], errKeysTooLarge
	}
	return data, nil
}

// accountFiles are the user and the group database.
type accountFiles struct{ passwd, group string }

// strictModes is the check that sshd does under that name (safe_path in
// misc.c): the file and every directory above it, up to the home directory or
// else the root, pass securePermissions. Symlinks are resolved first.
func strictModes(name, home string, file fs.FileInfo, uid int, files accountFiles) error {
	check := func(path string, fi fs.FileInfo) error {
		st, ok := fi.Sys().(*syscall.Stat_t)
		if !ok {
			return fmt.Errorf("no owner known for %q", path)
		}
		if err := securePermissions(st, uint32(uid), files); err != nil {
			return fmt.Errorf("bad ownership or modes for %q: %w", path, err)
		}
		return nil
	}
	path, err := filepath.EvalSymlinks(name)
	if err != nil {
		return err
	}
	if err := check(path, file); err != nil {
		return err
	}
	realHome, err := filepath.EvalSymlinks(home)
	if err != nil {
		realHome = "/"
	}
	for path != realHome && path != "/" {
		path = filepath.Dir(path)
		fi, err := os.Stat(path)
		if err != nil {
			return err
		}
		if err := check(path, fi); err != nil {
			return err
		}
	}
	return nil
}

// securePermissions is the rule of the image's sshd for one file or directory.
// It is secure_permissions of user-group-modes.patch, which Debian and Ubuntu
// add to OpenSSH (read in Ubuntu's 1:9.6p1-3ubuntu13.20): the owner is root or
// the user, others can't write, and the group can only if nobody but the user
// is in it. OpenSSH itself never lets a group write. The image needs the
// patch's rule: there a user has a group of their own and the umask 002, so
// files made by hand can be written by that group.
func securePermissions(st *syscall.Stat_t, uid uint32, files accountFiles) error {
	switch {
	case st.Uid != 0 && st.Uid != uid:
		return errors.New("it belongs to another user")
	case st.Mode&0o002 != 0:
		return errors.New("others can write")
	case st.Mode&0o020 == 0:
		return nil
	}
	// Without both files nobody knows who is in the group.
	passwd, err := readAccountFile(files.passwd)
	if err != nil {
		return err
	}
	group, err := readAccountFile(files.group)
	if err != nil {
		return err
	}
	return privateGroup(passwd, group, st.Gid, st.Uid, uid)
}

// privateGroup returns nil if the group gid has the user uid as its only
// member. As in the patch, everybody whose primary group it is has to have the
// uid of the user, while the one member that the group may list is compared by
// name, with that of the owner of the file, which can be root. A group without
// any member is not private. Unlike there, a line that can't be parsed makes
// the answer no.
func privateGroup(passwd, group []byte, gid, owner, uid uint32) error {
	users, err := parseAccounts(passwd, 7)
	if err != nil {
		return err
	}
	groups, err := parseAccounts(group, 4)
	if err != nil {
		return err
	}
	i := slices.IndexFunc(groups, func(g accountLine) bool { return g.id == gid })
	if i < 0 {
		return errors.New("the group can write and is unknown")
	}
	members, ownerName := 0, ""
	for _, u := range users {
		if u.id == owner && ownerName == "" {
			ownerName = u.fields[0]
		}
		primary, err := strconv.ParseUint(u.fields[3], 10, 32)
		if err != nil {
			return errAccounts
		}
		if uint32(primary) == gid {
			members++
			if u.id != uid {
				return errors.New("the group can write and is another user's too")
			}
		}
	}
	listed := slices.DeleteFunc(strings.Split(groups[i].fields[3], ","), func(name string) bool { return name == "" })
	switch {
	case ownerName == "":
		return errors.New("the group can write, and the owner is unknown")
	case len(listed) > 1 || len(listed) == 1 && listed[0] != ownerName:
		return errors.New("the group can write and has other members")
	case members+len(listed) == 0:
		return errors.New("the group can write and has no members")
	}
	return nil
}

// errAccounts quotes nothing of the files.
var errAccounts = errors.New("the group can write, and the users or groups can't be read")

// accountLine is a line of the user or the group database. Both have the
// number in the third field.
type accountLine struct {
	id     uint32
	fields []string
}

func parseAccounts(data []byte, fields int) ([]accountLine, error) {
	var lines []accountLine
	for line := range strings.Lines(string(data)) {
		line = strings.TrimSpace(line)
		if line == "" || line[0] == '#' {
			continue
		}
		f := strings.Split(line, ":")
		if len(f) != fields {
			return nil, errAccounts
		}
		id, err := strconv.ParseUint(f[2], 10, 32)
		if err != nil {
			return nil, errAccounts
		}
		lines = append(lines, accountLine{uint32(id), f})
	}
	return lines, nil
}

// readAccountFile reads a user or group database of a sane size.
func readAccountFile(name string) ([]byte, error) {
	f, err := os.OpenFile(name, os.O_RDONLY|unix.O_NONBLOCK, 0)
	if err != nil {
		return nil, errAccounts
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil || !fi.Mode().IsRegular() {
		return nil, errAccounts
	}
	data, err := io.ReadAll(io.LimitReader(f, maxAccountFile+1))
	if err != nil || len(data) > maxAccountFile {
		return nil, errAccounts
	}
	return data, nil
}

// logAuth sends a message to the system log (authpriv.info). sshd throws away
// what its commands write to stderr. A log that is missing, full or stuck
// costs the message and at most a moment.
func logAuth(socket, message string) {
	conn, err := net.DialTimeout("unixgram", socket, keysLogTimeout)
	if err != nil {
		return
	}
	defer conn.Close()
	conn.SetWriteDeadline(time.Now().Add(keysLogTimeout))
	fmt.Fprintf(conn, "<86>bbraft-guest[%d]: %s", os.Getpid(), message)
}
