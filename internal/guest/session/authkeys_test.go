package session

import (
	"bytes"
	"encoding/base64"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/crypto/ssh"
)

const (
	authKey    = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAINejGpMoTjn0MaUXYyDWT1MHPasinqWNTCjYl9kvsEWK"
	authPrefix = `command="wrap -x",environment="SHLVL=1"`
)

// TestWrapKeyLine: the prefix is added where a line has no command=, and
// nothing else ever changes.
func TestWrapKeyLine(t *testing.T) {
	for _, tt := range []struct{ line, want, reason string }{
		{line: "\n", want: "\n"},
		{line: " \t\n", want: " \t\n"},
		{line: "  # " + authKey + "\n", want: "  # " + authKey + "\n"},
		{line: authKey, want: authPrefix + " " + authKey},
		{line: "\t" + authKey + " a comment\r\n", want: "\t" + authPrefix + " " + authKey + " a comment\r\n"},
		{line: "restrict " + authKey, want: authPrefix + ",restrict " + authKey},
		{line: `from="a b,\"c\"",no-pty  ` + authKey, want: authPrefix + `,from="a b,\"c\"",no-pty  ` + authKey},
		{line: `environment="A=command=\"x\"" ` + authKey, want: authPrefix + `,environment="A=command=\"x\"" ` + authKey},
		{line: `command="x" ` + authKey, reason: reasonOwnCommand},
		{line: `no-pty,CoMMand="x" ` + authKey, reason: reasonOwnCommand},
		{line: `command=x ` + authKey, reason: reasonOwnCommand},
		{line: `command="x ` + authKey, reason: reasonOwnCommand},
		{line: `from="a\\",command="x" ` + authKey, reason: reasonUnreadable}, // only \" is an escape: the quote goes on
		{line: `from="a" command="x" ` + authKey, reason: reasonUnreadable},
		{line: `from="a"command="x" ` + authKey, reason: reasonUnreadable},
		{line: `from="a ` + authKey, reason: reasonUnreadable},
		{line: `from=a ` + authKey, reason: reasonUnreadable},
		{line: `no-pty, ` + authKey, reason: reasonUnreadable},
		{line: `,no-pty ` + authKey, reason: reasonUnreadable},
		{line: "no-pty " + strings.Replace(authKey, "ssh-ed25519", "ssh-rsa", 1), reason: reasonUnreadable},
		{line: "no-pty", reason: reasonUnreadable},
		{line: authKey + " \x00", reason: reasonUnreadable},
		{line: strings.Repeat(`environment="A=b",`, maxKeyEnvironment-1) + `environment="A=b" ` + authKey,
			want: authPrefix + "," + strings.Repeat(`environment="A=b",`, maxKeyEnvironment-1) + `environment="A=b" ` + authKey},
		{line: strings.Repeat(`environment="A=b",`, maxKeyEnvironment) + `environment="A=b" ` + authKey, reason: reasonUnreadable},
	} {
		if tt.want == "" {
			tt.want = tt.line
		}
		got, reason := wrapKeyLine([]byte(tt.line), authPrefix)
		if string(got) != tt.want || reason != tt.reason {
			t.Errorf("%.200q: %.300q, %q; want %.300q, %q", tt.line, got, reason, tt.want, tt.reason)
		}
	}
}

// FuzzAuthorizedKeys: the output is the input, with nothing but the prefix
// added to some lines, and never to one in which sshd finds a command=.
func FuzzAuthorizedKeys(f *testing.F) {
	for _, s := range []string{
		authKey + "\n", "\n\n#\n" + authKey, `command="x" ` + authKey + "\n" + authKey, `from="a\",command=\"b",no-pty ` + authKey,
		`from="a\\",command="b" ` + authKey, "no-pty,,x " + authKey + "\r\n", "\x00" + authKey, `a=",command="b" ` + authKey,
		`command ` + authKey, `x="` + "\t" + `" ` + authKey + "\n" + `x="\" ` + authKey,
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var rest []byte
		for line := range bytes.Lines(data) {
			got, reason := wrapKeyLine(line, authPrefix)
			i := bytes.Index(got, []byte(authPrefix))
			if bytes.Equal(got, line) {
				rest = append(rest, got...)
				continue
			}
			if reason != "" || i < 0 || len(bytes.Trim(got[:i], " \t")) > 0 {
				t.Fatalf("%q became %q (%s)", line, got, reason)
			}
			after := got[i+len(authPrefix):]
			if after[0] != ' ' && after[0] != ',' {
				t.Fatalf("%q became %q", line, got)
			}
			rest = append(append(rest, got[:i]...), after[1:]...)
			if after[0] == ',' && fuzzHasCommand(after[1:]) {
				t.Fatalf("%q has a command and got another: %q", line, got)
			}
		}
		if !bytes.Equal(rest, data) {
			t.Fatalf("%q became %q without the prefix", data, rest)
		}
	})
}

// fuzzHasCommand looks for a command option the way sshd walks a list: up to
// the first blank outside quotes, where only \" is an escape.
func fuzzHasCommand(s []byte) bool {
	quoted, start := false, true
	for i := 0; i < len(s); i++ {
		if start && len(s)-i >= 8 && strings.EqualFold(string(s[i:i+8]), "command=") {
			return true
		}
		start = false
		switch {
		case s[i] == '\\' && i+1 < len(s) && s[i+1] == '"':
			i++
		case s[i] == '"':
			quoted = !quoted
		case !quoted && (s[i] == ' ' || s[i] == '\t'):
			return false
		case !quoted && s[i] == ',':
			start = true
		}
	}
	return false
}

// TestParseOffered: only a certificate with a command, or one that can't be
// read, keeps the whole file as it is.
func TestParseOffered(t *testing.T) {
	blob := strings.Fields(authKey)[1]
	key, err := parseKey(blob)
	if err != nil {
		t.Fatal(err)
	}
	cert := func(options map[string]string) string {
		c := &ssh.Certificate{Key: key, SignatureKey: key, CertType: ssh.UserCert, Permissions: ssh.Permissions{CriticalOptions: options},
			Signature: &ssh.Signature{Format: "ssh-ed25519", Blob: make([]byte, 64)}}
		return base64.StdEncoding.EncodeToString(c.Marshal())
	}
	const certType = "ssh-ed25519-cert-v01@openssh.com"
	for _, tt := range []struct{ name, keyType, key, listed, forced string }{
		{"key", "ssh-ed25519", blob, blob, ""},
		{"unknown key", "ssh-new", "AAAA", "AAAA", ""},
		{"no tokens", "", "", "", ""},
		{"certificate", certType, cert(nil), blob, ""},
		{"other option", certType, cert(map[string]string{"source-address": "192.0.2.1"}), blob, ""},
		{"command", certType, cert(map[string]string{"force-command": "x"}), blob, reasonCertCommand},
		{"broken certificate", certType, "AAAA", "", reasonBadCert},
	} {
		if got := parseOffered(tt.keyType, tt.key); got != (offeredKey{tt.listed, tt.forced}) {
			t.Errorf("%s: %+v", tt.name, got)
		}
	}
}

// TestReadStrictTooLarge: what fits is used, up to the last whole line.
func TestReadStrictTooLarge(t *testing.T) {
	home := t.TempDir()
	name := filepath.Join(home, ".ssh/authorized_keys")
	if err := errors.Join(os.Mkdir(filepath.Dir(name), 0o700), os.Chmod(home, 0o700)); err != nil {
		t.Fatal(err)
	}
	for size, want := range map[int]error{maxKeysFile: nil, maxKeysFile + 1: errKeysTooLarge} {
		data := bytes.Repeat([]byte("#23456789\n"), size/10+1)[:size]
		if err := os.WriteFile(name, data, 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := readStrict(home, os.Getuid(), accountFiles{})
		if !errors.Is(err, want) {
			t.Errorf("%d bytes: %v, want %v", size, err, want)
		}
		if want == nil && len(got) != size || want != nil && (len(got) != maxKeysFile/10*10 || got[len(got)-1] != '\n') {
			t.Errorf("%d bytes: got %d", size, len(got))
		}
	}
}

// TestAuthorizedKeysUsage: arguments that can't make a command= are refused
// before anything is printed.
func TestAuthorizedKeysUsage(t *testing.T) {
	home := t.TempDir()
	for _, args := range [][]string{nil, {"-home", home}, {"-home", "rel", "x"}, {"-home", home, `a"b`}, {"-home", home, `a\`}, {"-home", home, "a\nb"}, {"-nope"}} {
		var out, stderr bytes.Buffer
		if code := AuthorizedKeysMain(args, &out, &stderr); code != 1 || out.Len() > 0 || !strings.Contains(stderr.String(), "usage") {
			t.Errorf("%q: exit %d, %q, %q", args, code, out.String(), stderr.String())
		}
	}
}

// TestSecurePermissions goes through the branches of secure_permissions in
// Debian's and Ubuntu's user-group-modes.patch.
func TestSecurePermissions(t *testing.T) {
	const (
		user, other = 1000, 1001
		ownGroup    = 1000
		users       = "root:x:0:0:root:/root:/bin/bash\n# comment\n\nuser:x:1000:1000::/home/user:/bin/bash\n"
		second      = "other:x:1001:1001::/home/other:/bin/sh\n"
		groups      = "root:x:0:\nsudo:x:27:user\nuser:x:1000:\n"
	)
	group := func(line string) string { return "root:x:0:\n" + line + "\n" }
	for _, tt := range []struct {
		name          string
		owner, gid    uint32
		mode          uint32
		passwd, group string
		want          string // part of the error, "" for secure
	}{
		{"only the owner writes", user, ownGroup, 0o755, "", "", ""},
		{"root, only the owner writes", 0, 0, 0o755, "", "", ""},
		{"another owner", other, ownGroup, 0o600, users + second, groups, "another user"},
		{"others can write", user, ownGroup, 0o602, users, groups, "others can write"},
		{"others and the group", user, ownGroup, 0o777, users, groups, "others can write"},
		{"only primary member", user, ownGroup, 0o664, users, groups, ""},
		{"directory", user, ownGroup, 0o775, users, groups, ""},
		{"setgid directory", user, ownGroup, 0o2775, users, groups, ""},
		{"primary and listed", user, ownGroup, 0o664, users, group("user:x:1000:user"), ""},
		{"only listed", user, 27, 0o664, users, groups, ""},
		{"another primary member", user, ownGroup, 0o664, users + strings.Replace(second, "1001:1001", "1001:1000", 1), groups, "another user's"},
		{"second name of the user", user, ownGroup, 0o664, users + "alias:x:1000:1000::/home/user:/bin/sh\n", groups, ""},
		{"another listed", user, ownGroup, 0o664, users + second, group("user:x:1000:other"), "other members"},
		{"user and another listed", user, ownGroup, 0o664, users + second, group("user:x:1000:user,other"), "other members"},
		{"another and user listed", user, 27, 0o664, users + second, group("sudo:x:27:other,user"), "other members"},
		{"unknown name listed", user, ownGroup, 0o664, users, group("user:x:1000:gone"), "other members"},
		{"the first group with the number counts", user, ownGroup, 0o664, users, group("a:x:1000:gone") + "user:x:1000:\n", "other members"},
		{"unknown group", user, 4242, 0o664, users, groups, "unknown"},
		{"group without members", user, 50, 0o664, users, group("staff:x:50:"), "no members"},
		{"root's file, the user's group", 0, ownGroup, 0o664, users, groups, ""},
		{"root's file, the user's group that lists the user", 0, ownGroup, 0o664, users, group("user:x:1000:user"), "other members"},
		{"root's file, root's group", 0, 0, 0o775, users, groups, "another user's"},
		{"root's file, group that lists root", 0, 27, 0o664, users, group("sudo:x:27:root"), ""},
		{"owner unknown", user, ownGroup, 0o664, "root:x:0:0::/root:/bin/sh\n", group("user:x:1000:user"), "owner is unknown"},
		{"broken user", user, ownGroup, 0o664, users + "broken\n", groups, "can't be read"},
		{"user without a number", user, ownGroup, 0o664, users + "x:x::1::/:/bin/sh\n", groups, "can't be read"},
		{"user without a group number", user, ownGroup, 0o664, users + "x:x:7:y::/:/bin/sh\n", groups, "can't be read"},
		{"broken group", user, ownGroup, 0o664, users, groups + "broken:x\n", "can't be read"},
		{"group with a negative number", user, ownGroup, 0o664, users, groups + "x:x:-1:\n", "can't be read"},
		{"too many users", user, ownGroup, 0o664, users + strings.Repeat("#\n", maxAccountFile/2), groups, "can't be read"},
		{"too many groups", user, ownGroup, 0o664, users, groups + strings.Repeat("#\n", maxAccountFile/2), "can't be read"},
	} {
		dir := t.TempDir()
		files := accountFiles{dir + "/passwd", dir + "/group"}
		if err := errors.Join(os.WriteFile(files.passwd, []byte(tt.passwd), 0o600), os.WriteFile(files.group, []byte(tt.group), 0o600)); err != nil {
			t.Fatal(err)
		}
		err := securePermissions(&syscall.Stat_t{Uid: tt.owner, Gid: tt.gid, Mode: tt.mode}, user, files)
		if tt.want == "" && err != nil || tt.want != "" && (err == nil || !strings.Contains(err.Error(), tt.want)) {
			t.Errorf("%s: %v, want %q", tt.name, err, tt.want)
		}
	}

	// Files that are missing or would block.
	dir := t.TempDir()
	good := func(name, data string) string {
		if err := os.WriteFile(dir+"/"+name, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
		return dir + "/" + name
	}
	passwd, groupFile := good("passwd", users), good("group", groups)
	if err := syscall.Mkfifo(dir+"/fifo", 0o600); err != nil {
		t.Fatal(err)
	}
	for _, files := range []accountFiles{{dir + "/none", groupFile}, {passwd, dir + "/none"}, {dir + "/fifo", groupFile}, {passwd, dir + "/fifo"}, {dir, groupFile}} {
		st := &syscall.Stat_t{Uid: user, Gid: ownGroup, Mode: 0o664}
		if err := securePermissions(st, user, files); !errors.Is(err, errAccounts) {
			t.Errorf("%v: %v", files, err)
		}
	}
}
