package memhelper

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/nathabonfim59/bamboo-raft/internal/memkey"
	"github.com/nathabonfim59/bamboo-raft/internal/memsnap"
)

// middleEnv makes the test binary act as a node that starts a helper and
// then waits to be killed (TestRunPdeathsig). Its value is the helper's
// executable.
const middleEnv = "MEMHELPER_TEST_MIDDLE_EXE"

// nonDumpableEnv makes the test binary the positive control of
// TestMemHelperHardened's dumpable check: a process known not to be dumpable
// (memhelperTestNonDumpable).
const nonDumpableEnv = "MEMHELPER_TEST_NONDUMPABLE"

// TestMain lets the test binary act as the helper (the parent starts
// /proc/self/exe, which is this binary) and as the middle process of
// TestRunPdeathsig. The test child reports its environment and arguments in
// status.Test; production children never do.
func TestMain(m *testing.M) {
	if selected() {
		os.Exit(childMain(childOptions{report: func() *testReport {
			r := &testReport{Environ: os.Environ(), Args: os.Args}
			if d, err := unix.PrctlRetInt(unix.PR_GET_DUMPABLE, 0, 0, 0, 0); err == nil {
				r.Dumpable = &d
			}
			return r
		}}))
	}
	if exe := os.Getenv(middleEnv); exe != "" {
		os.Exit(memhelperTestMiddle(exe))
	}
	if os.Getenv(nonDumpableEnv) == "1" {
		os.Exit(memhelperTestNonDumpable())
	}
	os.Exit(m.Run())
}

func TestRunIfSelectedNotSelected(t *testing.T) {
	RunIfSelected() // os.Args are the test binary's: not selected
	if selected() {
		t.Fatal("the test binary's arguments select the helper")
	}
}

func TestSpecRedacts(t *testing.T) {
	sealed := bytes.Repeat([]byte{0xAB}, memkey.SealedSize)
	spec := Spec{Mode: ModeSave, SandboxID: "bx_1", MemoryID: "m1", KeyID: "k", SealedKey: sealed, Workers: 2}
	// No time in the records: its digits can look like a part of the key.
	opts := &slog.HandlerOptions{ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
		if len(groups) == 0 && a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	}}
	var logBuf bytes.Buffer
	slog.New(slog.NewJSONHandler(&logBuf, opts)).Info("x", "spec", spec)
	slog.New(slog.NewTextHandler(&logBuf, opts)).Info("x", "spec", spec)
	outs := []string{
		fmt.Sprint(spec), fmt.Sprintf("%v", spec), fmt.Sprintf("%+v", spec), fmt.Sprintf("%#v", spec),
		fmt.Sprintf("%v", &spec), fmt.Sprintf("%+v", []Spec{spec}), logBuf.String(),
	}
	// The start of the key in every form a []byte is likely to be printed in,
	// each long enough not to occur by chance.
	head := sealed[:4]
	leaks := []string{
		strings.Trim(fmt.Sprint(head), "[]"),
		hex.EncodeToString(head), strings.ToUpper(hex.EncodeToString(head)),
		fmt.Sprintf("% x", head), fmt.Sprintf("% X", head),
		strings.TrimSuffix(strings.TrimPrefix(fmt.Sprintf("%#v", head), "[]byte{"), "}"),
		string(head), strings.Trim(strconv.Quote(string(head)), `"`), // the text handler quotes a []byte
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.RawURLEncoding} {
		leaks = append(leaks, enc.EncodeToString(sealed), enc.EncodeToString(sealed[:6]))
	}
	for _, s := range outs {
		for _, leak := range leaks {
			if strings.Contains(s, leak) {
				t.Errorf("formatted Spec leaks the sealed key (%q): %s", leak, s)
			}
		}
		if !strings.Contains(s, "redacted") {
			t.Errorf("formatted Spec does not say redacted: %s", s)
		}
	}
}

// memhelperFixture is a data directory with a key pair and a sealed key.
type memhelperFixture struct {
	dataDir string
	public  []byte
	keyID   string
	key     []byte
}

func memhelperNewFixture(t *testing.T) memhelperFixture {
	t.Helper()
	dir := t.TempDir()
	st := doKeygen(dir)
	if !st.OK {
		t.Fatalf("keygen: %s: %s", st.Code, st.Message)
	}
	key := make([]byte, memkey.KeySize)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	return memhelperFixture{dataDir: dir, public: st.PublicKey, keyID: st.KeyID, key: key}
}

func (f memhelperFixture) seal(t *testing.T, public []byte, sandbox, memory string) []byte {
	t.Helper()
	sealed, err := memkey.Seal(public, sandbox, memory, f.key)
	if err != nil {
		t.Fatal(err)
	}
	return sealed
}

func (f memhelperFixture) request(t *testing.T, mode Mode, sandbox, memory string) request {
	return request{
		Mode: mode, DataDir: f.dataDir, SandboxID: sandbox, MemoryID: memory, KeyID: f.keyID,
		SealedKey: f.seal(t, f.public, sandbox, memory), Header: memhelperHeader(sandbox, memory, f.keyID), Workers: 2,
	}
}

func memhelperHeader(sandbox, memory, keyID string) memsnap.Header {
	return memsnap.Header{Format: memsnap.FormatVersion, SandboxID: sandbox, MemoryID: memory,
		VCPUs: 1, MemoryMiB: 256, DiskGiB: 1, KeyID: keyID, CreatedAtUnixMs: 1}
}

// memhelperStream is 3.5 MiB of half-compressible test data.
func memhelperStream() []byte {
	r := mrand.New(mrand.NewChaCha8([32]byte{1}))
	b := make([]byte, 3*memsnap.ChunkSize+memsnap.ChunkSize/2)
	for i := range b {
		if i%2 == 0 {
			b[i] = byte(r.Uint32())
		} else {
			b[i] = byte(i >> 12)
		}
	}
	return b
}

// memhelperSave runs doSave with the stream coming through a pipe and returns
// the snapshot file's path.
func memhelperSave(t *testing.T, req request, data []byte) (string, status) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mem")
	sink, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	pr, pw, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer pr.Close()
	go func() {
		_, _ = pw.Write(data)
		_ = pw.Close()
	}()
	return path, doSave(req, pr, sink)
}

func memhelperLoad(t *testing.T, req request, path string) ([]byte, status) {
	t.Helper()
	src, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	var out bytes.Buffer
	st := doLoad(req, src, &out)
	return out.Bytes(), st
}

func TestSaveLoadRoundTrip(t *testing.T) {
	f := memhelperNewFixture(t)
	data := memhelperStream()
	req := f.request(t, ModeSave, "bx_round", "m1")
	path, st := memhelperSave(t, req, data)
	if !st.OK {
		t.Fatalf("save: %s: %s", st.Code, st.Message)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if uint64(fi.Size()) != st.Size {
		t.Errorf("size %d, file has %d", st.Size, fi.Size())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, data[:4096]) || bytes.Contains(raw, f.key) {
		t.Error("the snapshot file holds plaintext or the key")
	}
	req.Mode = ModeLoad
	got, st := memhelperLoad(t, req, path)
	if !st.OK {
		t.Fatalf("load: %s: %s", st.Code, st.Message)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("load gave %d bytes, want the %d saved", len(got), len(data))
	}
}

func TestSaveFailures(t *testing.T) {
	f := memhelperNewFixture(t)
	other, _, err := memkey.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	otherPublic, err := memkey.PublicKey(other)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		change func(*request)
		want   Code
	}{
		{"sealed to another key pair", func(r *request) { r.SealedKey = f.seal(t, otherPublic, r.SandboxID, r.MemoryID) }, CodeNoKey},
		{"sealed for another memory id", func(r *request) { r.SealedKey = f.seal(t, f.public, r.SandboxID, "other") }, CodeNoKey},
		{"sealed key cut", func(r *request) { r.SealedKey = r.SealedKey[:10] }, CodeNoKey},
		{"another key id", func(r *request) { r.KeyID = "0011223344556677" }, CodeNoKey},
		{"no key pair", func(r *request) { r.DataDir = t.TempDir() }, CodeNoKey},
		{"header of another memory", func(r *request) { r.Header.MemoryID = "m2" }, CodeInternal},
		{"header of another sandbox", func(r *request) { r.Header.SandboxID = "bx_other" }, CodeInternal},
		{"no workers", func(r *request) { r.Workers = 0 }, CodeInternal},
		{"bad memory id", func(r *request) { r.MemoryID = "a/b"; r.Header.MemoryID = "a/b" }, CodeInternal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := f.request(t, ModeSave, "bx_save", "m1")
			tt.change(&req)
			_, st := memhelperSave(t, req, []byte("ram"))
			if st.OK || st.Code != tt.want {
				t.Fatalf("got ok=%v code %q (%s), want %q", st.OK, st.Code, st.Message, tt.want)
			}
			memhelperNoSecret(t, st.Message, f.key, req.SealedKey)
		})
	}
}

func TestLoadFailures(t *testing.T) {
	f := memhelperNewFixture(t)
	data := memhelperStream()
	saveReq := f.request(t, ModeSave, "bx_load", "m1")
	path, st := memhelperSave(t, saveReq, data)
	if !st.OK {
		t.Fatalf("save: %s: %s", st.Code, st.Message)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	writeVariant := func(t *testing.T, b []byte) string {
		p := filepath.Join(t.TempDir(), "variant")
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	otherKey := make([]byte, memkey.KeySize)
	if _, err := rand.Read(otherKey); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		change func(t *testing.T, r *request) string // returns the file to load
		want   Code
	}{
		{"wrong sealed key", func(t *testing.T, r *request) string {
			sealed, err := memkey.Seal(f.public, r.SandboxID, r.MemoryID, otherKey)
			if err != nil {
				t.Fatal(err)
			}
			r.SealedKey = sealed
			return path
		}, CodeCorrupt},
		{"sealed key that does not open", func(t *testing.T, r *request) string {
			r.SealedKey = bytes.Clone(r.SealedKey)
			r.SealedKey[40] ^= 1
			return path
		}, CodeCorrupt},
		{"header of another snapshot", func(t *testing.T, r *request) string {
			// The same key sealed for m2 opens, but the file is m1's.
			r.MemoryID = "m2"
			r.SealedKey = f.seal(t, f.public, r.SandboxID, "m2")
			return path
		}, CodeCorrupt},
		{"truncated", func(t *testing.T, r *request) string { return writeVariant(t, raw[:len(raw)-100]) }, CodeCorrupt},
		{"cut after the header", func(t *testing.T, r *request) string { return writeVariant(t, raw[:200]) }, CodeCorrupt},
		{"empty file", func(t *testing.T, r *request) string { return writeVariant(t, nil) }, CodeCorrupt},
		{"byte flipped", func(t *testing.T, r *request) string {
			b := bytes.Clone(raw)
			b[len(b)/2] ^= 0x40
			return writeVariant(t, b)
		}, CodeCorrupt},
		{"another key id", func(t *testing.T, r *request) string { r.KeyID = "0011223344556677"; return path }, CodeNoKey},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := f.request(t, ModeLoad, "bx_load", "m1")
			p := tt.change(t, &req)
			_, st := memhelperLoad(t, req, p)
			if st.OK || st.Code != tt.want {
				t.Fatalf("got ok=%v code %q (%s), want %q", st.OK, st.Code, st.Message, tt.want)
			}
			memhelperNoSecret(t, st.Message, f.key, req.SealedKey)
		})
	}
}

// memhelperFailWriter fails every write, like a pipe whose reader (QEMU) is
// gone.
type memhelperFailWriter struct{}

func (memhelperFailWriter) Write([]byte) (int, error) { return 0, errors.New("broken pipe") }

func TestLoadSinkGoneIsIO(t *testing.T) {
	f := memhelperNewFixture(t)
	req := f.request(t, ModeSave, "bx_io", "m1")
	path, st := memhelperSave(t, req, memhelperStream())
	if !st.OK {
		t.Fatalf("save: %s: %s", st.Code, st.Message)
	}
	src, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	req.Mode = ModeLoad
	st = doLoad(req, src, memhelperFailWriter{})
	if st.OK || st.Code != CodeIO {
		t.Fatalf("got ok=%v code %q (%s), want io", st.OK, st.Code, st.Message)
	}
}

func TestSaveSinkFailsIsIO(t *testing.T) {
	f := memhelperNewFixture(t)
	req := f.request(t, ModeSave, "bx_io", "m1")
	path := filepath.Join(t.TempDir(), "mem")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	sink, err := os.Open(path) // read-only: every write fails
	if err != nil {
		t.Fatal(err)
	}
	defer sink.Close()
	st := doSave(req, bytes.NewReader([]byte("ram")), sink)
	if st.OK || st.Code != CodeIO {
		t.Fatalf("got ok=%v code %q (%s), want io", st.OK, st.Code, st.Message)
	}
}

func memhelperNoSecret(t *testing.T, msg string, secrets ...[]byte) {
	t.Helper()
	for _, s := range secrets {
		if len(s) >= 8 && (strings.Contains(msg, string(s)) || strings.Contains(msg, fmt.Sprintf("%x", s[:8]))) {
			t.Errorf("message holds secret bytes: %q", msg)
		}
	}
}

func TestKeygen(t *testing.T) {
	dir := t.TempDir()
	st := doKeygen(dir)
	if !st.OK {
		t.Fatalf("keygen: %s: %s", st.Code, st.Message)
	}
	if len(st.PublicKey) != memkey.PublicKeySize || st.KeyID != memkey.KeyID(st.PublicKey) {
		t.Fatalf("bad public key or id")
	}
	keyPath := filepath.Join(dir, KeyFile)
	for p, want := range map[string]os.FileMode{filepath.Dir(keyPath): 0o700 | os.ModeDir, keyPath: 0o600} {
		fi, err := os.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode() != want {
			t.Errorf("%s: mode %v, want %v", p, fi.Mode(), want)
		}
	}
	private, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains([]byte(fmt.Sprint(st)), private) {
		t.Error("the keygen status holds the private key")
	}
	again := doKeygen(dir)
	if !again.OK || again.KeyID != st.KeyID || !bytes.Equal(again.PublicKey, st.PublicKey) {
		t.Fatalf("second keygen: ok=%v id %q, want the same pair %q", again.OK, again.KeyID, st.KeyID)
	}
	entries, err := os.ReadDir(filepath.Dir(keyPath))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Errorf("the key directory holds %d entries, want only the key", len(entries))
	}
}

func TestKeygenRefuses(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, dir string) // dir is the data dir, after a first keygen
	}{
		{"file mode 0640", func(t *testing.T, dir string) { memhelperChmod(t, filepath.Join(dir, KeyFile), 0o640) }},
		{"file mode 0400", func(t *testing.T, dir string) { memhelperChmod(t, filepath.Join(dir, KeyFile), 0o400) }},
		{"directory mode 0750", func(t *testing.T, dir string) { memhelperChmod(t, filepath.Join(dir, "memory"), 0o750) }},
		{"file too short", func(t *testing.T, dir string) { memhelperRewrite(t, filepath.Join(dir, KeyFile), []byte("short")) }},
		{"file too long", func(t *testing.T, dir string) {
			memhelperRewrite(t, filepath.Join(dir, KeyFile), bytes.Repeat([]byte{1}, memkey.PrivateKeySize+1))
		}},
		{"file empty", func(t *testing.T, dir string) { memhelperRewrite(t, filepath.Join(dir, KeyFile), nil) }},
		{"file is a symlink", func(t *testing.T, dir string) {
			p := filepath.Join(dir, KeyFile)
			if err := os.Rename(p, p+".real"); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(p+".real", p); err != nil {
				t.Fatal(err)
			}
		}},
		{"file is a directory", func(t *testing.T, dir string) {
			p := filepath.Join(dir, KeyFile)
			if err := os.Remove(p); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(p, 0o700); err != nil {
				t.Fatal(err)
			}
		}},
		{"directory is a symlink", func(t *testing.T, dir string) {
			p := filepath.Join(dir, "memory")
			if err := os.Rename(p, filepath.Join(dir, "elsewhere")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(dir, "elsewhere"), p); err != nil {
				t.Fatal(err)
			}
		}},
		{"other owner", func(t *testing.T, dir string) {
			if os.Geteuid() != 0 {
				t.Skip("chown needs root; the mode rows cover the same check unprivileged")
			}
			if err := os.Lchown(filepath.Join(dir, KeyFile), 65534, 65534); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if st := doKeygen(dir); !st.OK {
				t.Fatalf("first keygen: %s", st.Message)
			}
			tt.setup(t, dir)
			before := memhelperSnapshotDir(t, filepath.Join(dir, "memory"))
			st := doKeygen(dir)
			if st.OK || st.Code != CodeInternal {
				t.Fatalf("got ok=%v code %q, want internal", st.OK, st.Code)
			}
			if after := memhelperSnapshotDir(t, filepath.Join(dir, "memory")); after != before {
				t.Errorf("keygen changed the key directory:\n before %s\n after  %s", before, after)
			}
			// save and load refuse the same file as internal, not no_key.
			if _, err := readKeyFile(dir); err == nil || errors.Is(err, errNoKeyFile) {
				t.Errorf("readKeyFile: %v, want a refusal", err)
			}
		})
	}
}

func TestKeygenRelativeDataDir(t *testing.T) {
	if st := doKeygen("relative/dir"); st.OK || st.Code != CodeInternal {
		t.Fatalf("got ok=%v code %q, want internal", st.OK, st.Code)
	}
}

func memhelperChmod(t *testing.T, p string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(p, mode); err != nil {
		t.Fatal(err)
	}
}

func memhelperRewrite(t *testing.T, p string, b []byte) {
	t.Helper()
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// memhelperSnapshotDir describes a directory's entries: names, modes, sizes
// and content hashes, without following symlinks.
func memhelperSnapshotDir(t *testing.T, dir string) string {
	t.Helper()
	var b strings.Builder
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "unreadable: " + err.Error()
	}
	for _, e := range entries {
		fi, err := os.Lstat(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "%s %v %d", e.Name(), fi.Mode(), fi.Size())
		if fi.Mode().IsRegular() {
			c, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err == nil {
				fmt.Fprintf(&b, " %x", c)
			}
		}
		b.WriteString("; ")
	}
	return b.String()
}

var _ io.Writer = memhelperFailWriter{}

func TestDecodeRequest(t *testing.T) {
	sealed := bytes.Repeat([]byte{0xC3, 0x5A}, memkey.SealedSize/2)
	valid := request{Mode: ModeSave, DataDir: "/data", SandboxID: "bx_req", MemoryID: "m1", KeyID: "k1",
		SealedKey: sealed, Header: memhelperHeader("bx_req", "m1", "k1"), Workers: 3}
	enc, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	// pad fills a valid request with trailing white space (still one JSON
	// value) up to n bytes.
	pad := func(n int) []byte { return append(bytes.Clone(enc), bytes.Repeat([]byte(" "), n-len(enc))...) }
	b64 := base64.StdEncoding.EncodeToString(sealed)
	tests := []struct {
		name  string
		input []byte
		ok    bool
	}{
		{"valid", enc, true},
		{"exactly maxRequest bytes", pad(maxRequest), true},
		{"maxRequest+1 bytes", pad(maxRequest + 1), false},
		{"unknown member", append([]byte(`{"extra":1,`), enc[1:]...), false},
		{"garbage", []byte("\x00\xffnot json"), false},
		{"empty", nil, false},
		{"cut", enc[:len(enc)/2], false},
		{"two values", append(bytes.Clone(enc), enc...), false},
		{"sealed key not base64", []byte(`{"mode":"save","sealed_key":"` + string(sealed) + `"}`), false},
		{"sealed key of the wrong type", []byte(`{"mode":"save","sealed_key":["` + b64 + `"]}`), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decodeRequest(bytes.NewReader(tt.input))
			if !tt.ok {
				if err == nil {
					t.Fatal("decodeRequest accepted it")
				}
				msg := err.Error()
				if strings.Contains(msg, string(sealed)) || strings.Contains(msg, b64) ||
					strings.Contains(msg, fmt.Sprintf("%x", sealed[:8])) || strings.Contains(msg, b64[:12]) {
					t.Fatalf("the error quotes the sealed key: %q", msg)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got.Mode != valid.Mode || got.DataDir != valid.DataDir || got.SandboxID != valid.SandboxID ||
				got.MemoryID != valid.MemoryID || got.KeyID != valid.KeyID || got.Workers != valid.Workers ||
				got.Header != valid.Header || !bytes.Equal(got.SealedKey, sealed) {
				t.Fatal("the decoded request differs from the one encoded")
			}
		})
	}
}
