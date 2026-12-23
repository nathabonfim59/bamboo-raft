package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// gen runs outputgen and returns its two streams and exit status.
func gen(t *testing.T, args ...string) (stdout, stderr []byte, code int) {
	t.Helper()
	var o, e bytes.Buffer
	code = run(args, &o, &e)
	return o.Bytes(), e.Bytes(), code
}

// TestPatternAtAnyOffset: the pattern is a function of the offset, so a write
// of any size or start gives the same bytes as one write of everything.
func TestPatternAtAnyOffset(t *testing.T) {
	for _, pattern := range []string{patternMix, patternSeq} {
		for _, stream := range []string{"stdout", "stderr"} {
			c := config{n: 100000, pattern: pattern, end: endAny}
			whole := make([]byte, c.n)
			fill(whole, c, stream, 0)
			for _, off := range []uint64{0, 1, 7, 8, 9, 4095, 4096, 65535, 99999} {
				for _, size := range []int{1, 3, 8, 255, 4096} {
					size = int(min(uint64(size), c.n-off))
					part := make([]byte, size)
					fill(part, c, stream, off)
					if !bytes.Equal(part, whole[off:off+uint64(size)]) {
						t.Fatalf("%s %s: bytes [%d,+%d) differ from the whole", pattern, stream, off, size)
					}
				}
			}
		}
	}
}

func TestPatternProperties(t *testing.T) {
	c := config{n: 1 << 20, pattern: patternMix, end: endAny}
	a := make([]byte, c.n)
	b := make([]byte, c.n)
	fill(a, c, "stdout", 0)
	fill(b, c, "stderr", 0)
	if bytes.Equal(a, b) {
		t.Error("stdout and stderr carry the same bytes")
	}
	seen := map[byte]bool{}
	for _, v := range a[:4096] {
		seen[v] = true
	}
	if len(seen) != 256 {
		t.Errorf("the first 4096 bytes hold %d distinct values, want all 256", len(seen))
	}
	// A shifted copy must not equal the original anywhere near its start.
	if bytes.Equal(a[:4096], a[1:4097]) || bytes.Equal(a[:4096], a[4096:8192]) {
		t.Error("the pattern repeats or is constant")
	}
	s := config{n: 512, pattern: patternSeq, end: endAny}
	buf := make([]byte, 512)
	fill(buf, s, "stdout", 0)
	for i, v := range buf {
		if v != byte(i) {
			t.Fatalf("seq byte %d = %d", i, v)
		}
	}
}

func TestTextPattern(t *testing.T) {
	c := config{n: 200000, pattern: patternText, end: endNewline}
	buf := make([]byte, c.n)
	fill(buf, c, "stdout", 0)
	for i, v := range buf[:len(buf)-1] {
		if v < 0x20 || v > 0x7e {
			t.Fatalf("text byte %d = 0x%02x is not printable ASCII", i, v)
		}
	}
	if buf[len(buf)-1] != '\n' {
		t.Error("the last byte is not the newline asked for")
	}
	mix := make([]byte, c.n)
	fill(mix, config{n: c.n, pattern: patternMix, end: endNewline}, "stdout", 0)
	if bytes.Equal(buf, mix) {
		t.Error("text and mix are the same pattern")
	}
}

func TestEndModes(t *testing.T) {
	for _, n := range []uint64{1, 2, 100, 4096, 100000} {
		for _, stream := range []string{"stdout", "stderr"} {
			base := config{n: n, pattern: patternMix, end: endAny}
			for _, pattern := range []string{patternMix, patternSeq} {
				base.pattern = pattern
				plain := make([]byte, n)
				fill(plain, base, stream, 0)

				nl := base
				nl.end = endNewline
				withNL := make([]byte, n)
				fill(withNL, nl, stream, 0)
				if withNL[n-1] != '\n' || !bytes.Equal(withNL[:n-1], plain[:n-1]) {
					t.Errorf("n=%d %s %s: -end newline changed more than the last byte or did not end in a newline", n, pattern, stream)
				}
				no := base
				no.end = endNone
				noNL := make([]byte, n)
				fill(noNL, no, stream, 0)
				if noNL[n-1] == '\n' || !bytes.Equal(noNL[:n-1], plain[:n-1]) {
					t.Errorf("n=%d %s %s: -end none ends in a newline or changed more than the last byte", n, pattern, stream)
				}
			}
		}
	}
	// A seq stream whose natural last byte is a newline (offset 10 mod 256).
	c := config{n: 11, pattern: patternSeq, end: endNone}
	buf := make([]byte, 11)
	fill(buf, c, "stdout", 0)
	if buf[10] == '\n' {
		t.Error("-end none left the newline of seq at offset 10")
	}
}

// TestFlags covers every flag: stream selection, write sizes, rate, exit code
// and the sum file.
func TestFlags(t *testing.T) {
	dir := t.TempDir()
	c := config{n: 10000, pattern: patternMix, end: endAny}
	wantOut := make([]byte, c.n)
	fill(wantOut, c, "stdout", 0)
	wantErr := make([]byte, c.n)
	fill(wantErr, c, "stderr", 0)

	tests := []struct {
		name    string
		args    []string
		out     []byte
		err     []byte
		code    int
		wantSum map[string]string // stream -> expected bytes
	}{
		{"stdout only", []string{"-n", "10000"}, wantOut, nil, 0, nil},
		{"stderr only", []string{"-n", "10000", "-out", "stderr"}, nil, wantErr, 0, nil},
		{"both with odd write sizes", []string{"-n", "10000", "-out", "both", "-write", "1,7,333,4096"}, wantOut, wantErr, 0, nil},
		{"exit code", []string{"-n", "10000", "-exit", "3"}, wantOut, nil, 3, nil},
		{"nothing", []string{"-n", "0", "-out", "both", "-exit", "9"}, nil, nil, 9, nil},
		{"dry", []string{"-n", "10000", "-out", "both", "-dry"}, nil, nil, 0, nil},
		{"rate", []string{"-n", "10000", "-rate", "10000000"}, wantOut, nil, 0, nil},
		{"bad pattern", []string{"-pattern", "x"}, nil, nil, 2, nil},
		{"bad end", []string{"-end", "x"}, nil, nil, 2, nil},
		{"bad out", []string{"-out", "x"}, nil, nil, 2, nil},
		{"bad write", []string{"-write", "0"}, nil, nil, 2, nil},
		{"unknown flag", []string{"-nope"}, nil, nil, 2, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, code := gen(t, tc.args...)
			if code != tc.code {
				t.Fatalf("exit %d, want %d (stderr %q)", code, tc.code, stderr)
			}
			if tc.code == 2 {
				return
			}
			if !bytes.Equal(stdout, tc.out) {
				t.Errorf("stdout is %d bytes, want %d (or they differ)", len(stdout), len(tc.out))
			}
			if !bytes.Equal(stderr, tc.err) {
				t.Errorf("stderr is %d bytes, want %d (or they differ)", len(stderr), len(tc.err))
			}
		})
	}

	t.Run("sha-out", func(t *testing.T) {
		sums := filepath.Join(dir, "sums")
		stdout, stderr, code := gen(t, "-n", "10000", "-out", "both", "-write", "999", "-sha-out", sums)
		if code != 0 {
			t.Fatalf("exit %d", code)
		}
		if len(stdout) != 10000 || len(stderr) != 10000 {
			t.Fatalf("sizes %d and %d", len(stdout), len(stderr))
		}
		if bytes.Contains(stdout, []byte(hex.EncodeToString(sumOf(wantOut)))) {
			t.Error("the sum was written to the output")
		}
		raw, err := os.ReadFile(sums)
		if err != nil {
			t.Fatal(err)
		}
		want := "stdout " + hex.EncodeToString(sumOf(wantOut)) + " 10000\n" +
			"stderr " + hex.EncodeToString(sumOf(wantErr)) + " 10000\n"
		if string(raw) != want {
			t.Errorf("sha-out = %q, want %q", raw, want)
		}
		// The same sums without writing anything.
		dry := filepath.Join(dir, "dry")
		stdout, stderr, code = gen(t, "-n", "10000", "-out", "both", "-dry", "-sha-out", dry)
		if code != 0 || len(stdout) != 0 || len(stderr) != 0 {
			t.Fatalf("dry run wrote output or failed: exit %d", code)
		}
		rawDry, _ := os.ReadFile(dry)
		if string(rawDry) != want {
			t.Errorf("dry sums differ: %q", rawDry)
		}
	})
}

func sumOf(b []byte) []byte {
	h := sha256.Sum256(b)
	return h[:]
}

// TestCheck: -check finds the first differing offset, a short file, a long
// file and a repeated or missing byte; -prefix allows a short but correct one.
func TestCheck(t *testing.T) {
	dir := t.TempDir()
	c := config{n: 20000, pattern: patternMix, end: endAny}
	good := make([]byte, c.n)
	fill(good, c, "stderr", 0)

	write := func(name string, b []byte) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	flip := bytes.Clone(good)
	flip[12345] ^= 0xff
	flipFirst := bytes.Clone(good)
	flipFirst[0] ^= 1
	flipLast := bytes.Clone(good)
	flipLast[len(good)-1] ^= 1
	missing := slicesDelete(good, 5000)
	repeated := append(bytes.Clone(good[:5001]), good[5000:]...)
	long := append(bytes.Clone(good), 'x')
	big := config{n: 3<<20 + 17, pattern: patternMix, end: endNone}
	bigGood := make([]byte, big.n)
	fill(bigGood, big, "stdout", 0)
	bigBad := bytes.Clone(bigGood)
	bigBad[2<<20+5] ^= 4

	tests := []struct {
		name   string
		file   []byte
		cfg    config
		stream string
		prefix bool
		code   int
		say    string
	}{
		{"identical", good, c, "stderr", false, 0, "identical 20000 bytes"},
		{"wrong stream", good, c, "stdout", false, 1, "differs at offset"},
		{"flipped byte", flip, c, "stderr", false, 1, "differs at offset 12345:"},
		{"first byte", flipFirst, c, "stderr", false, 1, "differs at offset 0:"},
		{"last byte", flipLast, c, "stderr", false, 1, "differs at offset 19999:"},
		{"missing byte", missing, c, "stderr", false, 1, "differs at offset 5000:"},
		{"repeated byte", repeated, c, "stderr", false, 1, "differs at offset 5001:"},
		{"short", good[:100], c, "stderr", false, 1, "short: the file has 100 bytes"},
		{"short prefix", good[:100], c, "stderr", true, 0, "prefix 100 of 20000 bytes"},
		{"empty prefix", nil, c, "stderr", true, 0, "prefix 0 of 20000 bytes"},
		{"wrong prefix", flip[:15000], c, "stderr", true, 1, "differs at offset 12345:"},
		{"long", long, c, "stderr", true, 1, "longer:"},
		{"empty pattern, empty file", nil, config{pattern: patternMix, end: endAny}, "stdout", false, 0, "identical 0 bytes"},
		{"empty pattern, one byte", []byte{1}, config{pattern: patternMix, end: endAny}, "stdout", false, 1, "longer:"},
		{"large identical", bigGood, big, "stdout", false, 0, "identical 3145745 bytes"},
		{"large flipped", bigBad, big, "stdout", false, 1, "differs at offset 2097157:"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			args := []string{
				"-n", itoa(tc.cfg.n), "-pattern", tc.cfg.pattern, "-end", tc.cfg.end,
				"-out", tc.stream, "-check", write("f", tc.file),
			}
			if tc.prefix {
				args = append(args, "-prefix")
			}
			stdout, stderr, code := gen(t, args...)
			if code != tc.code {
				t.Fatalf("exit %d, want %d: %s %s", code, tc.code, stdout, stderr)
			}
			if !strings.Contains(string(stdout), tc.say) {
				t.Errorf("says %q, want %q", stdout, tc.say)
			}
		})
	}
	if _, _, code := gen(t, "-check", filepath.Join(dir, "absent")); code != 2 {
		t.Errorf("a missing file exits %d, want 2", code)
	}
	if _, _, code := gen(t, "-check", write("f", nil), "-out", "both"); code != 2 {
		t.Errorf("-check with -out both exits %d, want 2", code)
	}
}

func itoa(n uint64) string {
	var b [20]byte
	i := len(b)
	for {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
		if n == 0 {
			break
		}
	}
	return string(b[i:])
}

func slicesDelete(b []byte, i int) []byte {
	out := bytes.Clone(b[:i])
	return append(out, b[i+1:]...)
}
