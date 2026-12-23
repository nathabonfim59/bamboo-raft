package lazy

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// qcowQemuSub is the granularity of the qemu test's chunk contents: each
// 512 KiB of a data chunk is one constant byte, so qemu-io can write the
// reference with write -P.
const qcowQemuSub = 512 << 10

// qcowQemuByte is the content of byte pos of data chunk idx in the qemu
// test: never 0 and never qcowBaseByte.
func qcowQemuByte(idx, pos uint64) byte { return byte(0x21 + (idx*8+pos/qcowQemuSub)%0xd0) }

// qcowQemuReader serves qcowQemuByte contents.
type qcowQemuReader struct{}

func (qcowQemuReader) ReadChunk(_ context.Context, e snapformat.Entry, within uint64, p []byte) error {
	for i := range p {
		p[i] = qcowQemuByte(e.Index, within+uint64(i))
	}
	return nil
}

// qcowQemuRun runs a QEMU tool, logging the exact command line, and returns
// its stdout. Any failure (exit status, or "failed" in qemu-io's output,
// which older qemu-io versions report with exit 0) ends the test with the
// command and its full output.
func qcowQemuRun(t *testing.T, name string, args ...string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), name, args...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	line := qcowQemuCmdline(name, args)
	t.Logf("run: %s", line)
	err := cmd.Run()
	if err == nil && name == "qemu-io" && strings.Contains(stdout.String()+stderr.String(), "failed") {
		err = fmt.Errorf("qemu-io reported a failed command")
	}
	if err != nil {
		t.Fatalf("%s: %v\n--- stdout ---\n%s\n--- stderr ---\n%s", line, err, stdout.String(), stderr.String())
	}
	return stdout.String()
}

// qcowQemuCmdline quotes a command line for copy-pasting into a shell.
func qcowQemuCmdline(name string, args []string) string {
	q := []string{name}
	for _, a := range args {
		if strings.ContainsAny(a, " ,'\"=") {
			a = "'" + strings.ReplaceAll(a, "'", `'\''`) + "'"
		}
		q = append(q, a)
	}
	return strings.Join(q, " ")
}

// qcowQemuOpt escapes a path for QEMU's key=value option syntax.
func qcowQemuOpt(p string) string { return strings.ReplaceAll(p, ",", ",,") }

// qcowQemuMaterialize writes the image to a sparse file, skipping all-zero
// clusters.
func qcowQemuMaterialize(t *testing.T, im *Image, path string) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if err := f.Truncate(int64(im.Size())); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, clusterSize)
	for off := uint64(0); off < im.Size(); off += clusterSize {
		if err := im.ReadAt(t.Context(), buf, off); err != nil {
			t.Fatalf("ReadAt(%d): %v", off, err)
		}
		if snapformat.IsZero(buf) {
			continue
		}
		if _, err := f.WriteAt(buf, int64(off)); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestQcowQemu checks the image with QEMU's own tools: qemu-img check finds
// no errors or leaks, qemu-img compare finds it identical (over a real base)
// to a reference qcow2 built with qemu-io writes, and qemu-img map shows
// data, zero and backing extents where the manifest says.
//
// It skips unless qemu-img and qemu-io are on PATH. The image is always
// opened with an explicit backing node (--image-opts with
// backing.driver=qcow2,backing.file.filename=<base>), as the node does; the
// stored backing name "base" never resolves to a file here.
func TestQcowQemu(t *testing.T) {
	for _, tool := range []string{"qemu-img", "qemu-io"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s not on PATH", tool)
		}
	}
	t.Logf("qemu-img version: %s", strings.TrimSpace(qcowQemuRun(t, "qemu-img", "--version")))

	tests := []struct {
		name string
		m    *snapformat.Manifest
	}{
		// Data, unlisted, zero, data, unlisted, unlisted, data, zero,
		// unlisted, unlisted at the end.
		{name: "mixed with gaps", m: qcowManifest(40*qcowMiB, 0, qcowZ(2), 3, 6, qcowZ(7))},
		// 15.5 MiB: data, zero, unlisted, then a partial data chunk of
		// 3.5 MiB whose second cluster is partial.
		{name: "partial last chunk", m: qcowManifest(15*qcowMiB+512<<10, 0, qcowZ(1), 3)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			m := tc.m
			im, err := NewImage(m, qcowQemuReader{})
			if err != nil {
				t.Fatalf("NewImage: %v", err)
			}
			dir := t.TempDir()
			lazy := filepath.Join(dir, "lazy.qcow2")
			base := filepath.Join(dir, "base.qcow2")
			ref := filepath.Join(dir, "ref.qcow2")
			size := strconv.FormatUint(m.DiskBytes, 10)
			qcowQemuMaterialize(t, im, lazy)

			qcowQemuRun(t, "qemu-img", "create", "-f", "qcow2", base, size)
			qcowQemuRun(t, "qemu-io", "-f", "qcow2", "-c", fmt.Sprintf("write -P %#x 0 %d", qcowBaseByte, m.DiskBytes), base)
			lazyOpts := "driver=qcow2,file.driver=file,file.filename=" + qcowQemuOpt(lazy) +
				",backing.driver=qcow2,backing.file.driver=file,backing.file.filename=" + qcowQemuOpt(base)

			t.Run("check", func(t *testing.T) {
				out := qcowQemuRun(t, "qemu-img", "check", "--output=json", "--image-opts", lazyOpts)
				var res struct {
					CheckErrors int `json:"check-errors"`
					Corruptions int `json:"corruptions"`
					Leaks       int `json:"leaks"`
				}
				if err := json.Unmarshal([]byte(out), &res); err != nil {
					t.Fatalf("parse qemu-img check output: %v\n%s", err, out)
				}
				if res.CheckErrors != 0 || res.Corruptions != 0 || res.Leaks != 0 {
					t.Errorf("qemu-img check: %d check errors, %d corruptions, %d leaks\n%s", res.CheckErrors, res.Corruptions, res.Leaks, out)
				}
			})

			t.Run("compare", func(t *testing.T) {
				qcowQemuRun(t, "qemu-img", "create", "-f", "qcow2", "-b", base, "-F", "qcow2", ref, size)
				var cmds []string
				for _, e := range m.Chunks {
					start, n := e.Index*qcowCS, m.ChunkLen(e.Index)
					if e.Zero {
						cmds = append(cmds, "-c", fmt.Sprintf("write -z %d %d", start, n))
						continue
					}
					for sub := uint64(0); sub < n; sub += qcowQemuSub {
						k := min(qcowQemuSub, n-sub)
						cmds = append(cmds, "-c", fmt.Sprintf("write -P %#x %d %d", qcowQemuByte(e.Index, sub), start+sub, k))
					}
				}
				qcowQemuRun(t, "qemu-io", append(append([]string{"-f", "qcow2"}, cmds...), ref)...)
				qcowQemuRun(t, "qemu-img", "compare", "--image-opts", lazyOpts,
					"driver=qcow2,file.driver=file,file.filename="+qcowQemuOpt(ref))
			})

			t.Run("map", func(t *testing.T) {
				out := qcowQemuRun(t, "qemu-img", "map", "--output=json", "--image-opts", lazyOpts)
				var extents []struct {
					Start  uint64 `json:"start"`
					Length uint64 `json:"length"`
					Depth  int    `json:"depth"`
					Zero   bool   `json:"zero"`
					Data   bool   `json:"data"`
				}
				if err := json.Unmarshal([]byte(out), &extents); err != nil {
					t.Fatalf("parse qemu-img map output: %v\n%s", err, out)
				}
				var next uint64
				for _, x := range extents {
					if x.Start != next || x.Length == 0 {
						t.Fatalf("map extent at %d (length %d), want one at %d\n%s", x.Start, x.Length, next, out)
					}
					next = x.Start + x.Length
					// An extent may span chunks; check each chunk it touches.
					for idx := x.Start / qcowCS; idx*qcowCS < next; idx++ {
						e, ok := m.Lookup(idx)
						wantDepth, wantZero, wantData := 1, false, true // the base's data
						switch {
						case ok && e.Zero:
							wantDepth, wantZero, wantData = 0, true, false
						case ok:
							wantDepth = 0
						}
						if x.Depth != wantDepth || x.Zero != wantZero || x.Data != wantData {
							t.Errorf("map extent [%d, %d) over chunk %d: depth %d zero %v data %v, want depth %d zero %v data %v",
								x.Start, next, idx, x.Depth, x.Zero, x.Data, wantDepth, wantZero, wantData)
						}
					}
				}
				if next != m.DiskBytes {
					t.Errorf("map covers %d bytes, want %d\n%s", next, m.DiskBytes, out)
				}
			})
		})
	}
}
