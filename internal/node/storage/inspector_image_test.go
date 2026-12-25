package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// inspectorImageAdd writes the inspector initramfs into an image directory
// and declares it.
func inspectorImageAdd(t *testing.T, dir string, m map[string]any) {
	t.Helper()
	data := []byte("inspector initramfs")
	if err := os.WriteFile(filepath.Join(dir, InspectorArtifact), data, 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(data)
	m["artifacts"].(map[string]any)[InspectorArtifact] = map[string]any{"sha256": hex.EncodeToString(sum[:]), "size": len(data)}
}

// TestVerifyImageInspectorArtifact: an image has four artifacts or five. The
// fifth is checked like the others, and the manifest and the directory must
// agree on it.
func TestVerifyImageInspectorArtifact(t *testing.T) {
	cases := []struct {
		name    string
		want    bool
		wantErr string
		mutate  func(t *testing.T, dir string, m map[string]any)
	}{
		{"four artifacts", false, "", func(*testing.T, string, map[string]any) {}},
		{"five artifacts", true, "", inspectorImageAdd},
		{"file without a declaration", false, "unexpected entry", func(t *testing.T, dir string, m map[string]any) {
			inspectorImageAdd(t, dir, m)
			delete(m["artifacts"].(map[string]any), InspectorArtifact)
		}},
		{"declaration without a file", false, "misses", func(t *testing.T, dir string, m map[string]any) {
			inspectorImageAdd(t, dir, m)
			if err := os.Remove(filepath.Join(dir, InspectorArtifact)); err != nil {
				t.Fatal(err)
			}
		}},
		{"wrong hash", false, "sha256 mismatch", func(t *testing.T, dir string, m map[string]any) {
			inspectorImageAdd(t, dir, m)
			m["artifacts"].(map[string]any)[InspectorArtifact].(map[string]any)["sha256"] = strings.Repeat("0", 64)
		}},
		{"instead of a required artifact", false, "misses", func(t *testing.T, dir string, m map[string]any) {
			inspectorImageAdd(t, dir, m)
			delete(m["artifacts"].(map[string]any), "initrd")
			if err := os.Remove(filepath.Join(dir, "initrd")); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStore(t)
			const id = "ubuntu-24.04-v7"
			writeImage(t, s.ImageDir(), id, func(dir string, m map[string]any) { tc.mutate(t, dir, m) })
			root, err := os.OpenRoot(s.ImageDir())
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			img, err := s.verifyImage(t.Context(), root, id)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("verifyImage = %v, want an error with %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if img.Inspector != tc.want {
				t.Fatalf("Inspector = %t, want %t", img.Inspector, tc.want)
			}
		})
	}
}

// inspectorPinImage writes the files PinInspector opens under a new image
// directory; each kernel and initramfs names its image.
func inspectorPinImage(t *testing.T, s *Store, id string, inspector bool) Image {
	t.Helper()
	storageWriteBase(t, s, id)
	files := map[string]string{"kernel": "kernel of " + id}
	if inspector {
		files[InspectorArtifact] = "initramfs of " + id
	}
	for name, content := range files {
		if err := os.WriteFile(filepath.Join(s.ImagePath(id), name), []byte(content), 0o444); err != nil {
			t.Fatal(err)
		}
	}
	return Image{ID: id, Dir: s.ImagePath(id), Inspector: inspector}
}

func TestPinInspector(t *testing.T) {
	read := func(t *testing.T, f *os.File) string {
		t.Helper()
		raw, err := io.ReadAll(f)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	t.Run("one image", func(t *testing.T) {
		img := inspectorPinImage(t, newTestStore(t), "img-v7", true)
		pins, err := PinInspector(img, img)
		if err != nil {
			t.Fatal(err)
		}
		if got := read(t, pins.Kernel) + "|" + read(t, pins.Initramfs); got != "kernel of img-v7|initramfs of img-v7" {
			t.Fatalf("pinned %q", got)
		}
		for _, f := range []*os.File{pins.Base, pins.Kernel, pins.Initramfs} {
			if _, err := f.Write([]byte("x")); err == nil {
				t.Fatalf("%s is writable", f.Name())
			}
		}
		if err := pins.Close(); err != nil {
			t.Fatal(err)
		}
		if err := pins.Close(); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	})
	t.Run("the base of an older image", func(t *testing.T) {
		s := newTestStore(t)
		base, boot := inspectorPinImage(t, s, "img-v6", false), inspectorPinImage(t, s, "img-v7", true)
		pins, err := PinInspector(base, boot)
		if err != nil {
			t.Fatal(err)
		}
		defer pins.Close()
		if got := read(t, pins.Kernel) + "|" + read(t, pins.Initramfs); got != "kernel of img-v7|initramfs of img-v7" {
			t.Fatalf("pinned %q", got)
		}
		got, err := pins.Base.Stat()
		if err != nil {
			t.Fatal(err)
		}
		want, err := os.Stat(filepath.Join(base.Dir, "root.qcow2"))
		if err != nil {
			t.Fatal(err)
		}
		if !os.SameFile(got, want) {
			t.Fatal("the pinned base is not the snapshot image's root.qcow2")
		}
	})
	t.Run("an image without the artifact boots nothing", func(t *testing.T) {
		img := inspectorPinImage(t, newTestStore(t), "img-v6", false)
		if pins, err := PinInspector(img, img); err == nil || !strings.Contains(err.Error(), "has no "+InspectorArtifact) {
			t.Fatalf("PinInspector = %v, %v", pins, err)
		}
	})
	t.Run("a symlinked file is refused", func(t *testing.T) {
		img := inspectorPinImage(t, newTestStore(t), "img-v7", true)
		kernel := filepath.Join(img.Dir, "kernel")
		if err := os.Rename(kernel, kernel+".real"); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("kernel.real", kernel); err != nil {
			t.Fatal(err)
		}
		if pins, err := PinInspector(img, img); err == nil {
			pins.Close()
			t.Fatal("PinInspector followed a symlink")
		}
	})
}
