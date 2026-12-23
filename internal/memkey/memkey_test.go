package memkey

import (
	"bytes"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
)

func memkeyPair(t *testing.T) (private, public []byte) {
	t.Helper()
	private, public, err := GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	if len(private) != PrivateKeySize || len(public) != PublicKeySize {
		t.Fatalf("key pair of %d and %d bytes", len(private), len(public))
	}
	return private, public
}

func memkeyKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, KeySize)
	rand.Read(key)
	return key
}

func TestSealOpen(t *testing.T) {
	private, public := memkeyPair(t)
	key := memkeyKey(t)
	sealed, err := Seal(public, "bx_abcdefgh", "mem-1", key)
	if err != nil {
		t.Fatal(err)
	}
	if len(sealed) != SealedSize || len(sealed) > MaxSealedSize {
		t.Fatalf("sealed key of %d bytes, want %d", len(sealed), SealedSize)
	}
	if bytes.Contains(sealed, key) {
		t.Fatal("the sealed bytes hold the plain key")
	}
	got, err := Open(private, "bx_abcdefgh", "mem-1", sealed)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, key) {
		t.Fatal("Open returned another key")
	}
	again, err := Seal(public, "bx_abcdefgh", "mem-1", key)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(again, sealed) {
		t.Fatal("two seals of the same key are equal")
	}
	if pub, err := PublicKey(private); err != nil || !bytes.Equal(pub, public) {
		t.Fatalf("PublicKey = %x, %v; want the generated public key", pub, err)
	}
}

// TestOpenRefuses: a seal opens only with its key pair, for its sandbox and
// memory id, and only as it was made.
func TestOpenRefuses(t *testing.T) {
	private, public := memkeyPair(t)
	otherPrivate, _ := memkeyPair(t)
	sealed, err := Seal(public, "bx_abcdefgh", "ab", memkeyKey(t))
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name            string
		private         []byte
		sandbox, memory string
		sealed          []byte
	}{
		{"other key pair", otherPrivate, "bx_abcdefgh", "ab", sealed},
		{"other sandbox", private, "bx_abcdefgk", "ab", sealed},
		{"other memory id", private, "bx_abcdefgh", "ac", sealed},
		// The ids are length-prefixed: moving a byte from one to the other
		// gives other associated data.
		{"shifted ids", private, "bx_abcdefgha", "b", sealed},
		{"empty", private, "bx_abcdefgh", "ab", nil},
		{"cut", private, "bx_abcdefgh", "ab", sealed[:len(sealed)-1]},
		{"longer", private, "bx_abcdefgh", "ab", append(bytes.Clone(sealed), 0)},
		{"too long a sandbox id", private, strings.Repeat("x", MaxSandboxIDLen+1), "ab", sealed},
	}
	for i := range sealed {
		altered := bytes.Clone(sealed)
		altered[i] ^= 0x01
		cases = append(cases, struct {
			name            string
			private         []byte
			sandbox, memory string
			sealed          []byte
		}{"altered byte", private, "bx_abcdefgh", "ab", altered})
	}
	for _, tc := range cases {
		if key, err := Open(tc.private, tc.sandbox, tc.memory, tc.sealed); !errors.Is(err, ErrOpen) || key != nil {
			t.Errorf("%s: Open = %x, %v; want ErrOpen", tc.name, key, err)
		}
	}
}

func TestBadArguments(t *testing.T) {
	_, public := memkeyPair(t)
	key := memkeyKey(t)
	for name, f := range map[string]func() error{
		"short key":       func() error { _, err := Seal(public, "bx_a", "m", key[:31]); return err },
		"long key":        func() error { _, err := Seal(public, "bx_a", "m", append(key, 0)); return err },
		"no sandbox":      func() error { _, err := Seal(public, "", "m", key); return err },
		"bad memory id":   func() error { _, err := Seal(public, "bx_a", "m/1", key); return err },
		"bad public key":  func() error { _, err := Seal(public[:31], "bx_a", "m", key); return err },
		"bad private key": func() error { _, err := Open(make([]byte, 31), "bx_a", "m", make([]byte, SealedSize)); return err },
		"no public key":   func() error { _, err := PublicKey(nil); return err },
	} {
		err := f()
		if err == nil {
			t.Errorf("%s: accepted", name)
			continue
		}
		if errors.Is(err, ErrOpen) {
			t.Errorf("%s: %v, want an argument error", name, err)
		}
	}
}

func TestKeyID(t *testing.T) {
	_, a := memkeyPair(t)
	_, b := memkeyPair(t)
	if KeyID(a) != KeyID(bytes.Clone(a)) {
		t.Fatal("KeyID is not stable")
	}
	if KeyID(a) == KeyID(b) {
		t.Fatal("two key pairs have one id")
	}
	if len(KeyID(a)) != 16 {
		t.Fatalf("KeyID %q, want 16 hex digits", KeyID(a))
	}
}

func TestValidMemoryID(t *testing.T) {
	for id, want := range map[string]bool{
		"":                                     false,
		"a":                                    true,
		"0192f5a3-7c1e-7d2a-9b1e-1f2e3d4c5b6a": true,
		"A_z-09":                               true,
		strings.Repeat("a", MaxMemoryIDLen):    true,
		strings.Repeat("a", MaxMemoryIDLen+1):  false,
		"a/b":                                  false,
		"a.b":                                  false,
		"a b":                                  false,
		"é":                                    false,
	} {
		if got := ValidMemoryID(id); got != want {
			t.Errorf("ValidMemoryID(%q) = %v, want %v", id, got, want)
		}
	}
}
