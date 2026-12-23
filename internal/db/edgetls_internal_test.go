package db

import (
	"bytes"
	"errors"
	"testing"

	"uuid"
)

// TestInstallSecretBinding checks that a sealed install secret hides its
// plaintext and opens only for the column and row it was sealed for.
func TestInstallSecretBinding(t *testing.T) {
	gcm, err := dataKeyAEAD(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	s := &Store{env: sealedEnv{gcm: gcm}}
	secret := []byte("not a real private key")
	sealed, err := s.SealInstallSecret("field", "row", secret)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(sealed, secret) {
		t.Fatal("the sealed value holds the plaintext")
	}
	if got, err := s.OpenInstallSecret("field", "row", sealed); err != nil || !bytes.Equal(got, secret) {
		t.Fatalf("open = %q, %v", got, err)
	}
	for _, tt := range []struct{ name, field, row string }{
		{"another field", "other", "row"},
		{"another row", "field", "other"},
		{"swapped", "row", "field"},
	} {
		if got, err := s.OpenInstallSecret(tt.field, tt.row, sealed); err == nil {
			t.Errorf("%s: opened %q", tt.name, got)
		}
	}
	// A sandbox's binding does not open it either.
	if _, err := s.env.open(sealed, aad(uuid.Nil(), "row", "field")); err == nil {
		t.Error("opened with a sandbox binding")
	}
}

func TestInstallSecretNeedsInstallKey(t *testing.T) {
	s := &Store{}
	if _, err := s.SealInstallSecret("field", "row", []byte("x")); !errors.Is(err, errStoreNotMigrated) {
		t.Errorf("seal = %v, want errStoreNotMigrated", err)
	}
	if _, err := s.OpenInstallSecret("field", "row", []byte("x")); !errors.Is(err, errStoreNotMigrated) {
		t.Errorf("open = %v, want errStoreNotMigrated", err)
	}
}
