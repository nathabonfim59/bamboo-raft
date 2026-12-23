package server

import "testing"

func TestDerivePortTokenKeyIsStableAndIsolated(t *testing.T) {
	master := [32]byte{1, 2, 3, 4}
	derive := func(m [32]byte) [32]byte {
		t.Helper()
		key, err := DerivePortTokenKey(m)
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	key := derive(master)
	if key != derive(master) {
		t.Fatal("derivation is not stable across calls")
	}
	if key == master {
		t.Fatal("port token key equals the installation master key")
	}
	if key == derive([32]byte{9, 9, 9, 9}) {
		t.Fatal("different masters derived the same port token key")
	}
	upload, err := DeriveUploadSigningKey(master)
	if err != nil {
		t.Fatal(err)
	}
	download, err := DeriveDownloadSigningKey(master)
	if err != nil {
		t.Fatal(err)
	}
	if key == [32]byte(upload) || key == [32]byte(download) {
		t.Fatal("port token key is shared with a signed-URL key")
	}
}
