package api

import "testing"

// TestPortTokenVectors pins the derivation: every URL handed out depends on
// it. The expected values were computed outside this package, for the key
// bytes 0..31 and the account coreTestOwner.
func TestPortTokenVectors(t *testing.T) {
	key := make([]byte, 32)
	for i := range key {
		key[i] = byte(i)
	}
	tests := []struct {
		name  string
		port  string
		epoch uint
		want  string
	}{
		{name: "port", port: "3000", epoch: 0, want: "seso7xvqnoksobx5hwe2nlvjobt2c2y3"},
		{name: "next epoch", port: "3000", epoch: 1, want: "nfge6rl3faprocfmbe3skturmavaq5rx"},
		{name: "desktop", port: PortTokenDesktop, epoch: 0, want: "ohmmrqc25aflwnvlrkrzlhnqucygx4cu"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := PortToken(key, coreTestOwner, "bx_23456789", tt.port, tt.epoch); got != tt.want {
				t.Errorf("PortToken = %q, want %q", got, tt.want)
			}
		})
	}
}

// TestPortTokenBindsEveryInput checks that changing any input changes the
// token.
func TestPortTokenBindsEveryInput(t *testing.T) {
	key := make([]byte, 32)
	otherKey := append([]byte{1}, key[1:]...)
	otherOwner := coreTestOwner
	otherOwner[0]++
	base := PortToken(key, coreTestOwner, "bx_23456789", "3000", 0)
	for name, got := range map[string]string{
		"key":     PortToken(otherKey, coreTestOwner, "bx_23456789", "3000", 0),
		"owner":   PortToken(key, otherOwner, "bx_23456789", "3000", 0),
		"sandbox": PortToken(key, coreTestOwner, "bx_2345678a", "3000", 0),
		"port":    PortToken(key, coreTestOwner, "bx_23456789", "3001", 0),
		"epoch":   PortToken(key, coreTestOwner, "bx_23456789", "3000", 1),
	} {
		if got == base {
			t.Errorf("changing the %s kept the token", name)
		}
		if len(got) != portTokenLength {
			t.Errorf("token length = %d, want %d", len(got), portTokenLength)
		}
	}
}
