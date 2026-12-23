package db

import (
	"bytes"
	"errors"
	"regexp"
	"testing"
	"testing/iotest"
)

var machineIDRE = regexp.MustCompile(`^[0-9a-f]{32}$`)

func TestMachineIDShape(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	for range 64 {
		id, err := newMachineID()
		if err != nil {
			t.Fatal(err)
		}
		if !machineIDRE.MatchString(id) {
			t.Fatalf("machine id %q is not 32 lowercase hex", id)
		}
		if seen[id] {
			t.Fatalf("machine id %q drawn twice", id)
		}
		seen[id] = true
	}
}

func TestMachineIDFrom(t *testing.T) {
	t.Parallel()
	good := bytes.Repeat([]byte{0xab}, 16)
	tests := []struct {
		name    string
		in      []byte
		want    string
		wantErr bool
	}{
		{"plain", good, "abababababababababababababababab", false},
		{"all zeros are drawn again", append(make([]byte, 16), good...), "abababababababababababababababab", false},
		{"two zero draws", append(make([]byte, 32), good...), "abababababababababababababababab", false},
		{"one non-zero byte is fine", append(make([]byte, 15), 1), "00000000000000000000000000000001", false},
		{"short read fails", good[:8], "", true},
		{"only zeros then EOF fails", make([]byte, 16), "", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := machineIDFrom(bytes.NewReader(tc.in))
			if tc.wantErr {
				if err == nil {
					t.Fatalf("machineIDFrom = %q, want an error", got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("machineIDFrom = %q, %v; want %q", got, err, tc.want)
			}
		})
	}
}

func TestMachineIDReadError(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	if _, err := machineIDFrom(iotest.ErrReader(boom)); !errors.Is(err, boom) {
		t.Fatalf("machineIDFrom error = %v, want it to wrap %v", err, boom)
	}
}
