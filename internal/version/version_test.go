package version

import "testing"

func TestRequested(t *testing.T) {
	tests := []struct {
		args []string
		want bool
	}{
		{[]string{"-version"}, true},
		{[]string{"--version"}, true},
		{nil, false},
		{[]string{}, false},
		{[]string{"-version", "-node.id=x"}, false},
		{[]string{"-node.id=x", "-version"}, false},
		{[]string{"-version=true"}, false},
		{[]string{"version"}, false},
		{[]string{"-v"}, false},
	}
	for _, tt := range tests {
		if got := Requested(tt.args); got != tt.want {
			t.Errorf("Requested(%q) = %t, want %t", tt.args, got, tt.want)
		}
	}
}
