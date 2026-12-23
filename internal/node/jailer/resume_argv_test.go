package jailer

import (
	"slices"
	"strings"
	"testing"
)

// resumeArgv inserts "-incoming value" (copies times) after -S, where
// qemu.JailedArgs puts it for a memory resume.
func resumeArgv(t *testing.T, args []string, value string, copies int) []string {
	t.Helper()
	i := slices.Index(args, "-S")
	if i < 0 {
		t.Fatal("argv has no -S")
	}
	out := slices.Clone(args[:i+1])
	for range copies {
		out = append(out, "-incoming", value)
	}
	return append(out, args[i+1:]...)
}

// TestResumeIncomingOption: "-incoming defer" is accepted only for a memory
// resume launch (LaunchSpec.Resume), which needs it exactly once together
// with -S; every other launch, and every other value, is refused. Recovery
// proves a resumed QEMU's argv with ValidateResumeArgvMachine only.
func TestResumeIncomingOption(t *testing.T) {
	spec := jailerSpec(t, jailerLaunchID, jailerQCOW("", 0), jailerQCOW("/base.qcow2", 0))
	qcow := []bool{true, true}
	paused := bitmapPausedArgv(t, spec.Args, 1)
	withIncoming := resumeArgv(t, paused, "defer", 1)
	noS := slices.Delete(slices.Clone(withIncoming), slices.Index(withIncoming, "-S"), slices.Index(withIncoming, "-S")+1)
	tests := []struct {
		name   string
		resume bool
		args   []string
		reason string // "" = accepted for the launch
		// What recovery accepts: the plain validator and the resume one.
		plainOK, resumeOK bool
	}{
		{"boot", false, paused, "", true, false},
		{"boot with -incoming", false, withIncoming, "only for a memory resume", false, true},
		{"resume", true, withIncoming, "", false, true},
		{"resume without -incoming", true, paused, "exactly one -incoming", true, false},
		{"resume without -S", true, noS, "exactly one -incoming", false, false},
		{"resume with -incoming twice", true, resumeArgv(t, paused, "defer", 2), "more than once", false, false},
		{"resume from a socket", true, resumeArgv(t, paused, "tcp:0:4444", 1), "-incoming", false, false},
		{"resume from a file", true, resumeArgv(t, paused, "file:/etc/shadow", 1), "-incoming", false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := spec
			s.Args, s.Resume = tt.args, tt.resume
			err := validateArgs(s, qcow)
			if tt.reason == "" && err != nil {
				t.Fatalf("validateArgs = %v, want accepted", err)
			}
			if tt.reason != "" && (err == nil || !strings.Contains(err.Error(), tt.reason)) {
				t.Fatalf("validateArgs = %v, want an error with %q", err, tt.reason)
			}
			plainErr := ValidateArgvMachine(jailerLaunchID, tt.args, spec.Disks, "")
			resumeErr := ValidateResumeArgvMachine(jailerLaunchID, tt.args, spec.Disks, "")
			if (plainErr == nil) != tt.plainOK || (resumeErr == nil) != tt.resumeOK {
				t.Fatalf("recovery: plain %v (want ok=%t), resume %v (want ok=%t)", plainErr, tt.plainOK, resumeErr, tt.resumeOK)
			}
		})
	}
	t.Run("maintenance", func(t *testing.T) {
		s := jailerMaintSpec(t, jailerLaunchID, jailerQCOW("", 0), jailerQCOW("/base.qcow2", 0))
		s.Args, s.Resume = resumeArgv(t, s.Args, "defer", 1), true
		if err := validateArgs(s, qcow); err == nil || !strings.Contains(err.Error(), "-incoming") {
			t.Fatalf("a maintenance launch with -incoming: %v", err)
		}
	})
}
