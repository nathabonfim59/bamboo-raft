package images_test

import (
	"context"
	"os/exec"
	"testing"
	"time"
)

// TestBrowserScript runs images/bbraft_browser_test.sh: the browser view's
// launcher against fake Xvfb, x11vnc, websockify and chromium (the clipboard
// flags, the relaunch bound, the stale lock, the profile file read verbatim).
// It skips when bash, python3 (which binds the fake X socket) or pgrep is
// missing, and fails on any FAIL line of the script.
func TestBrowserScript(t *testing.T) {
	for _, tool := range []string{"bash", "python3", "pgrep", "setsid"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	out, err := exec.CommandContext(ctx, "bash", "bbraft_browser_test.sh").CombinedOutput()
	if err != nil {
		t.Fatalf("bbraft_browser_test.sh: %v\n%s", err, out)
	}
}
