package cli

import (
	"strings"
	"testing"

	"github.com/spf13/cobra"
)

// TestTelemetryValuesNeverPrinted plants three header values, hands them to
// `telemetry set` from a file, from standard input and from the prompt, and runs
// it through every ending it has (saved and tested, saved and test failed,
// refused, a server error, no server) in text and JSON. The values are in the
// request the fake recorded and nowhere else: not in stdout, not in stderr, not
// in the JSON error line, not in the command line.
func TestTelemetryValuesNeverPrinted(t *testing.T) {
	plants := []string{telPlantValue1, telPlantValue2, telPlantValue3}
	endings := []struct {
		name  string
		setup func(*histCLIFake)
	}{
		{"saved and tested", func(*histCLIFake) {}},
		{"test failed", func(f *histCLIFake) {
			f.telTest.OK, f.telTest.Message = false, new("the receiver refused the credentials")
		}},
		{"forbidden", func(f *histCLIFake) { f.telForbidden = true }},
		{"server error", func(f *histCLIFake) { f.telFailStatus = 500 }},
		{"bad request", func(f *histCLIFake) { f.telFailStatus = 400 }},
		{"no server", func(*histCLIFake) {}},
	}
	for _, source := range []string{"file", "stdin", "prompt"} {
		for _, ending := range endings {
			for _, json := range []bool{false, true} {
				name := source + "/" + ending.name
				if json {
					name += "/json"
				}
				t.Run(name, func(t *testing.T) {
					f := newHistCLIFake(t)
					ending.setup(f)
					lines := "x-one: " + telPlantValue1 + "\nx-two: " + telPlantValue2 + "\nx-three: " + telPlantValue3 + "\n"
					args := []string{"telemetry", "set", telEndpoint}
					stdin := ""
					var term Terminal
					switch source {
					case "file":
						args = append(args, "--header-file", telWriteFile(t, lines))
					case "stdin":
						args, stdin = append(args, "--header-file", "-"), lines
					case "prompt":
						args = append(args, "--header", "x-one", "--header", "x-two", "--header", "x-three")
						term = &histTerminal{answers: plants}
					}
					if json {
						args = append(args, "--json")
					}
					e := newHistCLIEnv(t, f, !json, stdin, term)
					if ending.name == "no server" {
						e.server.Close()
					}
					code := e.run(t, args...)
					histNoPlants(t, "argv", strings.Join(args, " "), plants...)
					histNoPlants(t, "stdout", e.stdout.String(), plants...)
					histNoPlants(t, "stderr", e.stderr.String(), plants...)
					wantFail := ending.name != "saved and tested"
					if (code != 0) != wantFail {
						t.Errorf("exit %d for %s", code, ending.name)
					}
					if ending.name == "saved and tested" && len(f.find("PUT", "/telemetry")) != 1 {
						t.Errorf("the values did not reach the server")
					}
				})
			}
		}
	}
}

// TestTelemetryShowNeverPrintsValues: even a server that answers the values
// with the names (which the API never does) does not make `show`, `set` or
// `delete` print one; the answer is refused without echo.
func TestTelemetryShowNeverPrintsValues(t *testing.T) {
	for _, json := range []bool{false, true} {
		f := newHistCLIFake(t)
		f.telLeak = true
		args := []string{"telemetry", "set", telEndpoint, "--header-file", "-"}
		setEnv := newHistCLIEnv(t, f, !json, "x-one: "+telPlantValue1+"\n", nil)
		if code := setEnv.run(t, args...); code != 0 {
			t.Fatalf("set: exit %d: %s", code, setEnv.stderr.String())
		}
		hostile := []string{"telemetry", "show"}
		if json {
			hostile = append(hostile, "--json")
		}
		show := newHistCLIEnv(t, f, !json, "", nil)
		if code := show.run(t, hostile...); code != 1 {
			t.Fatalf("show: exit %d, want 1 (the answer has the wrong shape)", code)
		}
		histNoPlants(t, "show stdout", show.stdout.String(), telPlantValue1)
		histNoPlants(t, "show stderr", show.stderr.String(), telPlantValue1)
		// A set without header options reads the destination first: the same.
		again := newHistCLIEnv(t, f, !json, "", nil)
		if code := again.run(t, "telemetry", "set", telEndpoint); code != 1 {
			t.Fatalf("set after a hostile read: exit %d", code)
		}
		histNoPlants(t, "set stdout", again.stdout.String(), telPlantValue1)
		histNoPlants(t, "set stderr", again.stderr.String(), telPlantValue1)
	}
}

// TestNoCommandTakesAHeaderValueAsAFlag walks every command of the tree: no flag
// of any of them is named for a value, and the one flag that names a header,
// --header, only ever takes its name (a NAME=VALUE is refused without echo, see
// TestTelemetrySetRefusals).
func TestNoCommandTakesAHeaderValueAsAFlag(t *testing.T) {
	app := NewApp(Options{})
	banned := []string{"headers", "header-value", "value", "secret", "api-key", "authorization", "auth", "password", "token"}
	var walk func(*cobra.Command)
	walk = func(cmd *cobra.Command) {
		for _, name := range banned {
			if cmd.Flags().Lookup(name) != nil {
				t.Errorf("%s has a --%s flag: a secret must never be a flag", cmd.CommandPath(), name)
			}
		}
		for _, sub := range cmd.Commands() {
			walk(sub)
		}
	}
	walk(app.root)
	set, _, err := app.root.Find([]string{"telemetry", "set"})
	if err != nil {
		t.Fatal(err)
	}
	for _, flag := range []string{"header-file", "header", "no-headers"} {
		if set.Flags().Lookup(flag) == nil {
			t.Errorf("telemetry set has no --%s", flag)
		}
	}
	if usage := set.Flags().Lookup("header").Usage; !strings.Contains(usage, "name of a header") {
		t.Errorf("--header usage %q must say it takes a name", usage)
	}
}
