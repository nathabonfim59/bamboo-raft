package agentrunner

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// The computer entry tests: a temp home and a stand-in desktop unit file
// (its presence is what "the image has the desktop" means). No harness runs.

// cfgDesktopMerger is a merger over home on an image with the desktop; the
// returned function takes the desktop away.
func cfgDesktopMerger(t *testing.T, home string) (*configMerger, func()) {
	t.Helper()
	unit := filepath.Join(t.TempDir(), "bbraft-desktop.service")
	if err := os.WriteFile(unit, []byte("[Unit]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	m := newConfigMerger(home, nil)
	m.desktopUnit = unit
	return m, func() {
		if err := os.Remove(unit); err != nil {
			t.Fatal(err)
		}
	}
}

const (
	cfgStdioJSON = `{"command":"/usr/local/bin/bbraft-guest","args":["mcp","computer"]}`
	cfgClaudeMCP = `{"type":"stdio","command":"/usr/local/bin/bbraft-guest","args":["mcp","computer"]}`
	cfgPiMCP     = `{"exposure":"direct","command":"/usr/local/bin/bbraft-guest","args":["mcp","computer"]}`
	// cfgOpenCodeOldMCP is opencode's entry before codemode false.
	cfgOpenCodeOldMCP = `{"type":"local","command":["/usr/local/bin/bbraft-guest","mcp","computer"],"enabled":true}`
	cfgOpenCodeMCP    = `{"type":"local","command":["/usr/local/bin/bbraft-guest","mcp","computer"],"enabled":true,"codemode":false}`
)

// cfgJSONFile is a file holding only member outer.computer = val.
func cfgJSONFile(outer, val string) string {
	return "{\n  \"" + outer + "\": {\n    \"computer\": " + val + "\n  }\n}\n"
}

// cfgComputerCase is where one harness gets the computer entry.
type cfgComputerCase struct {
	name string
	p    agentwire.Provider
	file string
	want string // the file for an empty home
	// user is a file whose own computer entry must win; other is one with
	// another server of the user's, which must stay beside ours.
	user, other string
}

var cfgComputerCases = []cfgComputerCase{
	{
		name: "claude", p: agentwire.ProviderClaude, file: ".claude.json",
		want:  cfgJSONFile("mcpServers", cfgClaudeMCP),
		user:  `{"mcpServers": {"computer": {"command": "my-computer"}}, "numStartups": 3}`,
		other: `{"mcpServers": {"mine": {"command": "mine"}}}`,
	},
	{
		name: "codex", p: agentwire.ProviderCodex, file: ".codex/config.toml",
		want:  "# >>> bbraft (managed) >>>\n[mcp_servers.computer]\ncommand = \"/usr/local/bin/bbraft-guest\"\nargs = [\"mcp\", \"computer\"]\n# <<< bbraft <<<\n",
		user:  "[mcp_servers.computer]\ncommand = \"my-computer\"\n",
		other: "[mcp_servers.mine]\ncommand = \"mine\"\n",
	},
	{
		name: "pi", p: agentwire.ProviderPi, file: ".pi/agent/mcp.json",
		want:  cfgJSONFile("mcpServers", cfgPiMCP),
		user:  `{"mcpServers": {"computer": {"command": "my-computer"}}}`,
		other: `{"mcpServers": {"mine": {"command": "mine"}}}`,
	},
	{
		name: "prime", p: agentwire.ProviderPrimeAgent, file: ".prime/agent/settings.json",
		want:  cfgJSONFile("mcpServers", cfgStdioJSON),
		user:  `{"mcpServers": {"computer": {"command": "my-computer"}}}`,
		other: `{"theme": "dark", "mcpServers": {"mine": {"command": "mine"}}}`,
	},
	{
		name: "opencode", p: agentwire.ProviderOpenCode, file: ".config/opencode/opencode.json",
		want:  cfgJSONFile("mcp", cfgOpenCodeMCP),
		user:  `{"mcp": {"computer": {"type": "local", "command": ["my-computer"]}}}`,
		other: `{"mcp": {"mine": {"type": "local", "command": ["mine"]}}}`,
	},
	{
		name: "kimi", p: agentwire.ProviderKimi, file: ".kimi-code/mcp.json",
		want:  cfgJSONFile("mcpServers", cfgStdioJSON),
		user:  `{"mcpServers": {"computer": {"url": "http://127.0.0.1:1/mcp"}}}`,
		other: `{"mcpServers": {"mine": {"command": "mine"}}}`,
	},
	{
		name: "vibe", p: agentwire.ProviderMistral, file: ".vibe/config.toml",
		want: "# >>> bbraft (managed) >>>\n[[mcp_servers]]\nname = \"computer\"\ntransport = \"stdio\"\n" +
			"command = \"/usr/local/bin/bbraft-guest\"\nargs = [\"mcp\", \"computer\"]\n# <<< bbraft <<<\n",
		user:  "[[mcp_servers]]\nname = \"computer\"\ntransport = \"http\"\nurl = \"http://127.0.0.1:1/mcp\"\n",
		other: "[[mcp_servers]]\nname = \"mine\"\ntransport = \"stdio\"\ncommand = \"mine\"\n",
	},
}

// TestConfigMergeComputerGolden: on an image with the desktop, an empty home
// gets the computer entry in each harness's own format, whatever the
// environment.
func TestConfigMergeComputerGolden(t *testing.T) {
	for _, c := range cfgComputerCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			m, _ := cfgDesktopMerger(t, home)
			m.Merge(c.p, []string{"PATH=/usr/bin"})
			if got := cfgFile(t, home, c.file); got != c.want {
				t.Fatalf("%s:\n%s\nwant:\n%s", c.file, got, c.want)
			}
			// The same merge again changes nothing.
			m.Merge(c.p, []string{"PATH=/usr/bin"})
			if got := cfgFile(t, home, c.file); got != c.want {
				t.Fatalf("second merge, %s:\n%s", c.file, got)
			}
		})
	}
}

// TestConfigMergeComputerUserWins: a computer entry of the user's own is
// kept byte for byte, in every format, and ours is not added beside it.
func TestConfigMergeComputerUserWins(t *testing.T) {
	for _, c := range cfgComputerCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfgPut(t, home, c.file, c.user)
			m, gone := cfgDesktopMerger(t, home)
			m.Merge(c.p, nil)
			if got := cfgFile(t, home, c.file); got != c.user {
				t.Fatalf("the user's computer entry changed:\n%s\nwant:\n%s", got, c.user)
			}
			// Nor does the desktop going away remove it.
			gone()
			m.Merge(c.p, nil)
			if got := cfgFile(t, home, c.file); got != c.user {
				t.Fatalf("the user's computer entry changed without the desktop:\n%s", got)
			}
		})
	}
}

// TestConfigMergeComputerBeside: the user's other servers stay, and ours is
// added next to them; without the desktop ours goes and theirs stays.
func TestConfigMergeComputerBeside(t *testing.T) {
	for _, c := range cfgComputerCases {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfgPut(t, home, c.file, c.other)
			m, gone := cfgDesktopMerger(t, home)
			m.Merge(c.p, nil)
			got := cfgFile(t, home, c.file)
			if !strings.Contains(got, "mine") || !strings.Contains(got, "/usr/local/bin/bbraft-guest") {
				t.Fatalf("want both servers:\n%s", got)
			}
			if strings.HasSuffix(c.file, ".toml") && !strings.Contains(got, c.other) {
				t.Fatalf("the user's text is not kept as a whole:\n%s", got)
			}
			gone()
			m.Merge(c.p, nil)
			got = cfgFile(t, home, c.file)
			if !strings.Contains(got, "mine") || strings.Contains(got, "bbraft-guest") {
				t.Fatalf("without the desktop, want only the user's server:\n%s", got)
			}
			if strings.HasSuffix(c.file, ".toml") && got != c.other {
				t.Fatalf("without the desktop, want the user's file back:\n%s\nwant:\n%s", got, c.other)
			}
		})
	}
}

// TestConfigMergeComputerReindented: a harness that rewrites its own file
// (Claude Code does with ~/.claude.json) with other whitespace and another
// member order leaves the entry ours: it goes when the desktop goes.
func TestConfigMergeComputerReindented(t *testing.T) {
	home := t.TempDir()
	m, gone := cfgDesktopMerger(t, home)
	m.Merge(agentwire.ProviderClaude, nil)
	var doc map[string]any
	if err := json.Unmarshal([]byte(cfgFile(t, home, ".claude.json")), &doc); err != nil {
		t.Fatal(err)
	}
	doc["numStartups"] = 1.0
	out, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	// Two-space indentation everywhere, as the harness writes it.
	rewritten := cfgIndent(t, out)
	if strings.Contains(rewritten, cfgClaudeMCP) || !strings.Contains(rewritten, `"args": [`) {
		t.Fatal("the rewrite kept our entry's bytes or order; the test proves nothing")
	}
	cfgPut(t, home, ".claude.json", rewritten)
	gone()
	m.Merge(agentwire.ProviderClaude, nil)
	got := cfgFile(t, home, ".claude.json")
	if strings.Contains(got, "computer") || !strings.Contains(got, "numStartups") {
		t.Fatalf("want our entry gone and the harness's kept:\n%s", got)
	}
}

// cfgIndent re-indents JSON with two spaces.
func cfgIndent(t *testing.T, data []byte) string {
	t.Helper()
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatal(err)
	}
	out, err := json.Marshal(v, json.Deterministic(true), jsontext.Multiline(true), jsontext.WithIndent("  "))
	if err != nil {
		t.Fatal(err)
	}
	return string(out) + "\n"
}

// TestConfigMergeComputerTOMLConflicts: a user's codex file that defines
// the computer server in another TOML spelling, or makes mcp_servers
// something our table cannot extend, gets no table of ours (it would be
// invalid TOML or a duplicate).
func TestConfigMergeComputerTOMLConflicts(t *testing.T) {
	for _, c := range []struct {
		name, file, user string
		p                agentwire.Provider
	}{
		{"codex inline in table", ".codex/config.toml", "[mcp_servers]\ncomputer = { command = \"mine\" }\n", agentwire.ProviderCodex},
		{"codex dotted key in table", ".codex/config.toml", "[mcp_servers]\ncomputer.command = \"mine\"\n", agentwire.ProviderCodex},
		{"codex dotted key at top", ".codex/config.toml", "mcp_servers.computer.command = \"mine\"\n", agentwire.ProviderCodex},
		{"codex inline table at top", ".codex/config.toml", "mcp_servers = { }\n", agentwire.ProviderCodex},
		{"codex subtable", ".codex/config.toml", "[mcp_servers.computer.env]\nA = \"1\"\n", agentwire.ProviderCodex},
		{"vibe inline array", ".vibe/config.toml", "mcp_servers = []\n", agentwire.ProviderMistral},
		{"vibe table", ".vibe/config.toml", "[mcp_servers]\nx = 1\n", agentwire.ProviderMistral},
	} {
		t.Run(c.name, func(t *testing.T) {
			home := t.TempDir()
			cfgPut(t, home, c.file, c.user)
			m, _ := cfgDesktopMerger(t, home)
			m.Merge(c.p, nil)
			if got := cfgFile(t, home, c.file); got != c.user {
				t.Fatalf("want the user's file untouched:\n%s\nwant:\n%s", got, c.user)
			}
		})
	}
}

// TestConfigMergeComputerOnlyWithDesktop: without the desktop no harness
// gets a computer entry, and MergeAll with it writes one file per harness
// but Claude Code (whose file only its own runs write).
func TestConfigMergeComputerOnlyWithDesktop(t *testing.T) {
	home := t.TempDir()
	cfgMerger(home, nil).MergeAll(nil, nil)
	if got := cfgAll(t, home); len(got) != 0 {
		t.Fatalf("files written without the desktop: %v", slices.Sorted(maps.Keys(got)))
	}
	m, _ := cfgDesktopMerger(t, home)
	m.MergeAll(nil, nil)
	got := cfgAll(t, home)
	for _, c := range cfgComputerCases {
		if c.p == agentwire.ProviderClaude {
			if f, ok := got[c.file]; ok {
				t.Errorf("MergeAll wrote %s:\n%s", c.file, f)
			}
			continue
		}
		if got[c.file] != c.want {
			t.Errorf("%s:\n%s\nwant:\n%s", c.file, got[c.file], c.want)
		}
	}
}
