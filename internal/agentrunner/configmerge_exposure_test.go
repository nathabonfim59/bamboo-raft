package agentrunner

import (
	"encoding/json/v2"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// The exposure tests: harnesses that hide an MCP server's tools from the
// model unless the server is configured to declare them get our computer
// entry in that form. No harness runs (the M5 e2e stage checks what each
// pinned harness offers the model).

// cfgExposureEntry is the computer entry of a JSON file, decoded.
func cfgExposureEntry(t *testing.T, home, file string, path ...string) map[string]any {
	t.Helper()
	var doc any
	if err := json.Unmarshal([]byte(cfgFile(t, home, file)), &doc); err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	for _, k := range path {
		obj, ok := doc.(map[string]any)
		if !ok {
			t.Fatalf("%s: no object at %q", file, k)
		}
		doc = obj[k]
	}
	entry, ok := doc.(map[string]any)
	if !ok {
		t.Fatalf("%s: no computer entry: %v", file, doc)
	}
	return entry
}

// TestConfigMergeComputerPiDirect: pi's entry has exposure "direct". pi's
// default exposure, codemode, keeps the tools out of the model's request
// (the model was offered read, bash, edit, write and codemode only).
func TestConfigMergeComputerPiDirect(t *testing.T) {
	home := t.TempDir()
	m, _ := cfgDesktopMerger(t, home)
	m.Merge(agentwire.ProviderPi, nil)
	e := cfgExposureEntry(t, home, ".pi/agent/mcp.json", "mcpServers", "computer")
	if e["exposure"] != "direct" {
		t.Fatalf("pi's computer entry: exposure = %v, want direct: %v", e["exposure"], e)
	}
	if e["command"] != ComputerCommand {
		t.Fatalf("pi's computer entry runs %v", e["command"])
	}
}

// TestConfigMergeComputerOpenCodeDirect: opencode's entry has codemode
// false. opencode's default, Code Mode, keeps the tools out of the model's
// request (the model was offered the built-in tools and execute only).
func TestConfigMergeComputerOpenCodeDirect(t *testing.T) {
	home := t.TempDir()
	m, _ := cfgDesktopMerger(t, home)
	m.Merge(agentwire.ProviderOpenCode, nil)
	e := cfgExposureEntry(t, home, ".config/opencode/opencode.json", "mcp", "computer")
	if e["codemode"] != false {
		t.Fatalf("opencode's computer entry: codemode = %v, want false: %v", e["codemode"], e)
	}
	if e["type"] != "local" || e["enabled"] != true {
		t.Fatalf("opencode's computer entry: %v", e)
	}
}

// cfgExposureUpgradeCase is a JSON harness whose computer entry changed: old
// is the entry an earlier merge wrote.
type cfgExposureUpgradeCase struct {
	name string
	p    agentwire.Provider
	file string
	path []string
	old  string
	want string // the file after the merge, from old
}

var cfgExposureUpgradeCases = []cfgExposureUpgradeCase{
	{
		name: "pi", p: agentwire.ProviderPi, file: ".pi/agent/mcp.json",
		path: []string{"mcpServers", "computer"}, old: cfgStdioJSON,
		want: cfgJSONFile("mcpServers", cfgPiMCP),
	},
	{
		name: "opencode", p: agentwire.ProviderOpenCode, file: ".config/opencode/opencode.json",
		path: []string{"mcp", "computer"}, old: cfgOpenCodeOldMCP,
		want: cfgJSONFile("mcp", cfgOpenCodeMCP),
	},
}

// cfgPutState records val as what the merge wrote at path in file.
func cfgPutState(t *testing.T, home, file string, path []string, val string) {
	t.Helper()
	key := strings.Join(path, pathSep)
	data, err := json.Marshal(mergeState{Files: map[string]map[string]string{file: {key: val}}})
	if err != nil {
		t.Fatal(err)
	}
	cfgPut(t, home, configStateFile, string(data))
}

// TestConfigMergeComputerExposureUpgrade: an entry an earlier merge wrote,
// in the form from before the exposure setting, is ours and becomes the new
// one; the same entry written by the user (no record of ours) stays.
func TestConfigMergeComputerExposureUpgrade(t *testing.T) {
	for _, c := range cfgExposureUpgradeCases {
		t.Run(c.name+"/ours", func(t *testing.T) {
			home := t.TempDir()
			cfgPut(t, home, c.file, cfgJSONFile(c.path[0], c.old))
			cfgPutState(t, home, c.file, c.path, c.old)
			m, _ := cfgDesktopMerger(t, home)
			m.Merge(c.p, nil)
			if got := cfgFile(t, home, c.file); got != c.want {
				t.Fatalf("our old entry was not upgraded:\n%s\nwant:\n%s", got, c.want)
			}
		})
		t.Run(c.name+"/user", func(t *testing.T) {
			home := t.TempDir()
			user := cfgJSONFile(c.path[0], c.old)
			cfgPut(t, home, c.file, user)
			m, _ := cfgDesktopMerger(t, home)
			m.Merge(c.p, nil)
			if got := cfgFile(t, home, c.file); got != user {
				t.Fatalf("the user's entry changed:\n%s\nwant:\n%s", got, user)
			}
		})
	}
}
