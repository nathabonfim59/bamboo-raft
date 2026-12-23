package environments_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// vars returns the text of n variables V0..V(n-1) with the value "x".
func vars(n int) string {
	var b strings.Builder
	for i := range n {
		fmt.Fprintf(&b, "V%d=x\n", i)
	}
	return b.String()
}

func files(n int) []environments.SecretFile {
	out := make([]environments.SecretFile, n)
	for i := range out {
		out[i] = environments.SecretFile{Path: fmt.Sprintf("dir/f%d", i), Contents: "x"}
	}
	return out
}

func repos(n int) []environments.Repository {
	out := make([]environments.Repository, n)
	for i := range out {
		out[i] = environments.Repository{RepositoryID: uuid.NewV7(), BaseBranch: "main"}
	}
	return out
}

// TestValidateConfig: each limit at the edge (accepted) and one past it
// (refused), and the field and rule an error names. No error quotes a value.
func TestValidateConfig(t *testing.T) {
	// text is 8 variables whose lines are 128 KiB each (1 MiB together, every
	// variable within its limit) followed by extra blank lines.
	text := func(extra int) string {
		var b strings.Builder
		for i := range 8 {
			fmt.Fprintf(&b, "V%d=%s\n", i, strings.Repeat("x", 128<<10-4))
		}
		return b.String() + strings.Repeat("\n", extra)
	}
	hugeVar := func(n int) string { return "A=" + strings.Repeat("x", n-len("A")) }

	cases := []struct {
		name     string
		cfg      environments.Config
		field    string // "" means valid
		variable string
		rule     string
	}{
		{"empty", environments.Config{}, "", "", ""},
		{"1024 variables", environments.Config{EnvContents: vars(1024)}, "", "", ""},
		{"1025 variables", environments.Config{EnvContents: vars(1025)}, "envContents", "", "more than 1024 variables"},
		{"duplicates count once", environments.Config{EnvContents: vars(1024) + "V0=y\nV1=y\n"}, "", "", ""},
		{"text of 1 MiB", environments.Config{EnvContents: text(0)}, "", "", ""},
		{"text of 1 MiB + 1", environments.Config{EnvContents: text(1)}, "envContents", "", "larger than 1 MiB"},
		{"a variable of the largest size", environments.Config{EnvContents: hugeVar(environments.MaxVariableBytes)}, "", "", ""},
		{"a variable one byte too large", environments.Config{EnvContents: hugeVar(environments.MaxVariableBytes + 1)}, "envContents", "A", "name and value larger than 131070 bytes"},
		{"a value with NUL", environments.Config{EnvContents: "A=x\x00y\n"}, "envContents", "A", "value contains NUL"},
		{"a NUL in a comment is fine", environments.Config{EnvContents: "# x\x00y\nA=1\n"}, "", "", ""},
		{"text that does not parse", environments.Config{EnvContents: "A=1\nB='" + planted}, "envContents", "", "line 2: unterminated quoted value"},
		{"text that is not UTF-8", environments.Config{EnvContents: "A=\xff\n"}, "envContents", "", "not valid UTF-8"},

		{"128 files", environments.Config{SecretFiles: files(128)}, "", "", ""},
		{"129 files", environments.Config{SecretFiles: files(129)}, "secretFiles", "", "more than 128 files"},
		{"files of 2 MiB", environments.Config{SecretFiles: []environments.SecretFile{
			{Path: "a", Contents: strings.Repeat("x", 1<<20)}, {Path: "b", Contents: strings.Repeat("x", 1<<20)}}}, "", "", ""},
		{"files of 2 MiB + 1", environments.Config{SecretFiles: []environments.SecretFile{
			{Path: "a", Contents: strings.Repeat("x", 1<<20)}, {Path: "b", Contents: strings.Repeat("x", 1<<20+1)}}}, "secretFiles", "", "contents larger than 2 MiB together"},
		{"file contents that are not UTF-8", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a", Contents: "\xff"}}},
			"secretFiles[0].contents", "", "not valid UTF-8"},
		{"empty path", environments.Config{SecretFiles: []environments.SecretFile{{Path: ""}}}, "secretFiles[0].path", "", "empty"},
		{"path of 1024", environments.Config{SecretFiles: []environments.SecretFile{{Path: strings.Repeat("a/", 511) + "aa"}}}, "", "", ""},
		{"name of 255", environments.Config{SecretFiles: []environments.SecretFile{{Path: "d/" + strings.Repeat("a", 255)}}}, "", "", ""},
		{"name of 256", environments.Config{SecretFiles: []environments.SecretFile{{Path: strings.Repeat("a", 256) + "/f"}}}, "secretFiles[0].path", "", "has a name longer than 255 bytes"},
		{"path of 1025", environments.Config{SecretFiles: []environments.SecretFile{{Path: strings.Repeat("a", 1025)}}}, "secretFiles[0].path", "", "longer than 1024 bytes"},
		{"path with NUL", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a\x00b"}}}, "secretFiles[0].path", "", "contains NUL"},
		{"path is the home", environments.Config{SecretFiles: []environments.SecretFile{{Path: "."}}}, "secretFiles[0].path", "", "names /home/user itself"},
		{"path that cleans to the home", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a/.."}}}, "secretFiles[0].path", "", "names /home/user itself"},
		{"absolute path", environments.Config{SecretFiles: []environments.SecretFile{{Path: "/etc/x"}}}, "secretFiles[0].path", "", "is absolute; paths are relative to /home/user"},
		{"path that leaves", environments.Config{SecretFiles: []environments.SecretFile{{Path: "../x"}}}, "secretFiles[0].path", "", "leaves /home/user"},
		{"path that leaves after a directory", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a/../../x"}}}, "secretFiles[0].path", "", "leaves /home/user"},
		{"path that goes up and stays", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a/../b"}}}, "", "", ""},
		{"the same path twice after cleaning", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a/b"}, {Path: "c"}, {Path: "a/./b"}}},
			"secretFiles[2].path", "", "same file as secretFiles[0] after cleaning"},
		{"a file inside an earlier file", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a"}, {Path: "a/b"}}},
			"secretFiles[1].path", "", "inside secretFiles[0], which is a file"},
		{"a file that is a parent of an earlier file", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a/b"}, {Path: "a"}}},
			"secretFiles[1].path", "", "parent of secretFiles[0]; a file cannot be a directory"},
		{"a deeper file inside an earlier file", environments.Config{SecretFiles: []environments.SecretFile{{Path: "x"}, {Path: "a/b"}, {Path: "a/./b/c/d"}}},
			"secretFiles[2].path", "", "inside secretFiles[1], which is a file"},
		{"a parent of a deeper earlier file", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a/b/c/d"}, {Path: "a/b"}}},
			"secretFiles[1].path", "", "parent of secretFiles[0]; a file cannot be a directory"},
		{"siblings with a common prefix", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a"}, {Path: "ab/c"}, {Path: "a.b"}}}, "", "", ""},
		{"files in one directory", environments.Config{SecretFiles: []environments.SecretFile{{Path: "a/b"}, {Path: "a/c"}, {Path: "a/d/e"}, {Path: "a/d/f"}}}, "", "", ""},

		{"20 repositories", environments.Config{Repositories: repos(20)}, "", "", ""},
		{"21 repositories", environments.Config{Repositories: repos(21)}, "repositories", "", "more than 20 repositories"},
		{"no repository id", environments.Config{Repositories: []environments.Repository{{BaseBranch: "main"}}}, "repositories[0].repositoryId", "", "empty"},
		{"a script of 64 KiB", environments.Config{Repositories: []environments.Repository{{RepositoryID: uuid.NewV7(), BaseBranch: "main", SetupScript: strings.Repeat("x", 64<<10)}}}, "", "", ""},
		{"a script of 64 KiB + 1", environments.Config{Repositories: []environments.Repository{{RepositoryID: uuid.NewV7(), BaseBranch: "main", SetupScript: strings.Repeat("x", 64<<10+1)}}},
			"repositories[0].setupScript", "", "larger than 64 KiB"},
		{"a script with NUL", environments.Config{Repositories: []environments.Repository{{RepositoryID: uuid.NewV7(), BaseBranch: "main", SetupScript: "a\x00b"}}},
			"repositories[0].setupScript", "", "not valid UTF-8 text without NUL"},
		{"an empty branch (Normalize fills it in)", environments.Config{Repositories: []environments.Repository{{RepositoryID: uuid.NewV7()}}},
			"repositories[0].baseBranch", "", "empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := environments.ValidateConfig(tc.cfg)
			if tc.field == "" {
				if err != nil {
					t.Fatalf("ValidateConfig: %v", err)
				}
				return
			}
			ve, ok := errors.AsType[*environments.ValidationError](err)
			if !ok {
				t.Fatalf("ValidateConfig = %v, want a *ValidationError", err)
			}
			if ve.Field != tc.field || ve.Variable != tc.variable || ve.Rule != tc.rule {
				t.Fatalf("ValidateConfig = field %q variable %q rule %q, want %q %q %q", ve.Field, ve.Variable, ve.Rule, tc.field, tc.variable, tc.rule)
			}
			if strings.Contains(err.Error(), planted) || strings.Contains(err.Error(), "xxxx") {
				t.Fatalf("the error quotes contents: %.200s", err)
			}
		})
	}
}

// TestValidateConfigDuplicateRepository covers "none twice" with the index of the first.
func TestValidateConfigDuplicateRepository(t *testing.T) {
	r := repos(3)
	r[2].RepositoryID = r[0].RepositoryID
	err := environments.ValidateConfig(environments.Config{Repositories: r})
	ve, ok := errors.AsType[*environments.ValidationError](err)
	if !ok || ve.Field != "repositories[2].repositoryId" || ve.Rule != "same repository as repositories[0]" {
		t.Fatalf("ValidateConfig = %v", err)
	}
}

// TestValidateConfigPassFlagsDoNotMatter: a config that withholds its contents is
// still checked, so that turning the flags on later cannot make a start fail.
func TestValidateConfigPassFlagsDoNotMatter(t *testing.T) {
	err := environments.ValidateConfig(environments.Config{SafeForThirdParties: true, EnvContents: "A='x"})
	if err == nil {
		t.Fatal("a config with a bad text and safeForThirdParties passed")
	}
}

func TestBranchRule(t *testing.T) {
	good := []string{"main", "dev", "feature/x", "release-1.2", "a.b", "v1.0.0", "ünï", "a@b", "@a", "x/y/z", "HEAD", "a-b_c", strings.Repeat("a", 255)}
	for _, name := range good {
		if rule := environments.BranchRule(name); rule != "" {
			t.Errorf("BranchRule(%q) = %q, want it accepted", name, rule)
		}
	}
	bad := []string{
		"", "-x", "--upload-pack=x", "-", "@", "a..b", "a@{b", "a//b", "/a", "a/", "a.", ".a", "a/.b", "a.lock", "a/b.lock/c",
		"a b", "a~b", "a^b", "a:b", "a?b", "a*b", "a[b", `a\b`, "a\tb", "a\x00b", "a\x7fb", "a\nb", "\xff", strings.Repeat("a", 256),
	}
	for _, name := range bad {
		if rule := environments.BranchRule(name); rule == "" {
			t.Errorf("BranchRule(%q) accepted it", name)
		}
	}
}

func TestValidateName(t *testing.T) {
	for _, name := range []string{"base", "a", "Customer-Demos_1.x", strings.Repeat("a", 64), ".", "-"} {
		if err := environments.ValidateName(name); err != nil {
			t.Errorf("ValidateName(%q) = %v, want it accepted", name, err)
		}
	}
	for _, name := range []string{"", strings.Repeat("a", 65), "a b", "a/b", "ä", "a\n", "a$", "x\x00"} {
		ve, ok := errors.AsType[*environments.ValidationError](environments.ValidateName(name))
		if !ok || ve.Field != "name" {
			t.Errorf("ValidateName(%q) = %v, want a refusal of the field name", name, ve)
		}
	}
}

func TestSecretPathRule(t *testing.T) {
	// The node accepts these and refuses those (internal/nodefake checkSecretPath).
	for _, p := range []string{".config/x.json", "a", "a/b/c", "a/./b", "a/../b", ".ssh/id_rsa", "with space", "a/b/"} {
		if rule := environments.SecretPathRule(p); rule != "" {
			t.Errorf("SecretPathRule(%q) = %q", p, rule)
		}
	}
	for _, p := range []string{"", ".", "./", "..", "../a", "/a", "//a", "a\x00", "\xff"} {
		if rule := environments.SecretPathRule(p); rule == "" {
			t.Errorf("SecretPathRule(%q) accepted it", p)
		}
	}
}
