package environments_test

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// mergeVars returns n variables named prefix0..n-1 with the value.
func mergeVars(prefix string, n int, value string) map[string]string {
	out := make(map[string]string, n)
	for i := range n {
		out[fmt.Sprintf("%s%d", prefix, i)] = value
	}
	return out
}

func TestMergeVariablesPrecedence(t *testing.T) {
	env := map[string]string{"A": "env", "B": "env"}
	got, err := environments.MergeVariables(env, map[string]string{"B": "sandbox", "C": "sandbox"})
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]string{"A": "env", "B": "sandbox", "C": "sandbox"}; !maps.Equal(got, want) {
		t.Fatalf("merged %v, want %v", got, want)
	}
	if env["B"] != "env" {
		t.Fatal("the merge changed its input")
	}
}

// TestMergeVariablesLimits: exactly at each limit is accepted and one over is
// refused, although each part is valid alone.
func TestMergeVariablesLimits(t *testing.T) {
	const total = environments.MaxVariablesBytes
	// Eight variables of 128 KiB - 2 bytes fill all but 16 bytes of 1 MiB.
	big := map[string]string{}
	for i := range 8 {
		name := fmt.Sprintf("V%d", i)
		big[name] = strings.Repeat("x", environments.MaxVariableBytes-len(name))
	}
	rest := total - 8*environments.MaxVariableBytes
	cases := []struct {
		name             string
		environment, own map[string]string
		ok               bool
	}{
		{"count at the limit", mergeVars("E", environments.MaxVariables-1, "v"), map[string]string{"X": "v"}, true},
		{"count one over", mergeVars("E", environments.MaxVariables, "v"), map[string]string{"X": "v"}, false},
		{"count at the limit, one overridden", mergeVars("E", environments.MaxVariables, "v"), map[string]string{"E0": "w"}, true},
		{"total at the limit", big, map[string]string{"R": strings.Repeat("r", rest-1)}, true},
		{"total one over", big, map[string]string{"R": strings.Repeat("r", rest)}, false},
		{"one variable at the limit", nil, map[string]string{"L": strings.Repeat("l", environments.MaxVariableBytes-1)}, true},
		{"one variable one over", nil, map[string]string{"L": strings.Repeat("l", environments.MaxVariableBytes)}, false},
		{"NUL", nil, map[string]string{"N": "a\x00b"}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := environments.MergeVariables(tc.environment, tc.own)
			if tc.ok {
				if err != nil {
					t.Fatalf("refused: %v", err)
				}
				return
			}
			ve, ok := errors.AsType[*environments.ValidationError](err)
			if !ok || ve.Field != "env" {
				t.Fatalf("got %v, want a ValidationError on env", err)
			}
			for _, part := range []string{"xxxx", "rrrr", "llll"} {
				if strings.Contains(err.Error(), part) {
					t.Fatalf("the error holds a value")
				}
			}
		})
	}
}

func TestConfigVariables(t *testing.T) {
	cfg := environments.NewConfig()
	cfg.EnvContents = "A=1\n"
	if got, err := cfg.Variables(); err != nil || !maps.Equal(got, map[string]string{"A": "1"}) {
		t.Fatalf("variables %v, %v", got, err)
	}
	for name, change := range map[string]func(*environments.Config){
		"secrets not passed":     func(c *environments.Config) { c.PassSecrets = false },
		"safe for third parties": func(c *environments.Config) { c.SafeForThirdParties = true },
	} {
		t.Run(name, func(t *testing.T) {
			c := cfg
			change(&c)
			if got, err := c.Variables(); err != nil || len(got) != 0 {
				t.Fatalf("variables %v, %v, want none", got, err)
			}
		})
	}
}
