package environments

import (
	"fmt"
	"maps"
	"strings"
)

// Variables returns the variables a sandbox gets from c: the parsed dotenv text
// when [Config.Effective] passes the secrets, none otherwise. The text was
// validated when it was stored, so an error means it was not stored by this
// package's rules; it names no content.
func (c Config) Variables() (map[string]string, error) {
	if !c.Effective().Secrets {
		return map[string]string{}, nil
	}
	vars, err := Parse(c.EnvContents)
	if err != nil {
		return nil, invalid("envContents", "does not parse")
	}
	return vars, nil
}

// MergeVariables puts the per-sandbox variables over those of the environment
// and checks the result against the limits of the node contract. Both parts are
// valid alone, but together they can be too many or too large: that is a
// *[ValidationError] on the field "env".
func MergeVariables(environment, sandbox map[string]string) (map[string]string, error) {
	out := make(map[string]string, len(environment)+len(sandbox))
	maps.Copy(out, environment)
	maps.Copy(out, sandbox)
	if len(out) > MaxVariables {
		return nil, invalid("env", fmt.Sprintf("more than %d variables together with the environment's", MaxVariables))
	}
	total := 0
	for name, value := range out {
		if strings.IndexByte(value, 0) >= 0 {
			return nil, &ValidationError{Field: "env", Variable: name, Rule: "value contains NUL"}
		}
		n := len(name) + len(value)
		if n > MaxVariableBytes {
			return nil, &ValidationError{Field: "env", Variable: name, Rule: fmt.Sprintf("name and value larger than %d bytes", MaxVariableBytes)}
		}
		total += n
	}
	if total > MaxVariablesBytes {
		return nil, invalid("env", "variables larger than 1 MiB together with the environment's")
	}
	return out, nil
}
