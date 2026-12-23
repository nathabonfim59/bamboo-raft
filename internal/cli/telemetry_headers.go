package cli

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/telemetry"
)

// maxTelemetryHeaderFileBytes bounds one header file: the most headers of the
// most characters, with their names and separators.
const maxTelemetryHeaderFileBytes = telemetry.MaxHeaders * (telemetry.MaxHeaderName + telemetry.MaxHeaderValue + 8)

// telemetryHeaders reads the headers of a destination from the files, which hold
// `Name: value` lines, and from the prompt for each name in prompts. A value is
// never taken from a flag. Every refusal is a usage error that names a header or
// a line number and never repeats a value or a line.
func (r *secretReader) telemetryHeaders(ctx context.Context, files, prompts []string) (map[string]string, error) {
	headers := map[string]string{}
	add := func(name, value string) error {
		lower := strings.ToLower(name)
		if _, dup := headers[lower]; dup {
			return &UsageError{Err: fmt.Errorf("header %s is given twice", escapeControl(cutRunes(lower, 40), false))}
		}
		headers[lower] = value
		return nil
	}
	for _, path := range files {
		data, err := r.readText(ctx, "--header-file", path, maxTelemetryHeaderFileBytes)
		if err != nil {
			return nil, err
		}
		if bytes.IndexByte(data, 0) >= 0 {
			return nil, &UsageError{Err: errors.New("--header-file: the contents hold a NUL byte")}
		}
		for n, line := range strings.Split(string(data), "\n") {
			line = strings.TrimSuffix(line, "\r")
			if strings.TrimSpace(line) == "" || strings.HasPrefix(strings.TrimSpace(line), "#") {
				continue
			}
			name, value, ok := strings.Cut(line, ":")
			name = strings.TrimSpace(name)
			if !ok || name == "" {
				return nil, &UsageError{Err: fmt.Errorf("--header-file: line %d is not `Name: value`", n+1)}
			}
			value = strings.TrimPrefix(strings.TrimPrefix(value, " "), "\t")
			if err := add(name, value); err != nil {
				return nil, err
			}
		}
	}
	for _, name := range prompts {
		if _, err := telemetry.ValidateHeaders(map[string]string{name: "x"}); err != nil {
			return nil, &UsageError{Err: fmt.Errorf("--header: %w", err)}
		}
		value, err := r.prompt(ctx, "value of header "+strings.ToLower(name), "--header-file", telemetry.MaxHeaderValue)
		if err != nil {
			return nil, err
		}
		if err := add(name, value); err != nil {
			return nil, err
		}
	}
	checked, err := telemetry.ValidateHeaders(headers)
	if err != nil {
		return nil, &UsageError{Err: err}
	}
	out := make(map[string]string, len(checked))
	for _, h := range checked {
		out[h.Name] = h.Value
	}
	return out, nil
}
