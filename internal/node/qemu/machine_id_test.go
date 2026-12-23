package qemu

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const machineIDTest = "0123456789abcdef0123456789abcdef"

func TestValidMachineID(t *testing.T) {
	tests := []struct {
		name string
		id   string
		want bool
	}{
		{"valid", machineIDTest, true},
		{"all f", strings.Repeat("f", 32), true},
		{"one nonzero", strings.Repeat("0", 31) + "1", true},
		{"empty", "", false},
		{"31 chars", machineIDTest[:31], false},
		{"33 chars", machineIDTest + "a", false},
		{"uppercase", strings.ToUpper(machineIDTest), false},
		{"non hex", strings.Repeat("g", 32), false},
		{"all zeros", strings.Repeat("0", 32), false},
		{"dashes", "01234567-89ab-cdef-0123-456789abcdef", false},
		{"space", machineIDTest[:31] + " ", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ValidMachineID(tt.id); got != tt.want {
				t.Errorf("ValidMachineID(%q) = %v, want %v", tt.id, got, tt.want)
			}
		})
	}
}

// TestMachineIDKernelArgs: systemd.machine_id= is on the kernel command line
// of every launch form exactly when a machine id is set, whatever else the
// command line carries.
func TestMachineIDKernelArgs(t *testing.T) {
	forms := []struct {
		name   string
		render func(Config) ([]string, error)
		jailed bool
	}{
		{"Args", Config.Args, false},
		{"JailedArgs", Config.JailedArgs, true},
	}
	variants := []struct {
		name   string
		mutate func(*Config)
	}{
		{"plain", func(*Config) {}},
		{"hostname", func(c *Config) { c.Hostname = "sandbox-1.example" }},
		{"tap", func(c *Config) { c.Network = testNetwork(t) }},
		{"lazy", func(c *Config) {
			c.Network = testNetwork(t)
			c.BasePath = filepath.Join(filepath.Dir(c.DiskPath), "image", "root.qcow2")
			c.Lazy = &LazyBacking{SocketPath: filepath.Join(c.WorkDir, "lazy.sock"), ReconnectSeconds: 30}
		}},
	}
	for _, f := range forms {
		for _, v := range variants {
			for _, id := range []string{"", machineIDTest} {
				t.Run(f.name+"/"+v.name+"/id="+id, func(t *testing.T) {
					cfg := testConfig(t)
					if f.jailed || v.name != "plain" {
						cfg.Network = testNetwork(t)
					}
					v.mutate(&cfg)
					cfg.MachineID = id
					argv, err := f.render(cfg)
					if err != nil {
						t.Fatalf("%s: %v", f.name, err)
					}
					i := slices.Index(argv, "-append")
					if i < 0 || i+1 >= len(argv) {
						t.Fatalf("argv has no -append: %q", argv)
					}
					got := argv[i+1]
					if id == "" {
						if strings.Contains(got, "machine_id") {
							t.Errorf("no machine id set, but the command line has one: %q", got)
						}
						return
					}
					if n := strings.Count(got, "systemd.machine_id="); n != 1 || !strings.HasSuffix(got, " systemd.machine_id="+id) {
						t.Errorf("append = %q, want one systemd.machine_id=%s at the end", got, id)
					}
					if cfg.Hostname != "" && !strings.Contains(got, " systemd.hostname="+cfg.Hostname+" ") {
						t.Errorf("append = %q lost the hostname", got)
					}
				})
			}
		}
	}
}

// TestValidateMachineID: Config.Validate refuses a malformed id before it can
// reach a kernel command line, without echoing it.
func TestValidateMachineID(t *testing.T) {
	for _, id := range []string{"x", strings.Repeat("0", 32), strings.ToUpper(machineIDTest), machineIDTest + " systemd.unit=evil"} {
		cfg := testConfig(t)
		cfg.MachineID = id
		err := cfg.Validate()
		if err == nil {
			t.Errorf("Validate accepted machine id %q", id)
			continue
		}
		if strings.Contains(err.Error(), id) {
			t.Errorf("Validate error quotes the machine id: %v", err)
		}
	}
	cfg := testConfig(t)
	cfg.MachineID = machineIDTest
	if err := cfg.Validate(); err != nil {
		t.Errorf("Validate refused a good machine id: %v", err)
	}
}
