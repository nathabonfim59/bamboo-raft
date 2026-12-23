package jailer

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// TestEraseLeftovers: the temporary records of the id go, those of other ids
// and longer names stay; a record, a jail or a cgroup of the id refuses the
// call and keeps everything.
func TestEraseLeftovers(t *testing.T) {
	const id, other = "bx_2345678a", "bx_2345678b"
	plant := func(t *testing.T, env *jailerEnv) []string {
		t.Helper()
		names := []string{id + ".json.tmp-00ff", id + ".json.tmp-0aff", other + ".json.tmp-00ff", id + "c.json.tmp-00ff"}
		for _, name := range names {
			if err := os.WriteFile(filepath.Join(env.cfg.StateDir, recordsDir, name), []byte(id), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		return names
	}
	exists := func(t *testing.T, env *jailerEnv, name string) bool {
		t.Helper()
		_, err := os.Lstat(filepath.Join(env.cfg.StateDir, recordsDir, name))
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		return err == nil
	}
	t.Run("removes", func(t *testing.T) {
		env := newJailerEnv(t)
		m := env.open(t)
		defer m.Close()
		names := plant(t, env)
		if err := m.EraseLeftovers(t.Context(), id); err != nil {
			t.Fatal(err)
		}
		for i, name := range names {
			if got, want := exists(t, env, name), i >= 2; got != want {
				t.Errorf("%s exists = %t, want %t", name, got, want)
			}
		}
		if exists, err := m.CgroupExists(id); err != nil || exists {
			t.Fatalf("CgroupExists = %t, %v", exists, err)
		}
	})
	for _, refuse := range []string{"record", "jail", "cgroup"} {
		t.Run("refuses with a "+refuse, func(t *testing.T) {
			env := newJailerEnv(t)
			m := env.open(t)
			defer m.Close()
			names := plant(t, env)
			switch refuse {
			case "record":
				m.mu.Lock()
				m.initMaps()
				m.records[id] = Record{SandboxID: id, Attempt: jailerAttempt()}
				m.mu.Unlock()
			case "jail":
				if err := os.Mkdir(filepath.Join(env.cfg.StateDir, jailsDir, id), 0o700); err != nil {
					t.Fatal(err)
				}
			case "cgroup":
				env.cgroups.mu.Lock()
				env.cgroups.groups[id] = &jailerFakeGroup{}
				env.cgroups.mu.Unlock()
				if exists, err := m.CgroupExists(id); err != nil || !exists {
					t.Fatalf("CgroupExists = %t, %v; want true", exists, err)
				}
			}
			if err := m.EraseLeftovers(t.Context(), id); err == nil {
				t.Fatal("EraseLeftovers succeeded")
			}
			for _, name := range names {
				if !exists(t, env, name) {
					t.Errorf("%s was removed by a refused call", name)
				}
			}
		})
	}
	t.Run("invalid id", func(t *testing.T) {
		env := newJailerEnv(t)
		m := env.open(t)
		defer m.Close()
		if err := m.EraseLeftovers(t.Context(), "../x"); err == nil || ids.ValidSandbox("../x") {
			t.Fatal("an invalid id was accepted")
		}
	})
}
