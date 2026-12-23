package db_test

// Delivery of AI credentials (credential_delivery.go): what the plan of a start
// holds for each environment and credential mix, the re-delivery each change of
// a profile queues. They need BBRAFT_TEST_DATABASE_URL and skip without it. Every helper carries the credDelivery prefix.

import (
	"bytes"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// credDeliveryNames are every variable a profile can deliver in these tests.
var credDeliveryNames = []string{
	"ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL", "ANTHROPIC_AUTH_TOKEN", "OPENAI_API_KEY", "OPENROUTER_API_KEY",
	"DEEPSEEK_API_KEY", "MOONSHOT_API_KEY", "MISTRAL_API_KEY", "ACME_TOKEN", "ACME_TOKEN_BASE_URL",
}

// credDeliveryEnv makes an environment of own named name whose config fn
// changes, and returns its version.
func credDeliveryEnv(t *testing.T, s *db.Store, own uuid.UUID, name string, fn func(*environments.Config)) db.EnvironmentVersion {
	t.Helper()
	env, err := s.CreateEnvironment(t.Context(), own, name)
	if err != nil {
		t.Fatalf("create environment %s: %v", name, err)
	}
	v, err := s.ChangeEnvironment(t.Context(), own, env.ID, func(c *environments.Config) error {
		c.EnvContents = "# " + name + "\n"
		if fn != nil {
			fn(c)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("change environment %s: %v", name, err)
	}
	return v
}

// credDeliveryStart creates a sandbox of p.Owner, puts its environment in force
// and moves it to ready; it returns the plan of that start.
func credDeliveryStart(t *testing.T, f startFixture, p db.CreateSandboxParams) (db.EnvironmentPlan, db.Sandbox) {
	t.Helper()
	sbx, claim := f.provisioning(t, p)
	return f.apply(t, sbx, claim)
}

// credDeliveryKey sets a key of a profile.
func credDeliveryKey(t *testing.T, s *db.Store, own uuid.UUID, profile, credential, value string) {
	t.Helper()
	if _, err := s.SetCredentialKey(t.Context(), own, profile, credential, value, false); err != nil {
		t.Fatalf("set %s on %s: %v", credential, profile, err)
	}
}

// credDeliveryWant fails unless the plan holds exactly want among
// credDeliveryNames (a name not in want must be absent).
func credDeliveryWant(t *testing.T, env map[string]string, want map[string]string) {
	t.Helper()
	for _, n := range credDeliveryNames {
		got, has := env[n]
		w, should := want[n]
		if has != should || got != w {
			// Names only: the values are test keys, but the rule is the rule.
			t.Errorf("%s: present %v, want present %v (equal %v)", n, has, should, got == w)
		}
	}
}

func TestCredentialDeliveryComposition(t *testing.T) {
	f := startSetup(t)
	const (
		ant = "sk-ant-cred-delivery-0001"
		oai = "sk-oai-cred-delivery-0002"
		or  = "sk-or-cred-delivery-0003"
	)
	cases := []struct {
		name  string
		keys  map[string]string
		cfg   func(*environments.Config)
		own   map[string]string
		noEnv bool
		want  map[string]string
	}{
		{name: "keys under their names",
			keys: map[string]string{"anthropic-api-key": ant, "openai-api-key": oai},
			want: map[string]string{"ANTHROPIC_API_KEY": ant, "OPENAI_API_KEY": oai}},
		{name: "openrouter routes claude",
			keys: map[string]string{"openrouter-api-key": or},
			want: map[string]string{"OPENROUTER_API_KEY": or, "ANTHROPIC_BASE_URL": "https://openrouter.ai/api", "ANTHROPIC_AUTH_TOKEN": or}},
		{name: "passAgentsCredentials false",
			keys: map[string]string{"openai-api-key": oai},
			cfg:  func(c *environments.Config) { c.PassAgentsCredentials = false },
			want: map[string]string{}},
		{name: "safe for third parties",
			keys: map[string]string{"openai-api-key": oai},
			cfg:  func(c *environments.Config) { c.SafeForThirdParties = true },
			want: map[string]string{}},
		{name: "noEnv",
			keys: map[string]string{"openai-api-key": oai}, noEnv: true,
			want: map[string]string{}},
		{name: "the environment variable wins",
			keys: map[string]string{"openai-api-key": oai},
			cfg:  func(c *environments.Config) { c.EnvContents += "OPENAI_API_KEY=env-own\n" },
			want: map[string]string{"OPENAI_API_KEY": "env-own"}},
		{name: "the sandbox variable wins",
			keys: map[string]string{"openai-api-key": oai}, own: map[string]string{"OPENAI_API_KEY": "sandbox-own"},
			want: map[string]string{"OPENAI_API_KEY": "sandbox-own"}},
		{name: "an own base URL keeps the delivered key",
			keys: map[string]string{"openai-api-key": oai},
			cfg:  func(c *environments.Config) { c.EnvContents += "OPENAI_BASE_URL=http://127.0.0.1:18080/v1\n" },
			want: map[string]string{"OPENAI_API_KEY": oai}},
		{name: "an own sign in token withholds the anthropic group",
			keys: map[string]string{"anthropic-api-key": ant, "openai-api-key": oai},
			own:  map[string]string{"CLAUDE_CODE_OAUTH_TOKEN": "own-token"},
			want: map[string]string{"OPENAI_API_KEY": oai}},
		{name: "an own anthropic base URL withholds the route",
			keys: map[string]string{"openrouter-api-key": or},
			cfg:  func(c *environments.Config) { c.EnvContents += "ANTHROPIC_BASE_URL=http://127.0.0.1:18080/anthropic\n" },
			want: map[string]string{"OPENROUTER_API_KEY": or, "ANTHROPIC_BASE_URL": "http://127.0.0.1:18080/anthropic"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			own := owner(t, f.s)
			for id, v := range tc.keys {
				credDeliveryKey(t, f.s, own, "default", id, v)
			}
			credDeliveryEnv(t, f.s, own, "cred", tc.cfg)
			choice := db.EnvironmentChoice{Name: "cred"}
			if tc.noEnv {
				choice = db.EnvironmentChoice{NoEnv: true}
			}
			plan, _ := credDeliveryStart(t, f, db.CreateSandboxParams{Owner: own, Environment: choice, Env: tc.own})
			credDeliveryWant(t, plan.Env, tc.want)
			if plan.CredentialsWithheld {
				t.Error("credentials withheld")
			}
		})
	}

	t.Run("a named profile not the default", func(t *testing.T) {
		own := owner(t, f.s)
		credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-default-0000001")
		work, err := f.s.CreateCredentialProfile(t.Context(), own, "work", "")
		if err != nil {
			t.Fatal(err)
		}
		credDeliveryKey(t, f.s, own, "work", "openai-api-key", "sk-work-000000002")
		credDeliveryEnv(t, f.s, own, "cred", func(c *environments.Config) { c.CredentialProfileID = work.ID })
		plan, _ := credDeliveryStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
		credDeliveryWant(t, plan.Env, map[string]string{"OPENAI_API_KEY": "sk-work-000000002"})
	})

	t.Run("only the active account", func(t *testing.T) {
		own := owner(t, f.s)
		credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-first-00000001")
		if _, _, err := f.s.AddCredentialAccount(t.Context(), own, "default", "openai-api-key", "sk-second-0000002"); err != nil {
			t.Fatal(err)
		}
		credDeliveryEnv(t, f.s, own, "cred", nil)
		plan, _ := credDeliveryStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
		credDeliveryWant(t, plan.Env, map[string]string{"OPENAI_API_KEY": "sk-first-00000001"})
	})

	t.Run("custom apis", func(t *testing.T) {
		own := owner(t, f.s)
		if _, err := f.s.SetCustomAPI(t.Context(), own, "default", "ACME_TOKEN", "acme-secret-0001", "https://api.acme.example"); err != nil {
			t.Fatal(err)
		}
		credDeliveryEnv(t, f.s, own, "cred", nil)
		plan, _ := credDeliveryStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
		credDeliveryWant(t, plan.Env, map[string]string{"ACME_TOKEN": "acme-secret-0001", "ACME_TOKEN_BASE_URL": "https://api.acme.example"})
	})

	t.Run("credentials that do not fit are withheld", func(t *testing.T) {
		own := owner(t, f.s)
		credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-fits-not-000001")
		// The environment's variables alone are as many as the node contract
		// takes.
		var b strings.Builder
		for i := range environments.MaxVariables {
			fmt.Fprintf(&b, "FILL_%04d=x\n", i)
		}
		credDeliveryEnv(t, f.s, own, "cred", func(c *environments.Config) { c.EnvContents += b.String() })
		plan, _ := credDeliveryStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
		if !plan.CredentialsWithheld {
			t.Fatal("not withheld")
		}
		credDeliveryWant(t, plan.Env, map[string]string{})
	})
}

// TestCredentialDeliveryPlanPrintsNoKey: the plan of a start with a delivered
// key prints and logs counts only.
func TestCredentialDeliveryPlanPrintsNoKey(t *testing.T) {
	f := startSetup(t)
	own := owner(t, f.s)
	const key = "sk-never-printed-0123456789"
	credDeliveryKey(t, f.s, own, "default", "openai-api-key", key)
	credDeliveryEnv(t, f.s, own, "cred", nil)
	plan, _ := credDeliveryStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
	if plan.Env["OPENAI_API_KEY"] != key {
		t.Fatal("the key is not in the plan")
	}
	// Every way the plan can leave the process as text: fmt with each verb,
	// inside a struct and behind a pointer, both slog handlers (alone, in a
	// group and as an attribute of a child logger), JSON, and an error.
	var jsonLog, textLog bytes.Buffer
	for _, h := range []slog.Handler{slog.NewJSONHandler(&jsonLog, nil), slog.NewTextHandler(&textLog, nil)} {
		l := slog.New(h)
		l.Info("plan", "plan", plan, "ptr", &plan)
		l.Info("group", slog.Group("g", "plan", plan))
		l.With("plan", plan).Info("with")
	}
	encoded, err := json.Marshal(plan)
	if err != nil {
		t.Fatalf("encode the plan: %v", err)
	}
	wrapper := struct{ Plan db.EnvironmentPlan }{plan}
	outs := map[string]string{
		"fmt":         fmt.Sprintf("%v %+v %#v %s %q", plan, plan, plan, plan, plan),
		"fmt pointer": fmt.Sprintf("%v %+v %#v", &plan, &plan, &plan),
		"fmt struct":  fmt.Sprintf("%v %+v %#v", wrapper, wrapper, wrapper),
		"String":      plan.String(),
		"slog json":   jsonLog.String(),
		"slog text":   textLog.String(),
		"json":        string(encoded),
		"error":       fmt.Errorf("apply %v: %w", plan, errors.New("x")).Error(),
	}
	for name, out := range outs {
		if strings.Contains(out, key) || strings.Contains(out, "OPENAI_API_KEY") {
			t.Errorf("%s printed a key or a variable name of the plan", name)
		}
		if !strings.Contains(out, "revision") {
			t.Errorf("%s printed nothing of the plan", name)
		}
	}
}

// credDeliveryJobs counts the queued credentials jobs of a sandbox.
func credDeliveryJobs(t *testing.T, s *db.Store, sandboxID string) int {
	t.Helper()
	var n int
	if err := s.Pool().QueryRow(t.Context(), `
		SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = $2 AND state = 'queued'
		  AND (payload->>'Credentials')::boolean IS TRUE`, sandboxID, db.JobEnvironment).Scan(&n); err != nil {
		t.Fatalf("count credential jobs: %v", err)
	}
	return n
}

// credDeliveryClear drops every credentials job.
func credDeliveryClear(t *testing.T, s *db.Store) {
	t.Helper()
	genExec(t, s, `DELETE FROM jobs WHERE kind = 'sandbox.environment' AND (payload->>'Credentials')::boolean IS TRUE`)
}

// credDeliveryRevision reads a sandbox's environment revision.
func credDeliveryRevision(t *testing.T, s *db.Store, own uuid.UUID, id string) int64 {
	t.Helper()
	sbx, err := s.Sandbox(t.Context(), own, id)
	if err != nil {
		t.Fatalf("read sandbox: %v", err)
	}
	return sbx.EnvironmentRevision
}

func TestCredentialRedelivery(t *testing.T) {
	f := startSetup(t)
	own := owner(t, f.s)
	work, err := f.s.CreateCredentialProfile(t.Context(), own, "work", "")
	if err != nil {
		t.Fatal(err)
	}
	credDeliveryEnv(t, f.s, own, "cred", nil)
	credDeliveryEnv(t, f.s, own, "off", func(c *environments.Config) { c.PassAgentsCredentials = false })
	credDeliveryEnv(t, f.s, own, "safe", func(c *environments.Config) { c.SafeForThirdParties = true })
	credDeliveryEnv(t, f.s, own, "other", func(c *environments.Config) { c.CredentialProfileID = work.ID })
	ready := func(choice db.EnvironmentChoice) string {
		_, sbx := credDeliveryStart(t, f, db.CreateSandboxParams{Owner: own, Environment: choice})
		return sbx.ID
	}
	live := ready(db.EnvironmentChoice{Name: "cred"})
	noEnv := ready(db.EnvironmentChoice{NoEnv: true})
	off := ready(db.EnvironmentChoice{Name: "off"})
	safe := ready(db.EnvironmentChoice{Name: "safe"})
	other := ready(db.EnvironmentChoice{Name: "other"})
	_, stopping := credDeliveryStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
	stopped := f.stopped(t, stopping)
	if stopped.State != db.StateArchived || stopped.EnvDelivery != db.EnvDeliveryApplied {
		t.Fatalf("the stopped fixture is %s with delivery %s", stopped.State, stopped.EnvDelivery)
	}
	all := []string{live, noEnv, off, safe, other}

	var first, second uuid.UUID
	steps := []struct {
		name    string
		do      func(t *testing.T)
		want    []string // the sandboxes with a queued credentials job
		bumpsUp bool     // the stopped sandbox's revision moved
	}{
		{"set a key", func(t *testing.T) { credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-k1-000000000001") },
			[]string{live}, true},
		{"add an account that is not active", func(t *testing.T) {
			_, accts, err := f.s.AddCredentialAccount(t.Context(), own, "default", "openai-api-key", "sk-k2-000000000002")
			if err != nil || len(accts) != 2 {
				t.Fatalf("add: %d %v", len(accts), err)
			}
			for _, a := range accts {
				if a.Active {
					first = a.ID
				} else {
					second = a.ID
				}
			}
		}, nil, false},
		{"switch the account", func(t *testing.T) {
			if _, _, err := f.s.SwitchCredentialAccount(t.Context(), own, "default", "openai-api-key", second); err != nil {
				t.Fatal(err)
			}
		}, []string{live}, true},
		{"switch to the active one", func(t *testing.T) {
			if _, _, err := f.s.SwitchCredentialAccount(t.Context(), own, "default", "openai-api-key", second); err != nil {
				t.Fatal(err)
			}
		}, nil, false},
		{"delete an account that is not active", func(t *testing.T) {
			if _, _, err := f.s.DeleteCredentialAccount(t.Context(), own, "default", "openai-api-key", first); err != nil {
				t.Fatal(err)
			}
		}, nil, false},
		{"set a custom api", func(t *testing.T) {
			if _, err := f.s.SetCustomAPI(t.Context(), own, "default", "ACME_TOKEN", "acme-1", "https://api.acme.example"); err != nil {
				t.Fatal(err)
			}
		}, []string{live}, true},
		{"delete the custom api", func(t *testing.T) {
			if _, err := f.s.DeleteCustomAPI(t.Context(), own, "default", "ACME_TOKEN"); err != nil {
				t.Fatal(err)
			}
		}, []string{live}, true},
		{"delete the active (last) account", func(t *testing.T) {
			if _, _, err := f.s.DeleteCredentialAccount(t.Context(), own, "default", "openai-api-key", second); err != nil {
				t.Fatal(err)
			}
		}, []string{live}, true},
		{"add the first account", func(t *testing.T) {
			if _, _, err := f.s.AddCredentialAccount(t.Context(), own, "default", "openai-api-key", "sk-k3-000000000003"); err != nil {
				t.Fatal(err)
			}
		}, []string{live}, true},
		{"delete the key", func(t *testing.T) {
			if _, err := f.s.DeleteCredentialKey(t.Context(), own, "default", "openai-api-key"); err != nil {
				t.Fatal(err)
			}
		}, []string{live}, true},
		{"delete a key that is not there", func(t *testing.T) {
			if _, err := f.s.DeleteCredentialKey(t.Context(), own, "default", "openai-api-key"); err != nil {
				t.Fatal(err)
			}
		}, nil, false},
		{"a key of the named profile", func(t *testing.T) { credDeliveryKey(t, f.s, own, "work", "openai-api-key", "sk-w1-000000000004") },
			[]string{other}, false},
		{"make the named profile the default", func(t *testing.T) {
			if _, err := f.s.UpdateCredentialProfile(t.Context(), own, "work", nil, true); err != nil {
				t.Fatal(err)
			}
		}, []string{live, other}, true},
		{"another account's change", func(t *testing.T) {
			credDeliveryKey(t, f.s, owner(t, f.s), "default", "openai-api-key", "sk-stranger-000005")
		}, nil, false},
	}
	for _, st := range steps {
		t.Run(st.name, func(t *testing.T) {
			before := credDeliveryRevision(t, f.s, own, stopped.ID)
			st.do(t)
			for _, id := range all {
				want := 0
				if slices.Contains(st.want, id) {
					want = 1
				}
				if got := credDeliveryJobs(t, f.s, id); got != want {
					t.Errorf("sandbox %s: %d queued credentials jobs, want %d", id, got, want)
				}
			}
			if got := credDeliveryJobs(t, f.s, stopped.ID); got != 0 {
				t.Errorf("the stopped sandbox has %d jobs", got)
			}
			moved := credDeliveryRevision(t, f.s, own, stopped.ID) > before
			if moved != st.bumpsUp {
				t.Errorf("the stopped sandbox's revision moved %v, want %v", moved, st.bumpsUp)
			}
			credDeliveryClear(t, f.s)
		})
	}

	t.Run("one queued job per sandbox; a running one does not count", func(t *testing.T) {
		credDeliveryKey(t, f.s, own, "work", "openai-api-key", "sk-w2-000000000006")
		credDeliveryKey(t, f.s, own, "work", "openai-api-key", "sk-w3-000000000007")
		if got := credDeliveryJobs(t, f.s, live); got != 1 {
			t.Fatalf("%d queued jobs after two changes, want 1", got)
		}
		genExec(t, f.s, `UPDATE jobs SET state = 'running' WHERE sandbox_id = $1 AND kind = 'sandbox.environment'`, live)
		credDeliveryKey(t, f.s, own, "work", "openai-api-key", "sk-w4-000000000008")
		if got := credDeliveryJobs(t, f.s, live); got != 1 {
			t.Fatalf("%d queued jobs next to a running one, want 1", got)
		}
		var payload string
		if err := f.s.Pool().QueryRow(t.Context(), `SELECT payload::text FROM jobs WHERE sandbox_id = $1 AND state = 'queued'
			AND kind = 'sandbox.environment'`, live).Scan(&payload); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(payload, "sk-") || !strings.Contains(payload, `"Credentials": true`) && !strings.Contains(payload, `"Credentials":true`) {
			t.Fatalf("payload %s", payload)
		}
		credDeliveryClear(t, f.s)
	})

	t.Run("an account with no room left queues nothing", func(t *testing.T) {
		genExec(t, f.s, `INSERT INTO jobs (id, kind, owner_id, sandbox_id, payload, max_attempts)
			SELECT gen_random_uuid(), 'sandbox.environment', $1, $2, '{}'::jsonb, 1
			FROM generate_series(1, $3::int)`, own, off, db.MaxLiveEnvironmentJobs)
		credDeliveryKey(t, f.s, own, "work", "openai-api-key", "sk-w5-000000000009")
		if got := credDeliveryJobs(t, f.s, live); got != 0 {
			t.Fatalf("%d jobs over the room", got)
		}
		genExec(t, f.s, `DELETE FROM jobs WHERE sandbox_id = $1 AND kind = 'sandbox.environment'`, off)
	})
}
