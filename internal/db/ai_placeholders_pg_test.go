package db_test

// Placeholders of the AI credentials proxy (ai_placeholders.go): what a
// sandbox in proxy mode gets, the lookup, the boot rules and the revocations.
// They need BBRAFT_TEST_DATABASE_URL and skip without it. Every helper carries
// the aiPh prefix.

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// aiPhGuest is the proxy's URL in these tests (a documentation address).
const aiPhGuest = "http://192.0.2.1:7710"

// aiPhKey is a placeholder key of the tests.
func aiPhKey(b byte) []byte { return bytes.Repeat([]byte{b}, credprofiles.PlaceholderKeySize) }

// aiPhSetup is the start fixture with proxy mode configured.
func aiPhSetup(t *testing.T) startFixture {
	t.Helper()
	f := startSetup(t)
	f.s.SetAIProxy(aiPhGuest, aiPhKey(1))
	return f
}

// aiPhProxyOn turns the owner's proxy switch on.
func aiPhProxyOn(t *testing.T, s *db.Store, own uuid.UUID) {
	t.Helper()
	genExec(t, s, `INSERT INTO ai_proxy_settings (owner_id, enabled, enabled_at) VALUES ($1, true, now())
		ON CONFLICT (owner_id) DO UPDATE SET enabled = true`, own)
}

// aiPhStart creates a sandbox and starts it as the lifecycle does a disk boot:
// BeginAIBoot, then the environment, then ready.
func aiPhStart(t *testing.T, f startFixture, p db.CreateSandboxParams) (db.EnvironmentPlan, db.Sandbox) {
	t.Helper()
	sbx, claim := f.provisioning(t, p)
	if err := f.s.BeginAIBoot(t.Context(), claim, sbx.OwnerID, sbx.ID, sbx.LifecycleGeneration); err != nil {
		t.Fatalf("begin ai boot: %v", err)
	}
	return f.apply(t, sbx, claim)
}

// aiPhEnv is the set in force as a plan within the boot gives it again (the
// variables of a re-apply).
func aiPhEnv(t *testing.T, s *db.Store, sbx db.Sandbox) map[string]string {
	t.Helper()
	env, _, err := s.SetupScriptEnv(t.Context(), sbx.OwnerID, sbx.ID)
	if err != nil {
		t.Fatalf("plan again: %v", err)
	}
	return env
}

// aiPhValid fails unless the placeholder is valid for the credential.
func aiPhValid(t *testing.T, s *db.Store, sbx db.Sandbox, ph, credential string) db.AIPlaceholderGrant {
	t.Helper()
	g, err := s.AIPlaceholder(t.Context(), ph)
	if err != nil {
		t.Fatalf("placeholder of %s: %v, want valid", credential, err)
	}
	if g.SandboxID != sbx.ID || g.Owner != sbx.OwnerID || g.Credential != credential {
		t.Fatalf("placeholder of %s stands for %s %s", credential, g.SandboxID, g.Credential)
	}
	return g
}

// aiPhGone fails unless the placeholder is not valid.
func aiPhGone(t *testing.T, s *db.Store, ph, why string) {
	t.Helper()
	if _, err := s.AIPlaceholder(t.Context(), ph); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("%s: lookup %v, want not found", why, err)
	}
}

// aiPhNonces reads the nonces of a sandbox's rows of one credential, oldest
// first.
func aiPhNonces(t *testing.T, s *db.Store, sandboxID, credential string) [][]byte {
	t.Helper()
	rows, err := s.Pool().Query(t.Context(), `SELECT nonce FROM ai_placeholders WHERE sandbox_id = $1 AND credential = $2
		ORDER BY created_at, boot`, sandboxID, credential)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out [][]byte
	for rows.Next() {
		var n []byte
		if err := rows.Scan(&n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	return out
}

// aiPhNoKey fails when any name or value of env holds one of the keys.
func aiPhNoKey(t *testing.T, env map[string]string, keys ...string) {
	t.Helper()
	for name, value := range env {
		for _, k := range keys {
			if strings.Contains(value, k) || strings.Contains(name, k) {
				t.Errorf("%s holds a real key", name)
			}
		}
	}
}

func TestAIPlaceholderDelivery(t *testing.T) {
	f := aiPhSetup(t)
	const (
		ant  = "sk-ant-aiph-real-0001"
		oai  = "sk-oai-aiph-real-0002"
		or   = "sk-or-aiph-real-0003"
		acme = "acme-aiph-real-0004"
	)
	planted := []string{ant, oai, or, acme}
	keys := func(t *testing.T, own uuid.UUID) {
		credDeliveryKey(t, f.s, own, "default", "anthropic-api-key", ant)
		credDeliveryKey(t, f.s, own, "default", "openai-api-key", oai)
		credDeliveryKey(t, f.s, own, "default", "openrouter-api-key", or)
		if _, err := f.s.SetCustomAPI(t.Context(), own, "default", "ACME_TOKEN", acme, "https://api.acme.example"); err != nil {
			t.Fatal(err)
		}
	}

	t.Run("proxy on: placeholders and the proxy's URLs", func(t *testing.T) {
		own := owner(t, f.s)
		keys(t, own)
		aiPhProxyOn(t, f.s, own)
		credDeliveryEnv(t, f.s, own, "cred", nil)
		plan, sbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
		aiPhNoKey(t, plan.Env, planted...)
		profile, err := f.s.DefaultCredentialProfile(t.Context(), own)
		if err != nil {
			t.Fatal(err)
		}
		seen := map[string]bool{}
		for name, credential := range map[string]string{
			"ANTHROPIC_API_KEY": "anthropic-api-key", "OPENAI_API_KEY": "openai-api-key",
			"OPENROUTER_API_KEY": "openrouter-api-key", "ACME_TOKEN": "custom:ACME_TOKEN",
		} {
			ph := plan.Env[name]
			if !credprofiles.LooksLikePlaceholder(ph) {
				t.Fatalf("%s is not a placeholder", name)
			}
			if seen[ph] {
				t.Fatalf("%s shares its placeholder", name)
			}
			seen[ph] = true
			if g := aiPhValid(t, f.s, sbx, ph, credential); g.Profile != profile.ID {
				t.Fatalf("%s stands for another profile", name)
			}
		}
		for name, want := range map[string]string{
			"ANTHROPIC_BASE_URL":  aiPhGuest + "/anthropic",
			"OPENAI_BASE_URL":     aiPhGuest + "/openai/v1",
			"OPENROUTER_BASE_URL": aiPhGuest + "/openrouter/api/v1",
			"ACME_TOKEN_BASE_URL": aiPhGuest + "/custom/ACME_TOKEN",
		} {
			if plan.Env[name] != want {
				t.Errorf("%s = %q, want %q", name, plan.Env[name], want)
			}
		}
		if _, ok := plan.Env["ANTHROPIC_AUTH_TOKEN"]; ok {
			t.Error("an anthropic key and a route at once")
		}
	})

	t.Run("proxy off: the keys, and no placeholder", func(t *testing.T) {
		own := owner(t, f.s)
		keys(t, own)
		credDeliveryEnv(t, f.s, own, "cred", nil)
		plan, sbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
		credDeliveryWant(t, plan.Env, map[string]string{
			"ANTHROPIC_API_KEY": ant, "OPENAI_API_KEY": oai, "OPENROUTER_API_KEY": or,
			"ACME_TOKEN": acme, "ACME_TOKEN_BASE_URL": "https://api.acme.example",
		})
		if n := len(aiPhNonces(t, f.s, sbx.ID, "openai-api-key")); n != 0 {
			t.Fatalf("%d placeholder rows in real-key mode", n)
		}
	})

	t.Run("safe for third parties with proxyAiCredentials", func(t *testing.T) {
		own := owner(t, f.s)
		keys(t, own)
		credDeliveryEnv(t, f.s, own, "safe", func(c *environments.Config) {
			c.SafeForThirdParties, c.ProxyAICredentials = true, true
		})
		plan, sbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "safe"}})
		aiPhNoKey(t, plan.Env, planted...)
		aiPhValid(t, f.s, sbx, plan.Env["OPENAI_API_KEY"], "openai-api-key")
		if plan.Env["OPENAI_BASE_URL"] != aiPhGuest+"/openai/v1" {
			t.Fatal("no proxy URL")
		}
	})

	t.Run("safe for third parties alone", func(t *testing.T) {
		own := owner(t, f.s)
		keys(t, own)
		aiPhProxyOn(t, f.s, own)
		credDeliveryEnv(t, f.s, own, "safe", func(c *environments.Config) { c.SafeForThirdParties = true })
		plan, _ := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "safe"}})
		credDeliveryWant(t, plan.Env, map[string]string{})
	})

	t.Run("proxy wanted and the server has it off: nothing, never the keys", func(t *testing.T) {
		own := owner(t, f.s)
		keys(t, own)
		aiPhProxyOn(t, f.s, own)
		credDeliveryEnv(t, f.s, own, "cred", nil)
		f.s.SetAIProxy("", nil)
		defer f.s.SetAIProxy(aiPhGuest, aiPhKey(1))
		plan, sbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
		aiPhNoKey(t, plan.Env, planted...)
		credDeliveryWant(t, plan.Env, map[string]string{})
		if !plan.AIProxyUnavailable {
			t.Fatal("the plan does not say the proxy is off")
		}
		// The user sees why: one event per generation and reason.
		for range 2 {
			if err := f.s.RecordAICredentialsWithheld(t.Context(), own, sbx.ID, sbx.LifecycleGeneration, db.AIWithheldProxyOff); err != nil {
				t.Fatal(err)
			}
		}
		var events int
		if err := f.s.Pool().QueryRow(t.Context(), `SELECT count(*) FROM sandbox_events
			WHERE sandbox_id = $1 AND type = $2 AND data->>'reason' = $3`,
			sbx.ID, db.EventAICredentialsWithheld, db.AIWithheldProxyOff).Scan(&events); err != nil || events != 1 {
			t.Fatalf("%d withheld events (%v), want 1", events, err)
		}
	})

	t.Run("the switch is read at the disk boot", func(t *testing.T) {
		own := owner(t, f.s)
		keys(t, own)
		credDeliveryEnv(t, f.s, own, "cred", nil)
		plan, sbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
		if plan.Env["OPENAI_API_KEY"] != oai {
			t.Fatal("not the key before the switch")
		}
		aiPhProxyOn(t, f.s, own)
		// A re-apply in the same boot keeps its mode.
		if aiPhEnv(t, f.s, sbx)["OPENAI_API_KEY"] != oai {
			t.Fatal("the switch took effect within the boot")
		}
	})
}

func TestAIPlaceholderBoots(t *testing.T) {
	f := aiPhSetup(t)
	own := owner(t, f.s)
	aiPhProxyOn(t, f.s, own)
	credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-oai-boots-000001")
	credDeliveryEnv(t, f.s, own, "cred", nil)
	plan, sbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
	first := plan.Env["OPENAI_API_KEY"]
	aiPhValid(t, f.s, sbx, first, "openai-api-key")

	// Every apply within the boot gives the same value.
	if got := aiPhEnv(t, f.s, sbx)["OPENAI_API_KEY"]; got != first {
		t.Fatal("a re-apply in the boot gave another placeholder")
	}
	// A key change needs no new placeholder: the proxy reads the active
	// account per request.
	credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-oai-boots-000002")
	if got := aiPhEnv(t, f.s, sbx)["OPENAI_API_KEY"]; got != first {
		t.Fatal("a key change gave another placeholder")
	}
	aiPhValid(t, f.s, sbx, first, "openai-api-key")

	// A stop: no write, and the placeholder stops working.
	sbx = f.stopped(t, sbx)
	aiPhGone(t, f.s, first, "stopped")

	// A memory resume is the same boot: the lifecycle never begins a new
	// one, the generation moves and the set is valid again, with the same
	// values.
	genExec(t, f.s, `UPDATE sandboxes SET state = 'ready', lifecycle_generation = lifecycle_generation + 1 WHERE id = $1`, sbx.ID)
	aiPhValid(t, f.s, sbx, first, "openai-api-key")
	if got := aiPhEnv(t, f.s, sbx)["OPENAI_API_KEY"]; got != first {
		t.Fatal("a memory resume gave another placeholder")
	}

	// A disk boot: the resume accepted without memory revokes the set at
	// once, the new boot gets a new one.
	sbx = f.stopped(t, f.reload(t, sbx))
	got, err := f.s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: own, SandboxID: sbx.ID})
	if err != nil {
		t.Fatal(err)
	}
	aiPhGone(t, f.s, first, "a resume without memory accepted")
	claim := startClaim(phase1ClaimKind(t, f.s, startWorker, db.JobResume))
	if err := f.s.BeginAIBoot(t.Context(), claim, own, sbx.ID, got.Sandbox.LifecycleGeneration); err != nil {
		t.Fatal(err)
	}
	plan2, sbx2 := f.apply(t, got.Sandbox, claim)
	second := plan2.Env["OPENAI_API_KEY"]
	if second == first || !credprofiles.LooksLikePlaceholder(second) {
		t.Fatal("a disk boot kept the placeholder")
	}
	aiPhValid(t, f.s, sbx2, second, "openai-api-key")
	aiPhGone(t, f.s, first, "an earlier boot")
	nonces := aiPhNonces(t, f.s, sbx.ID, "openai-api-key")
	if len(nonces) != 2 || bytes.Equal(nonces[0], nonces[1]) {
		t.Fatalf("%d rows; a new boot must have a new nonce", len(nonces))
	}

	// BeginAIBoot once the start is over is refused and changes nothing.
	if err := f.s.BeginAIBoot(t.Context(), claim, own, sbx.ID, got.Sandbox.LifecycleGeneration); err == nil {
		t.Fatal("begin ai boot of a ready sandbox was accepted")
	}
	aiPhValid(t, f.s, sbx2, second, "openai-api-key")

	// A row of an earlier boot that is somehow not revoked is not valid
	// either: the boot is the sandbox's.
	sum := sha256.Sum256([]byte(first))
	genExec(t, f.s, `UPDATE ai_placeholders SET revoked_at = NULL WHERE hash = $1`, sum[:])
	aiPhGone(t, f.s, first, "an earlier boot's row not revoked")
}

func TestAIPlaceholderRevocations(t *testing.T) {
	f := aiPhSetup(t)
	own := owner(t, f.s)
	aiPhProxyOn(t, f.s, own)
	credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-oai-revoke-00001")
	credDeliveryKey(t, f.s, own, "default", "xai-api-key", "xai-revoke-000000002")
	if _, err := f.s.SetCustomAPI(t.Context(), own, "default", "ACME_TOKEN", "acme-revoke-0003", "https://api.acme.example"); err != nil {
		t.Fatal(err)
	}
	credDeliveryEnv(t, f.s, own, "cred", nil)
	plan, sbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
	oai, xai, acme := plan.Env["OPENAI_API_KEY"], plan.Env["XAI_API_KEY"], plan.Env["ACME_TOKEN"]

	t.Run("a key removed", func(t *testing.T) {
		if _, err := f.s.DeleteCredentialKey(t.Context(), own, "default", "openai-api-key"); err != nil {
			t.Fatal(err)
		}
		aiPhGone(t, f.s, oai, "a removed key")
		aiPhValid(t, f.s, sbx, xai, "xai-api-key")
		if _, ok := aiPhEnv(t, f.s, sbx)["OPENAI_API_KEY"]; ok {
			t.Fatal("a removed key is still delivered")
		}
		// Added again: a new placeholder, from a new nonce.
		credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-oai-revoke-00004")
		again := aiPhEnv(t, f.s, sbx)["OPENAI_API_KEY"]
		if again == oai || !credprofiles.LooksLikePlaceholder(again) {
			t.Fatal("a key added again got its old placeholder")
		}
		aiPhValid(t, f.s, sbx, again, "openai-api-key")
		aiPhGone(t, f.s, oai, "the old placeholder of a key added again")
		if n := aiPhNonces(t, f.s, sbx.ID, "openai-api-key"); len(n) != 2 || bytes.Equal(n[0], n[1]) {
			t.Fatal("a key added again reused its nonce")
		}
	})

	t.Run("accounts", func(t *testing.T) {
		_, accts, err := f.s.AddCredentialAccount(t.Context(), own, "default", "xai-api-key", "xai-revoke-000000005")
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := f.s.DeleteCredentialAccount(t.Context(), own, "default", "xai-api-key", accts[0].ID); err != nil {
			t.Fatal(err)
		}
		aiPhValid(t, f.s, sbx, xai, "xai-api-key") // another account is left
		if _, _, err := f.s.DeleteCredentialAccount(t.Context(), own, "default", "xai-api-key", accts[1].ID); err != nil {
			t.Fatal(err)
		}
		aiPhGone(t, f.s, xai, "the last account removed")
	})

	t.Run("a custom api removed", func(t *testing.T) {
		if _, err := f.s.DeleteCustomAPI(t.Context(), own, "default", "ACME_TOKEN"); err != nil {
			t.Fatal(err)
		}
		aiPhGone(t, f.s, acme, "a removed custom api")
	})

	t.Run("blocked", func(t *testing.T) {
		now := aiPhEnv(t, f.s, sbx)["OPENAI_API_KEY"]
		genExec(t, f.s, `UPDATE sandboxes SET ai_blocked = true WHERE id = $1`, sbx.ID)
		g, err := f.s.AIPlaceholder(t.Context(), now)
		if !errors.Is(err, db.ErrAIBlocked) || g.SandboxID != sbx.ID {
			t.Fatalf("blocked: %v %s", err, g.SandboxID)
		}
		genExec(t, f.s, `UPDATE sandboxes SET ai_blocked = false WHERE id = $1`, sbx.ID)
		aiPhValid(t, f.s, sbx, now, "openai-api-key")
	})

	t.Run("a profile deleted", func(t *testing.T) {
		work, err := f.s.CreateCredentialProfile(t.Context(), own, "work", "")
		if err != nil {
			t.Fatal(err)
		}
		credDeliveryKey(t, f.s, own, "work", "mistral-api-key", "mis-revoke-000000006")
		env := credDeliveryEnv(t, f.s, own, "w", func(c *environments.Config) { c.CredentialProfileID = work.ID })
		wplan, wsbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "w"}})
		ph := wplan.Env["MISTRAL_API_KEY"]
		if g := aiPhValid(t, f.s, wsbx, ph, "mistral-api-key"); g.Profile != work.ID {
			t.Fatal("not the named profile")
		}
		// The environment's latest version names the default again; the
		// sandbox stays pinned to the version that names work.
		if _, err := f.s.ChangeEnvironment(t.Context(), own, env.EnvironmentID, func(c *environments.Config) error {
			c.CredentialProfileID = uuid.Nil()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if err := f.s.DeleteCredentialProfile(t.Context(), own, "work"); err != nil {
			t.Fatal(err)
		}
		aiPhGone(t, f.s, ph, "a deleted profile")
	})

	t.Run("malformed and unknown", func(t *testing.T) {
		unknown, err := credprofiles.Placeholder(aiPhKey(1), own, sbx.ID, 99, "openai-api-key", bytes.Repeat([]byte{3}, 16))
		if err != nil {
			t.Fatal(err)
		}
		for _, ph := range []string{"", "sk-oai-revoke-00004", "bbraft_ai_short", unknown} {
			_, err := f.s.AIPlaceholder(t.Context(), ph)
			if !errors.Is(err, db.ErrNotFound) {
				t.Fatalf("lookup: %v", err)
			}
			if ph != "" && strings.Contains(err.Error(), ph) {
				t.Fatal("the error holds the placeholder")
			}
		}
	})

	t.Run("the sandbox deleted", func(t *testing.T) {
		now := aiPhEnv(t, f.s, sbx)["OPENAI_API_KEY"]
		if _, _, err := f.s.AcceptSandboxDeletion(t.Context(), own, sbx.ID, db.DeletionExplicit); err != nil {
			t.Fatal(err)
		}
		aiPhGone(t, f.s, now, "a deleted sandbox")
		left, err := f.s.SandboxRecordsLeft(t.Context(), own, sbx.ID)
		if err != nil {
			t.Fatal(err)
		}
		if left.AIPlaceholders == 0 {
			t.Fatal("the records step does not count the rows it must erase")
		}
		var valid int
		if err := f.s.Pool().QueryRow(t.Context(), `SELECT count(*) FROM ai_placeholders
			WHERE sandbox_id = $1 AND revoked_at IS NULL`, sbx.ID).Scan(&valid); err != nil || valid != 0 {
			t.Fatalf("%d rows not revoked by the delete (%v)", valid, err)
		}
	})
}

// TestAIPlaceholderKeyFile: another placeholder key derives other values from
// the same rows; the plan replaces the rows the new key does not match, and the
// old values stop working.
func TestAIPlaceholderKeyFile(t *testing.T) {
	f := aiPhSetup(t)
	own := owner(t, f.s)
	aiPhProxyOn(t, f.s, own)
	credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-oai-keyfile-0001")
	credDeliveryEnv(t, f.s, own, "cred", nil)
	plan, sbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
	first := plan.Env["OPENAI_API_KEY"]
	f.s.SetAIProxy(aiPhGuest, aiPhKey(2))
	second := aiPhEnv(t, f.s, sbx)["OPENAI_API_KEY"]
	if second == first || !credprofiles.LooksLikePlaceholder(second) {
		t.Fatal("another key derived the same placeholder")
	}
	aiPhValid(t, f.s, sbx, second, "openai-api-key")
	aiPhGone(t, f.s, first, "a placeholder of the old key")
	if got := aiPhEnv(t, f.s, sbx)["OPENAI_API_KEY"]; got != second {
		t.Fatal("the new key's placeholder is not stable")
	}
}

// TestAIPlaceholderNothingStored: no column of a placeholder row, nor the
// sandbox row, holds a placeholder in any form; the row holds its SHA-256.
func TestAIPlaceholderNothingStored(t *testing.T) {
	f := aiPhSetup(t)
	own := owner(t, f.s)
	aiPhProxyOn(t, f.s, own)
	credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-oai-stored-00001")
	credDeliveryKey(t, f.s, own, "default", "openrouter-api-key", "sk-or-stored-000002")
	if _, err := f.s.SetCustomAPI(t.Context(), own, "default", "ACME_TOKEN", "acme-stored-0003", "https://api.acme.example"); err != nil {
		t.Fatal(err)
	}
	credDeliveryEnv(t, f.s, own, "cred", nil)
	plan, sbx := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
	var forms []string // every placeholder as text, its tail, and its raw bytes in hex
	var sums [][]byte
	// OPENROUTER_API_KEY and ANTHROPIC_AUTH_TOKEN (Claude Code's route) hold
	// the same placeholder: one per credential.
	seen := map[string]bool{}
	for _, v := range plan.Env {
		if !credprofiles.LooksLikePlaceholder(v) || seen[v] {
			continue
		}
		seen[v] = true
		tail := strings.TrimPrefix(v, credprofiles.PlaceholderPrefix)
		raw, err := base64.RawURLEncoding.DecodeString(tail)
		if err != nil {
			t.Fatal(err)
		}
		forms = append(forms, v, tail, hex.EncodeToString(raw))
		sum := sha256.Sum256([]byte(v))
		sums = append(sums, sum[:])
	}
	if len(sums) != 3 {
		t.Fatalf("%d placeholders delivered, want 3 (one per credential)", len(sums))
	}
	if plan.Env["ANTHROPIC_AUTH_TOKEN"] != plan.Env["OPENROUTER_API_KEY"] {
		t.Fatal("Claude Code's route has a placeholder of its own")
	}
	rows, err := f.s.Pool().Query(t.Context(), `
		SELECT row_to_json(p)::text, p.hash FROM ai_placeholders p WHERE sandbox_id = $1
		UNION ALL SELECT row_to_json(s)::text, NULL FROM sandboxes s WHERE id = $1`, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var hashes [][]byte
	for rows.Next() {
		var (
			text string
			hash []byte
		)
		if err := rows.Scan(&text, &hash); err != nil {
			t.Fatal(err)
		}
		for _, form := range forms {
			if strings.Contains(strings.ToLower(text), strings.ToLower(form)) {
				t.Fatal("a stored row holds a placeholder")
			}
		}
		if hash != nil {
			hashes = append(hashes, hash)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for _, sum := range sums {
		if !slices.ContainsFunc(hashes, func(h []byte) bool { return bytes.Equal(h, sum) }) {
			t.Fatal("a placeholder's SHA-256 is not stored")
		}
	}
}

// TestAIPlaceholderPlanPrintsNone: a plan with placeholders prints and logs
// counts only.
func TestAIPlaceholderPlanPrintsNone(t *testing.T) {
	f := aiPhSetup(t)
	own := owner(t, f.s)
	aiPhProxyOn(t, f.s, own)
	credDeliveryKey(t, f.s, own, "default", "openai-api-key", "sk-oai-printed-0001")
	credDeliveryEnv(t, f.s, own, "cred", nil)
	plan, _ := aiPhStart(t, f, db.CreateSandboxParams{Owner: own, Environment: db.EnvironmentChoice{Name: "cred"}})
	ph := plan.Env["OPENAI_API_KEY"]
	if !credprofiles.LooksLikePlaceholder(ph) {
		t.Fatal("no placeholder delivered")
	}
	var logs bytes.Buffer
	for _, h := range []slog.Handler{slog.NewJSONHandler(&logs, nil), slog.NewTextHandler(&logs, nil)} {
		slog.New(h).Info("plan", "plan", plan, "ptr", &plan)
	}
	encoded, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	for name, out := range map[string]string{
		"fmt":  fmt.Sprintf("%v %+v %#v %s", plan, plan, plan, &plan),
		"slog": logs.String(),
		"json": string(encoded),
	} {
		if strings.Contains(out, ph) || strings.Contains(out, strings.TrimPrefix(ph, credprofiles.PlaceholderPrefix)) {
			t.Errorf("%s printed a placeholder", name)
		}
	}
	if names := slices.Collect(maps.Keys(plan.Env)); len(names) == 0 {
		t.Fatal("empty plan")
	}
}

// TestSetCustomAPIPrivateNetworks: a custom API on a LAN address is refused
// until SetAllowPrivateCustomAPIs(true) (-aiproxy.allow-private-custom-apis),
// and loopback is refused even then.
func TestSetCustomAPIPrivateNetworks(t *testing.T) {
	f := aiPhSetup(t)
	own := owner(t, f.s)
	const lan = "http://192.168.1.20:11434/v1"
	if _, err := f.s.SetCustomAPI(t.Context(), own, "default", "LAN_TOKEN", "lan-secret-0001", lan); err == nil {
		t.Fatal("a LAN base URL was accepted without the flag")
	}
	f.s.SetAllowPrivateCustomAPIs(true)
	if _, err := f.s.SetCustomAPI(t.Context(), own, "default", "LAN_TOKEN", "lan-secret-0001", lan); err != nil {
		t.Fatalf("a LAN base URL with the flag: %v", err)
	}
	if _, err := f.s.SetCustomAPI(t.Context(), own, "default", "LOOP_TOKEN", "loop-secret-0001", "http://127.0.0.1:11434/v1"); err == nil {
		t.Fatal("a loopback base URL was accepted with the flag")
	}
}

// TestCustomAPIHTTPMigration: migration 00052 lets a custom API's base URL be
// http (https stays valid; the length bound stays), and its Down removes the
// http rows, which the old rule could not hold, and restores the https-only
// check.
func TestCustomAPIHTTPMigration(t *testing.T) {
	f := aiPhSetup(t)
	own := owner(t, f.s)
	f.s.SetAllowPrivateCustomAPIs(true)
	if _, err := f.s.SetCustomAPI(t.Context(), own, "default", "LAN_TOKEN", "lan-secret-0002", "http://10.0.0.5:8080/v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.SetCustomAPI(t.Context(), own, "default", "ACME_TOKEN", "acme-secret-0002", "https://api.acme.example"); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.Pool().Exec(t.Context(), `UPDATE custom_apis SET base_url = 'ftp://x' WHERE name = 'ACME_TOKEN'`); err == nil {
		t.Fatal("a base URL that is neither http nor https was stored")
	}
	if _, err := f.s.Pool().Exec(t.Context(), `UPDATE custom_apis SET base_url = 'http://' || repeat('a', 2050) WHERE name = 'ACME_TOKEN'`); err == nil {
		t.Fatal("a base URL over 2048 characters was stored")
	}
	if _, err := phase1Provider(t, f.s).DownTo(t.Context(), 51); err != nil {
		t.Fatalf("down: %v", err)
	}
	if n := count(t, f.s, `SELECT count(*) FROM custom_apis WHERE base_url LIKE 'http://%'`); n != 0 {
		t.Fatalf("%d http rows survived the down migration", n)
	}
	if n := count(t, f.s, `SELECT count(*) FROM custom_apis`); n != 1 {
		t.Fatalf("%d rows after down, want the https one", n)
	}
	if _, err := f.s.Pool().Exec(t.Context(), `UPDATE custom_apis SET base_url = 'http://10.0.0.5'`); err == nil {
		t.Fatal("the old https-only check is not back")
	}
	if n := count(t, f.s, `SELECT count(*) FROM pg_constraint WHERE conname = 'custom_apis_base_url_check'`); n != 1 {
		t.Fatalf("%d constraints named custom_apis_base_url_check after down, want the old one", n)
	}
	if n := count(t, f.s, `SELECT count(*) FROM pg_constraint WHERE conname = 'custom_apis_base_url_scheme_check'`); n != 0 {
		t.Fatal("the new constraint survived the down migration")
	}
	if err := f.s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	if n := count(t, f.s, `SELECT count(*) FROM pg_constraint WHERE conname IN ('custom_apis_base_url_check', 'custom_apis_base_url_scheme_check')`); n != 1 {
		t.Fatalf("%d base_url constraints after up, want only the scheme one", n)
	}
	if _, err := f.s.Pool().Exec(t.Context(), `UPDATE custom_apis SET base_url = 'http://10.0.0.5'`); err != nil {
		t.Fatalf("http after up again: %v", err)
	}
}
