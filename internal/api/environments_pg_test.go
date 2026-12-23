package api_test

// The environment routes against PostgreSQL: the scenarios of environments_test.go
// that depend on the database's locks and transactions. They skip without
// BBRAFT_TEST_DATABASE_URL (see internal/db/dbtest).

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/auth"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
)

// envPGHarness opens a database of its own with two accounts.
func envPGHarness(t *testing.T, prefix string) (h envHarness, a, b string) {
	t.Helper()
	store := dbtest.Open(t)
	accA, err := store.EnsureAccount(t.Context(), prefix+"-a")
	if err != nil {
		t.Fatal(err)
	}
	accB, err := store.EnsureAccount(t.Context(), prefix+"-b")
	if err != nil {
		t.Fatal(err)
	}
	h = envHarness{
		api:   envNew(t, store, nil, nil),
		store: store,
		repo: func(owner, fullName string) string {
			r, err := store.UpsertRepository(t.Context(), db.UpsertRepositoryParams{
				Owner: uuid.MustParse(owner), URL: "https://git.example.test/" + fullName})
			if err != nil {
				t.Fatalf("register repository: %v", err)
			}
			return r.ID.String()
		},
		credential: func(owner string) {
			if _, err := store.PutGitCredential(t.Context(), uuid.MustParse(owner), "git.example.test", "user", "fake-token-0123456789"); err != nil {
				t.Fatalf("put git credential: %v", err)
			}
		},
	}
	return h, accA.ID.String(), accB.ID.String()
}

// TestEnvironmentAtomicUpdatePostgres: a PUT with a valid rename and invalid
// contents changes nothing, in the database (one transaction).
func TestEnvironmentAtomicUpdatePostgres(t *testing.T) {
	h, a, _ := envPGHarness(t, "env-atomic")
	envScenarioAtomicUpdate(t, h, a)
}

// TestEnvironmentForeignOwnerPostgres: every operation on another account's
// environment answers as for an unknown id, and nothing changes.
func TestEnvironmentForeignOwnerPostgres(t *testing.T) {
	h, a, b := envPGHarness(t, "env-foreign")
	envScenarioForeignOwner(t, h, a, b)
}

// TestEnvironmentPlantedValuesPostgres: planted values are absent from the log
// and every refusal, present in the owner's answers.
func TestEnvironmentPlantedValuesPostgres(t *testing.T) {
	h, a, _ := envPGHarness(t, "env-planted")
	envScenarioPlantedValues(t, h, a)
}

// TestEnvironmentFlowPostgres runs the whole flow of the documented operations
// once against the database, every answer validated against the document.
func TestEnvironmentFlowPostgres(t *testing.T) {
	h, a, _ := envPGHarness(t, "env-flow")
	repo := h.repo(a, "acme/web")
	h.credential(a)

	base := h.list(t, a)[0]
	if base.Name != "base" || !base.IsDefault || base.LatestVersionNumber != 1 {
		t.Fatalf("base = %+v", base)
	}
	dev := h.create(t, a, "dev")
	p := envPath(dev.ID)
	h.api.call(t, a, "setEnvironmentVar", http.MethodPut, p+"/vars/K", `{"value":"v"}`, http.StatusOK)
	h.api.call(t, a, "setEnvironmentSecretFile", http.MethodPut, p+"/secret-files", `{"path":"f","contents":"c"}`, http.StatusOK)
	h.api.call(t, a, "addEnvironmentRepo", http.MethodPost, p+"/repos", `{"repositoryId":"`+repo+`","baseBranch":"dev"}`, http.StatusOK)
	// The same repository twice is refused; two different ones are taken, and
	// both go through the real RepositoriesByID.
	other := h.repo(a, "acme/api")
	twice := `{"repositories":[{"repositoryId":"` + repo + `"},{"repositoryId":"` + repo + `"}]}`
	envWantCode(t, h.put(t, a, dev.ID, twice, http.StatusBadRequest), "invalid_environment")
	two := `{"repositories":[{"repositoryId":"` + repo + `","baseBranch":"dev"},{"repositoryId":"` + other + `"}]}`
	if got := envDecodeOne(t, h.put(t, a, dev.ID, two, http.StatusOK)); len(got.SelectedRepositories) != 2 {
		t.Fatalf("two repositories: %+v", got.SelectedRepositories)
	}
	h.put(t, a, dev.ID, `{"repositories":[{"repositoryId":"`+repo+`","baseBranch":"dev"}]}`, http.StatusOK)
	got := envByName(t, h.list(t, a), "dev")
	if got.LatestVersionNumber != 6 || len(got.SelectedRepositories) != 1 || got.SelectedRepositories[0].FullName != "acme/web" ||
		got.SelectedRepositories[0].ID != nil || got.SelectedRepositories[0].Description != nil {
		t.Fatalf("dev = %+v", got)
	}
	h.put(t, a, dev.ID, `{"isDefault":true,"name":"main-env"}`, http.StatusOK)
	secrets := envDecodeSecrets(t, h.api.call(t, a, "secrets", http.MethodGet, api.PathSecrets, "", http.StatusOK))
	if secrets.SubenvironmentID != dev.ID || !strings.Contains(secrets.EnvContents, "K=v") {
		t.Fatalf("secrets = %+v", secrets)
	}
	h.api.call(t, a, "selectRepo", http.MethodPost, api.PathSelectRepo, `{"repositoryId":"`+repo+`","baseBranch":"x"}`, http.StatusOK)
	h.api.call(t, a, "deleteEnvironment", http.MethodDelete, envPath(base.ID), "", http.StatusOK)
	envWantCode(t, h.api.call(t, a, "deleteEnvironment", http.MethodDelete, p, "", http.StatusConflict), "is_default")
	// A name freed by a delete can be taken again.
	h.create(t, a, "base")
}

// TestEnvironmentSecretsFollowTheDefaultPostgres: POST /secrets that starts
// while another transaction makes dev the default waits for the account's lock
// and then changes dev, not base. The request is seen waiting (an advisory lock
// that is not granted) before the other transaction commits; no sleep is the
// proof. Written before the fix it never waits for that lock and the test fails
// at the wait.
func TestEnvironmentSecretsFollowTheDefaultPostgres(t *testing.T) {
	h, a, _ := envPGHarness(t, "env-default-race")
	pool := h.store.(*db.Store).Pool()
	base := h.list(t, a)[0]
	dev := h.create(t, a, "dev")

	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.WithoutCancel(t.Context()))
	if _, err := tx.Exec(t.Context(),
		`SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || ':environments:' || $1::text, 0))`, a); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`UPDATE environments SET is_default = false WHERE owner_id = $1 AND is_default`,
	} {
		if _, err := tx.Exec(t.Context(), q, a); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.Exec(t.Context(), `UPDATE environments SET is_default = true WHERE id = $1`, dev.ID); err != nil {
		t.Fatal(err)
	}

	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		request := coreCompatRequest(http.MethodPost, api.PathSecrets, `{"envContents":"MOVED=1\n"}`, a)
		request.Header.Set("Content-Type", "application/json")
		done <- snapshotCompatServe(h.api.mux, request)
	}()

	waiting := func() int {
		var n int
		if err := pool.QueryRow(t.Context(), `
			SELECT count(*) FROM pg_locks
			WHERE locktype = 'advisory' AND NOT granted
			  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	deadline := time.Now().Add(8 * time.Second)
	for waiting() == 0 {
		select {
		case recorder := <-done:
			t.Fatalf("POST /secrets answered %d without waiting for the account's lock", recorder.Code)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("POST /secrets was never seen waiting for the account's lock")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
	recorder := <-done
	if recorder.Code != http.StatusOK {
		t.Fatalf("POST /secrets = %d", recorder.Code)
	}
	if got := envDecodeSecrets(t, recorder); got.SubenvironmentID != dev.ID {
		t.Fatalf("the secrets went to %s, want dev %s", got.SubenvironmentID, dev.ID)
	}
	envs := h.list(t, a)
	if got := envByName(t, envs, "base"); got.ID != base.ID || got.EnvContents != "" || got.LatestVersionNumber != 1 {
		t.Fatalf("base changed: version %d", got.LatestVersionNumber)
	}
	if got := envByName(t, envs, "dev"); !strings.Contains(got.EnvContents, "MOVED=1") || got.LatestVersionNumber != 2 {
		t.Fatalf("dev: version %d", got.LatestVersionNumber)
	}
}

// TestEnvironmentConcurrentVariablePutsPostgres: 20 concurrent PUT .../vars/{key}
// over HTTP make 20 versions, and every variable is there.
func TestEnvironmentConcurrentVariablePutsPostgres(t *testing.T) {
	h, a, _ := envPGHarness(t, "env-concurrent")
	dev := h.create(t, a, "dev")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r = r.WithContext(auth.WithIdentity(r.Context(), auth.Identity{Owner: a}))
		h.api.mux.ServeHTTP(w, r)
	}))
	defer server.Close()

	const n = 20
	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		versions = map[int]bool{}
		failures []string
	)
	for i := range n {
		wg.Go(func() {
			request, err := http.NewRequestWithContext(t.Context(), http.MethodPut,
				fmt.Sprintf("%s%s/vars/VAR_%02d", server.URL, envPath(dev.ID), i), strings.NewReader(fmt.Sprintf(`{"value":"value-%d"}`, i)))
			if err != nil {
				mu.Lock()
				failures = append(failures, err.Error())
				mu.Unlock()
				return
			}
			request.Header.Set("Content-Type", "application/json")
			response, err := http.DefaultClient.Do(request)
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				failures = append(failures, err.Error())
				return
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				failures = append(failures, fmt.Sprintf("status %d", response.StatusCode))
				return
			}
			var out api.EnvironmentChangeResponse
			if raw, err := io.ReadAll(response.Body); err != nil || json.Unmarshal(raw, &out) != nil {
				failures = append(failures, "unreadable answer")
				return
			}
			versions[out.VersionNumber] = true
		})
	}
	wg.Wait()
	if len(failures) > 0 {
		t.Fatalf("failures: %v", failures)
	}
	// Versions 2..21, each once: no write was lost or doubled.
	for number := 2; number <= n+1; number++ {
		if !versions[number] {
			t.Fatalf("no request got version %d: %v", number, versions)
		}
	}
	got := envByName(t, h.list(t, a), "dev")
	if got.LatestVersionNumber != n+1 || len(got.Versions) != n+1 {
		t.Fatalf("latest = %d with %d versions, want %d", got.LatestVersionNumber, len(got.Versions), n+1)
	}
	for i := range n {
		if want := fmt.Sprintf("VAR_%02d=value-%d", i, i); !strings.Contains(got.EnvContents, want) {
			t.Fatalf("variable %d is missing", i)
		}
	}
}
