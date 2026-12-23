package cli

import (
	"encoding/json/v2"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/credprofiles"
)

// Planted values: each is a fake secret that may reach the server only in the
// one request body that carries it, and must never appear in an output of the
// CLI or in an error. Each is a valid key value (one token of printable text),
// at least 12 characters, so that its label shows its last four.
const (
	aiSeedFirst   = "sk-ant-first-0000-aaaa"
	aiSeedSecond  = "sk-ant-second-0000-bbbb"
	aiSeedThird   = "sk-ant-third-0000-aaaa"
	aiSeedOpenAI  = "sk-openai-0000-cccc"
	aiPlantKey    = "AICLI_PLANT_KEY_7f3a91_wxyz"
	aiPlantFile   = "AICLI_PLANT_FILE_c2d845_file"
	aiPlantStdin  = "AICLI_PLANT_STDIN_0e6b17_pipe"
	aiPlantTTY    = "AICLI_PLANT_TTY_4a9d33_term"
	aiPlantAPI    = "AICLI_PLANT_API_81f0c6_cust"
	aiPlantArgv   = "AICLI_PLANT_ARGV_5b27e9_argv"
	aiPlantOldKey = "AICLI_PLANT_OLD_d1a4f8_seed"
)

// aiAllPlants is every planted value.
var aiAllPlants = []string{aiSeedFirst, aiSeedSecond, aiSeedThird, aiSeedOpenAI, aiPlantKey, aiPlantFile, aiPlantStdin, aiPlantTTY, aiPlantAPI, aiPlantArgv, aiPlantOldKey}

// Fixed ids of the fixtures.
const (
	aiTestProfile1 = "0190a7c2-4444-7000-8000-000000000001" // work, not the default
	aiTestProfile2 = "0190a7c2-4444-7000-8000-000000000002" // default
	aiTestAcct1    = "0190a7c2-5555-7000-8000-000000000001"
	aiTestAcct2    = "0190a7c2-5555-7000-8000-000000000002"
	aiTestAcct3    = "0190a7c2-5555-7000-8000-000000000003"
)

// aiCLIAccount is an account the fake holds; the secret never leaves it.
type aiCLIAccount struct {
	id     string
	secret string
	active bool
}

// aiCLIProfile is a profile the fake holds.
type aiCLIProfile struct {
	id        string
	name      string
	isDefault bool
	keys      map[string][]aiCLIAccount
	apis      map[string]string // name -> base URL
}

// aiCLIRequest is one request the fake saw.
type aiCLIRequest struct {
	Method string
	Path   string
	Body   string
}

// aiCLIFake is an in-memory server for the credential profile routes. It records
// every request and never returns a secret value.
type aiCLIFake struct {
	t  *testing.T
	mu sync.Mutex

	reqs     []aiCLIRequest
	profiles []*aiCLIProfile
	next     int
	// inUse names the profiles an environment names.
	inUse map[string]bool
	// failSuffix answers every request whose path ends with it with failStatus.
	failSuffix string
	failStatus int
	failCode   string
}

// newAICLIFake returns a fake with two profiles: work (two Anthropic accounts, the
// first in use) and default (an OpenAI key and a custom API).
func newAICLIFake(t *testing.T) *aiCLIFake {
	t.Helper()
	f := &aiCLIFake{t: t, inUse: map[string]bool{}, next: 10}
	f.profiles = []*aiCLIProfile{
		{id: aiTestProfile1, name: "work", keys: map[string][]aiCLIAccount{
			"anthropic-api-key": {
				{id: aiTestAcct1, secret: aiSeedFirst, active: true},
				{id: aiTestAcct2, secret: aiSeedSecond},
				{id: aiTestAcct3, secret: aiSeedThird},
			},
		}, apis: map[string]string{}},
		{id: aiTestProfile2, name: "main", isDefault: true, keys: map[string][]aiCLIAccount{
			"openai-api-key": {{id: aiTestAcct1, secret: aiSeedOpenAI, active: true}},
		}, apis: map[string]string{"STRIPE_KEY": "https://api.stripe.com/v1"}},
	}
	return f
}

// find returns the profile named or identified by ref.
func (f *aiCLIFake) find(ref string) *aiCLIProfile {
	for _, p := range f.profiles {
		if p.id == ref || p.name == ref {
			return p
		}
	}
	return nil
}

// wire is the answer's shape of one profile: no value.
func (f *aiCLIFake) wire(p *aiCLIProfile) api.CredentialProfileWire {
	out := api.CredentialProfileWire{
		ID: p.id, Name: p.name, IsDefault: p.isDefault, CanManage: true,
		Owner:     api.CredentialProfileOwner{ID: "acct_1", Kind: "personal", Name: "alex"},
		Connected: []string{}, Accounts: map[string][]api.CredentialAccountWire{}, CustomAPIs: []string{},
		CreatedAt: cliTestTime, UpdatedAt: cliTestTime,
	}
	for _, id := range credprofiles.APIKeyIDs() {
		if accounts := p.keys[id]; len(accounts) > 0 {
			out.Connected = append(out.Connected, id)
			out.Accounts[id] = f.accountWires(accounts)
		}
	}
	for name := range p.apis {
		out.CustomAPIs = append(out.CustomAPIs, name)
	}
	slices.Sort(out.CustomAPIs)
	return out
}

func (f *aiCLIFake) accountWires(accounts []aiCLIAccount) []api.CredentialAccountWire {
	out := make([]api.CredentialAccountWire, 0, len(accounts))
	for _, a := range accounts {
		out = append(out, api.CredentialAccountWire{ID: a.id, Label: credprofiles.Label(a.secret), Active: a.active, AddedAt: cliTestTime})
	}
	return out
}

func (f *aiCLIFake) write(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	raw, err := json.Marshal(v)
	if err != nil {
		f.t.Errorf("fake: marshal: %v", err)
		return
	}
	_, _ = w.Write(raw)
}

func (f *aiCLIFake) fail(w http.ResponseWriter, status int, code, message string) {
	f.write(w, status, cliTestErrorEnvelope(status, code, message))
}

func (f *aiCLIFake) profile(w http.ResponseWriter, status int, typ string, p *aiCLIProfile) {
	f.write(w, status, api.CredentialProfileResponse{SuccessBase: api.SuccessBase{OK: true, Type: typ}, Success: true, Profile: f.wire(p)})
}

func (f *aiCLIFake) accounts(w http.ResponseWriter, status int, p *aiCLIProfile, credential string) {
	f.write(w, status, api.CredentialAccountsResponse{
		SuccessBase: api.SuccessBase{OK: true, Type: api.TypeCredentialAccountList},
		Success:     true, ProfileID: p.id, Credential: credential, Accounts: f.accountWires(p.keys[credential]),
	})
}

// requests returns a copy of what the fake saw.
func (f *aiCLIFake) requests() []aiCLIRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reqs)
}

// writes returns the requests that are not reads.
func (f *aiCLIFake) writes() []aiCLIRequest {
	var out []aiCLIRequest
	for _, r := range f.requests() {
		if r.Method != http.MethodGet {
			out = append(out, r)
		}
	}
	return out
}

// only returns the single write the fake saw, or fails.
func (f *aiCLIFake) only(t *testing.T) aiCLIRequest {
	t.Helper()
	got := f.writes()
	if len(got) != 1 {
		t.Fatalf("%d writes, want 1: %v", len(got), got)
	}
	return got[0]
}

// serve is the http.Handler of the fake.
func (f *aiCLIFake) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reqs = append(f.reqs, aiCLIRequest{Method: r.Method, Path: r.URL.EscapedPath(), Body: string(body)})
	if f.failSuffix != "" && strings.HasSuffix(r.URL.Path, f.failSuffix) {
		f.fail(w, f.failStatus, f.failCode, "the request was refused")
		return
	}
	rest, ok := strings.CutPrefix(r.URL.Path, api.PathCredentialProfiles)
	if !ok {
		f.fail(w, 404, "not_found", "no such route")
		return
	}
	var parts []string
	if rest = strings.Trim(rest, "/"); rest != "" {
		parts = strings.Split(rest, "/")
	}
	var req struct {
		Name        *string `json:"name"`
		Org         string  `json:"org"`
		CopyFrom    string  `json:"copyFrom"`
		IsDefault   *bool   `json:"isDefault"`
		Value       string  `json:"value"`
		KeepCurrent bool    `json:"keepCurrent"`
		BaseURL     string  `json:"baseUrl"`
	}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &req); err != nil {
			f.fail(w, 400, "invalid_json", "request body is not valid JSON")
			return
		}
	}
	if len(parts) == 0 {
		f.collection(w, r, req.Name, req.Org, req.CopyFrom)
		return
	}
	p := f.find(parts[0])
	if p == nil {
		f.fail(w, 404, "credential_profile_not_found", "credential profile not found")
		return
	}
	switch {
	case len(parts) == 1:
		f.item(w, r, p, req.Name, req.IsDefault)
	case parts[1] == "keys" && len(parts) == 3:
		f.key(w, r, p, parts[2], req.Value, req.KeepCurrent)
	case parts[1] == "accounts" && len(parts) >= 3:
		f.account(w, r, p, parts[2:], req.Value)
	case parts[1] == "custom-apis" && len(parts) == 3:
		if r.Method == http.MethodDelete {
			delete(p.apis, parts[2])
		} else {
			p.apis[parts[2]] = req.BaseURL
		}
		f.profile(w, 200, api.TypeCredentialProfileUpdated, p)
	default:
		f.fail(w, 404, "not_found", "no such route")
	}
}

func (f *aiCLIFake) collection(w http.ResponseWriter, r *http.Request, name *string, org, copyFrom string) {
	if r.Method == http.MethodGet {
		list := api.CredentialProfileListResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeCredentialProfileList}, Profiles: []api.CredentialProfileWire{}}
		for _, p := range f.profiles {
			list.Profiles = append(list.Profiles, f.wire(p))
		}
		f.write(w, 200, list)
		return
	}
	if org != "" {
		f.fail(w, 403, "not_org_member", "no organization with that id or name that you belong to")
		return
	}
	if name == nil || f.find(*name) != nil {
		f.fail(w, 409, "conflict", "a credential profile with this name already exists")
		return
	}
	created := &aiCLIProfile{id: "0190a7c2-4444-7000-8000-0000000000" + strconv.Itoa(f.next), name: *name, keys: map[string][]aiCLIAccount{}, apis: map[string]string{}}
	f.next++
	if copyFrom != "" {
		src := f.find(copyFrom)
		if src == nil {
			f.fail(w, 404, "credential_profile_not_found", "credential profile not found")
			return
		}
		for id, accounts := range src.keys {
			created.keys[id] = slices.Clone(accounts)
		}
		for n, u := range src.apis {
			created.apis[n] = u
		}
	}
	f.profiles = append(f.profiles, created)
	f.profile(w, 201, api.TypeCredentialProfileCreated, created)
}

func (f *aiCLIFake) item(w http.ResponseWriter, r *http.Request, p *aiCLIProfile, name *string, isDefault *bool) {
	if r.Method == http.MethodDelete {
		switch {
		case p.isDefault:
			f.fail(w, 409, "is_default", "this is the default credential profile")
		case f.inUse[p.name]:
			f.fail(w, 409, "in_use", "an environment names this credential profile")
		default:
			f.profiles = slices.DeleteFunc(f.profiles, func(q *aiCLIProfile) bool { return q == p })
			f.write(w, 200, api.CredentialProfileDeletedResponse{SuccessBase: api.SuccessBase{OK: true, Type: api.TypeCredentialProfileDeleted}, Success: true})
		}
		return
	}
	if name != nil {
		p.name = *name
	}
	if isDefault != nil && *isDefault {
		for _, q := range f.profiles {
			q.isDefault = q == p
		}
	}
	f.profile(w, 200, api.TypeCredentialProfileUpdated, p)
}

func (f *aiCLIFake) key(w http.ResponseWriter, r *http.Request, p *aiCLIProfile, credential, value string, keepCurrent bool) {
	if r.Method == http.MethodDelete {
		delete(p.keys, credential)
		f.profile(w, 200, api.TypeCredentialProfileUpdated, p)
		return
	}
	if credprofiles.KindOf(credential) != credprofiles.KindAPIKey {
		f.fail(w, 400, "not_an_api_key", "this credential is not an API key")
		return
	}
	accounts := p.keys[credential]
	if keepCurrent {
		for i := range accounts {
			accounts[i].active = false
		}
	} else {
		accounts = slices.DeleteFunc(accounts, func(a aiCLIAccount) bool { return a.active })
	}
	p.keys[credential] = append(accounts, aiCLIAccount{id: "0190a7c2-5555-7000-8000-0000000000" + strconv.Itoa(f.next), secret: value, active: true})
	f.next++
	f.profile(w, 200, api.TypeCredentialProfileUpdated, p)
}

func (f *aiCLIFake) account(w http.ResponseWriter, r *http.Request, p *aiCLIProfile, parts []string, value string) {
	credential := parts[0]
	accounts := p.keys[credential]
	switch {
	case len(parts) == 1 && r.Method == http.MethodGet:
		f.accounts(w, 200, p, credential)
	case len(parts) == 1 && r.Method == http.MethodPost:
		if credprofiles.KindOf(credential) != credprofiles.KindAPIKey {
			f.fail(w, 400, "not_an_api_key", "this credential is not an API key")
			return
		}
		p.keys[credential] = append(accounts, aiCLIAccount{id: "0190a7c2-5555-7000-8000-0000000000" + strconv.Itoa(f.next), secret: value, active: len(accounts) == 0})
		f.next++
		f.accounts(w, 201, p, credential)
	case len(parts) >= 2:
		i := slices.IndexFunc(accounts, func(a aiCLIAccount) bool { return a.id == parts[1] })
		if i < 0 {
			f.fail(w, 404, "not_found", "not found")
			return
		}
		if r.Method == http.MethodPut && len(parts) == 3 && parts[2] == "active" {
			for j := range accounts {
				accounts[j].active = j == i
			}
		} else if r.Method == http.MethodDelete && len(parts) == 2 {
			wasActive := accounts[i].active
			accounts = slices.Delete(accounts, i, i+1)
			if wasActive && len(accounts) > 0 {
				accounts[0].active = true
			}
			if len(accounts) == 0 {
				delete(p.keys, credential)
			} else {
				p.keys[credential] = accounts
			}
		} else {
			f.fail(w, 404, "not_found", "no such route")
			return
		}
		f.accounts(w, 200, p, credential)
	default:
		f.fail(w, 404, "not_found", "no such route")
	}
}

// aiCLIEnv builds an App against the fake. tty makes the output text instead of
// JSON; stdin and term may be empty and nil.
func aiCLIEnv(t *testing.T, f *aiCLIFake, tty bool, stdin string, term Terminal) *cliTestEnv {
	t.Helper()
	return cliTestNew(t, f.serve, func(o *Options) {
		o.IsTTY = func(io.Writer) bool { return tty }
		o.Stdin = strings.NewReader(stdin)
		o.Terminal = term
	})
}

// aiNoPlants fails when a planted value is in one of the texts.
func aiNoPlants(t *testing.T, what string, texts ...string) {
	t.Helper()
	for _, text := range texts {
		for _, plant := range aiAllPlants {
			if strings.Contains(text, plant) {
				t.Errorf("planted value %q leaked into %s: %q", plant, what, text)
			}
		}
	}
}

// aiRun runs args and checks that neither output holds a planted value. It
// returns the exit status. The argv holds no planted value either, unless the
// test is about refusing one (aiRunArgv).
func aiRun(t *testing.T, e *cliTestEnv, args ...string) int {
	t.Helper()
	aiNoPlants(t, "the argv the test built", args...)
	return aiRunArgv(t, e, args...)
}

// aiRunArgv is aiRun for a test that puts a planted value on the command line
// to see it refused: the outputs still must not echo it.
func aiRunArgv(t *testing.T, e *cliTestEnv, args ...string) int {
	t.Helper()
	status := e.run(t, args...)
	aiNoPlants(t, "stdout", e.stdout.String())
	aiNoPlants(t, "stderr", e.stderr.String())
	return status
}

// aiWrite writes a file with contents and returns its path.
func aiWrite(t *testing.T, name, contents string) string {
	t.Helper()
	return envCLIWrite(t, name, contents)
}
