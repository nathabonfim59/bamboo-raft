// Package agentcatalog is the catalog of agent harnesses and their models: for
// each harness the models it offers, the reasoning efforts each accepts, which
// have the fast and ultrafast tiers, and the harness's default model.
//
// The server embeds a starting catalog ([Default]); an operator file replaces
// it ([Load], flag -agents.catalog-file). A catalog is built once, checked, and
// shared read-only: nothing in it changes after construction, and what its
// methods return is a copy.
//
// The catalog informs two things only: GET /provider-models, and the fast and
// ultrafast checks of a prompt and of the agent settings. A model id that is
// not in it is still forwarded to its harness.
package agentcatalog

import (
	_ "embed"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// Limits of a catalog file.
const (
	// MaxFileBytes is the largest catalog file read.
	MaxFileBytes = 1 << 20
	maxModels    = 512
	maxLabelLen  = 256
)

// Efforts lists the reasoning efforts a model entry may name, weakest first.
func Efforts() []string { return []string{"none", "low", "medium", "high", "xhigh", "max"} }

// Model is one model of a harness.
type Model struct {
	// ID is what a prompt's model field carries.
	ID string `json:"id"`
	// Name is the label people read.
	Name string `json:"name"`
	// ReasoningEfforts are the efforts the model accepts; empty when it has
	// no such setting.
	ReasoningEfforts []string `json:"reasoningEfforts"`
	// FastMode and UltrafastMode say whether the model has the tier.
	FastMode      bool `json:"fastMode"`
	UltrafastMode bool `json:"ultrafastMode"`
}

// Provider is one harness's entry.
type Provider struct {
	// Provider is the harness's canonical name.
	Provider agentwire.Provider `json:"provider"`
	// DefaultModel is the id of the model the harness uses when a prompt
	// names none: a model of Models, or empty when the catalog does not know
	// which one the harness runs.
	DefaultModel string `json:"defaultModel"`
	// Sources says where the ids of Models were taken from, for the people
	// who maintain the file; nothing reads it.
	Sources []string `json:"sources,omitempty"`
	Models  []Model  `json:"models"`
}

// file is the JSON form of a catalog file. Description is free text for the
// people who maintain the file; nothing reads it.
type file struct {
	Description string     `json:"description,omitzero"`
	Providers   []Provider `json:"providers"`
}

// Catalog is a checked catalog. The zero value is empty and valid.
type Catalog struct {
	providers []Provider
}

//go:embed catalog.json
var embedded []byte

// Default returns the catalog embedded in the server. It panics when the
// embedded file is invalid, which a test rules out.
var Default = sync.OnceValue(func() *Catalog {
	c, err := Parse(embedded)
	if err != nil {
		panic("agentcatalog: the embedded catalog is invalid: " + err.Error())
	}
	return c
})

// Load reads and checks the catalog file at path. The error names the file and
// the first rule the content breaks; it never quotes the content.
func Load(path string) (*Catalog, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("agentcatalog: %w", err)
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("agentcatalog: %s: %w", path, err)
	}
	if !st.Mode().IsRegular() {
		return nil, fmt.Errorf("agentcatalog: %s: not a regular file", path)
	}
	if st.Size() > MaxFileBytes {
		return nil, fmt.Errorf("agentcatalog: %s: over %d bytes", path, MaxFileBytes)
	}
	raw, err := io.ReadAll(io.LimitReader(f, MaxFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("agentcatalog: %s: %w", path, err)
	}
	if len(raw) > MaxFileBytes {
		return nil, fmt.Errorf("agentcatalog: %s: over %d bytes", path, MaxFileBytes)
	}
	c, err := Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, nil
}

// Parse reads and checks a catalog document. Unknown members are refused.
func Parse(data []byte) (*Catalog, error) {
	var f file
	if err := json.Unmarshal(data, &f, json.RejectUnknownMembers(true)); err != nil {
		return nil, errors.New("agentcatalog: not a catalog document (JSON of the documented shape)")
	}
	c := &Catalog{providers: f.Providers}
	if err := c.check(); err != nil {
		return nil, fmt.Errorf("agentcatalog: %w", err)
	}
	for i := range c.providers {
		p := &c.providers[i]
		if p.Models == nil {
			p.Models = []Model{}
		}
		for j := range p.Models {
			if p.Models[j].ReasoningEfforts == nil {
				p.Models[j].ReasoningEfforts = []string{}
			}
		}
	}
	return c, nil
}

func labelOK(s string) bool {
	return s != "" && len(s) <= maxLabelLen && utf8.ValidString(s) && strings.IndexFunc(s, unicode.IsControl) < 0
}

func (c *Catalog) check() error {
	seen := map[agentwire.Provider]bool{}
	for _, p := range c.providers {
		if !p.Provider.Valid() {
			return errors.New("a provider entry names a harness that is not canonical (aliases are not allowed in the file)")
		}
		if seen[p.Provider] {
			return fmt.Errorf("provider %s is listed twice", p.Provider)
		}
		seen[p.Provider] = true
		if len(p.Models) > maxModels {
			return fmt.Errorf("provider %s lists more than %d models", p.Provider, maxModels)
		}
		ids := map[string]bool{}
		for _, m := range p.Models {
			if !labelOK(m.ID) || !labelOK(m.Name) {
				return fmt.Errorf("provider %s: a model id or name is empty, too long, not UTF-8 or has control characters", p.Provider)
			}
			if ids[m.ID] {
				return fmt.Errorf("provider %s: model %s is listed twice", p.Provider, m.ID)
			}
			ids[m.ID] = true
			efforts := map[string]bool{}
			for _, e := range m.ReasoningEfforts {
				if !slices.Contains(Efforts(), e) {
					return fmt.Errorf("provider %s: model %s: reasoning effort is not one of none, low, medium, high, xhigh, max", p.Provider, m.ID)
				}
				if efforts[e] {
					return fmt.Errorf("provider %s: model %s: a reasoning effort is listed twice", p.Provider, m.ID)
				}
				efforts[e] = true
			}
		}
		if p.DefaultModel != "" && !ids[p.DefaultModel] {
			return fmt.Errorf("provider %s: defaultModel is not one of its models", p.Provider)
		}
	}
	return nil
}

// Providers returns a copy of every entry, in file order.
func (c *Catalog) Providers() []Provider {
	out := make([]Provider, len(c.providers))
	for i, p := range c.providers {
		p.Models = slices.Clone(p.Models)
		for j := range p.Models {
			p.Models[j].ReasoningEfforts = slices.Clone(p.Models[j].ReasoningEfforts)
		}
		out[i] = p
	}
	return out
}

// Model returns the entry of model id under provider.
func (c *Catalog) Model(provider agentwire.Provider, id string) (Model, bool) {
	for _, p := range c.providers {
		if p.Provider != provider {
			continue
		}
		for _, m := range p.Models {
			if m.ID == id {
				m.ReasoningEfforts = slices.Clone(m.ReasoningEfforts)
				return m, true
			}
		}
	}
	return Model{}, false
}

// Tier is a speed tier a model may have.
type Tier int

// The tiers a catalog entry has a flag for.
const (
	TierFast Tier = iota
	TierUltrafast
)

func (t Tier) of(m Model) bool {
	if t == TierUltrafast {
		return m.UltrafastMode
	}
	return m.FastMode
}

// Supports reports whether model id of provider has the tier. A model the
// catalog does not list has none.
func (c *Catalog) Supports(provider agentwire.Provider, id string, t Tier) bool {
	m, ok := c.Model(provider, id)
	return ok && t.of(m)
}

// SupportsAny reports whether any harness lists a model id with the tier.
func (c *Catalog) SupportsAny(id string, t Tier) bool {
	for _, p := range c.providers {
		for _, m := range p.Models {
			if m.ID == id && t.of(m) {
				return true
			}
		}
	}
	return false
}

// WithTier lists the ids of the models of provider that have the tier, in
// catalog order.
func (c *Catalog) WithTier(provider agentwire.Provider, t Tier) []string {
	var out []string
	for _, p := range c.providers {
		if p.Provider != provider {
			continue
		}
		for _, m := range p.Models {
			if t.of(m) {
				out = append(out, m.ID)
			}
		}
	}
	return out
}

// AnyWithTier lists, sorted and without repeats, the ids of all models of any
// harness that have the tier.
func (c *Catalog) AnyWithTier(t Tier) []string {
	var out []string
	for _, p := range c.providers {
		for _, m := range p.Models {
			if t.of(m) {
				out = append(out, m.ID)
			}
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// aliases are the other names of a harness the v1 API accepts on input, as
// agentwire.ParseProvider does.
var aliases = map[agentwire.Provider][]string{
	agentwire.ProviderClaude:      {"claude-code"},
	agentwire.ProviderPrimeAgent:  {"prime"},
	agentwire.ProviderKimi:        {"kimi-code"},
	agentwire.ProviderAntigravity: {"agy"},
}

// Aliases returns the names besides the canonical one that name p on input.
func Aliases(p agentwire.Provider) []string { return slices.Clone(aliases[p]) }

// activityNames maps the canonical harness names that differ to the name
// GET /agents/activity shows. A harness not listed shows its canonical name.
var activityNames = map[agentwire.Provider]string{
	agentwire.ProviderClaude: "claude-code",
}

// ActivityName is the name of harness p in GET /agents/activity (the v1
// API's field names Claude Code claude-code, while PromptResponse.provider and
// Conversation.lastHarness say claude).
func ActivityName(p agentwire.Provider) string {
	if n, ok := activityNames[p]; ok {
		return n
	}
	return string(p)
}

// DefaultModel returns the id of provider's default model; empty when the
// catalog has no entry for it or does not know which model the harness runs
// by default.
func (c *Catalog) DefaultModel(provider agentwire.Provider) string {
	for _, p := range c.providers {
		if p.Provider == provider {
			return p.DefaultModel
		}
	}
	return ""
}
