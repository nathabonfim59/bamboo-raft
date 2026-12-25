package aiproxy

import (
	"slices"
	"sync"
	"time"

	"uuid"
)

// Usage is what one forwarded request counts: who it was for, the model and
// the tokens the provider reported. A count the provider did not report is
// nil, never 0: absent is not zero.
type Usage struct {
	// Time is when the request ended.
	Time time.Time
	// SandboxID, Owner (the sandbox's wallet), Profile and ProfileOwner (whose
	// keys were used, who pays the provider) are the placeholder's.
	SandboxID    string
	Owner        uuid.UUID
	Profile      uuid.UUID
	ProfileOwner uuid.UUID
	// Credential is the API key id, or custom:<NAME>.
	Credential string
	// Model is the request's top-level model, else the one the response
	// reported, else "".
	Model string
	// Error is true when the provider answered an HTTP error or did not
	// answer (a cut stream included).
	Error bool
	// Input is the input tokens that were neither read from nor written to
	// the provider's cache; Output the output tokens; CacheRead and
	// CacheWrite the input tokens read from and written to the cache.
	Input, Output, CacheRead, CacheWrite *int64
}

// Sink receives the usage of each forwarded request. Record is called once
// per request, from the request's goroutine, and must not block: a sink
// that buffers does so in memory and writes elsewhere.
type Sink interface {
	Record(Usage)
}

// DiscardSink drops every record.
type DiscardSink struct{}

// Record drops u.
func (DiscardSink) Record(Usage) {}

// MemorySink keeps every record in memory, for tests.
type MemorySink struct {
	mu   sync.Mutex
	recs []Usage
}

// Record keeps u.
func (s *MemorySink) Record(u Usage) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recs = append(s.recs, u)
}

// Records returns a copy of the records so far, in order.
func (s *MemorySink) Records() []Usage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.recs)
}
