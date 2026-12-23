// Package procsample polls the nodes for process samples of their sandboxes and
// stores the last one of each, and holds the cleaning every number and text
// from inside a VM goes through.
//
// A guest is not trusted: names, users, counts and times in a sample come from
// inside the VM. They are bounded and cleaned here (valid UTF-8, no NUL, finite
// numbers, 12 processes, 120 characters) before the database and before JSON.
// A command line can hold a secret: it goes into a sample and an answer only,
// never into a log, an error or an event.
package procsample

import (
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Bounds of a cleaned sample.
const (
	// MaxProcesses is the most processes a stored sample holds.
	MaxProcesses = db.MaxSampleProcesses
	// StoredCommandChars is the longest command line of a stored sample, in
	// characters.
	StoredCommandChars = 120
	// LiveCommandChars is the longest command line of a live list.
	LiveCommandChars = 1000
	// MaxLiveProcesses is the most processes a live list holds.
	MaxLiveProcesses = 500
	// MaxUserChars is the longest user name of a live list.
	MaxUserChars = 64

	maxTotal  = 4194304
	maxVCPUs  = 4096
	maxCPUOdd = 100 * maxVCPUs // the bound of a sample whose vcpus are 0
	// CPULimitMax is the most a cpu_percent can be, whatever the VM.
	CPULimitMax = maxCPUOdd
	futureSkew  = time.Minute
	// maxSamplesPerAnswer is the most samples one answer of a node is read for;
	// the rest is ignored.
	maxSamplesPerAnswer = 5000
)

// Text returns s as text that is safe to store and to put in JSON: invalid
// UTF-8 replaced, NUL removed, at most chars characters. It copies at most the
// bytes max characters can take, so a huge string costs no more than a short
// one.
func Text(s string, chars int) string {
	if chars <= 0 {
		return ""
	}
	if limit := chars * utf8.UTFMax; len(s) > limit {
		for limit > 0 && !utf8.RuneStart(s[limit]) {
			limit--
		}
		s = s[:limit]
	}
	s = strings.ToValidUTF8(s, "�")
	if strings.IndexByte(s, 0) >= 0 {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	if utf8.RuneCountInString(s) > chars {
		n := 0
		for i := range s {
			if n == chars {
				s = s[:i]
				break
			}
			n++
		}
	}
	return s
}

// Number returns x when it is finite and not negative, and at most hi; NaN,
// infinities and negative numbers become 0, larger ones hi.
func Number(x, hi float64) float64 {
	if math.IsNaN(x) || math.IsInf(x, 0) || x < 0 {
		return 0
	}
	return min(x, hi)
}

// Bytes returns n as a count a database column takes.
func Bytes(n uint64) int64 { return int64(min(n, math.MaxInt64)) }

// CPULimit is the most cpu_percent a sample of a VM with vcpus can have.
func CPULimit(vcpus uint32) float64 {
	if vcpus == 0 || vcpus > maxVCPUs {
		return maxCPUOdd
	}
	return float64(100 * vcpus)
}

// SampleTimeOK reports whether the time a node gave is one a sample may have:
// set and not older than what is kept. A time in the future is not refused
// ([Clean] stores the server's now for it): a node whose clock is ahead is
// still monitored.
func SampleTimeOK(sampled, now time.Time) bool {
	return sampled.Unix() > 0 && !sampled.Before(now.Add(-db.ProcessSampleKeep))
}

// Clean turns a node's sample into a stored one, or reports false when it is
// not one (no valid id or time). The caller has decided that the sample may be
// kept at all: Clean looks at its processes. The command lines of a sample of a
// sandbox without monitoring must never get here.
func Clean(sample *nodev1.SandboxSample, now time.Time) (db.ProcessSample, bool) {
	if sample == nil || !ids.ValidSandbox(sample.GetSandboxId()) {
		return db.ProcessSample{}, false
	}
	at := time.UnixMilli(sample.GetSampledAtUnixMs()).UTC()
	if !SampleTimeOK(at, now) {
		return db.ProcessSample{}, false
	}
	// A time in the future (the node's clock is ahead) would pin the row
	// against every later sample: the stored time is never after the server's.
	// sampledAt is the node's clock, at most the server's.
	if at.After(now) {
		at = now.UTC()
	}
	vcpus := min(sample.GetVcpus(), maxVCPUs)
	out := db.ProcessSample{
		SandboxID:         sample.GetSandboxId(),
		SampledAt:         at,
		VCPUs:             int(vcpus),
		CPUPercent:        Number(sample.GetCpuPercent(), CPULimit(sample.GetVcpus())),
		MemoryUsedBytes:   Bytes(sample.GetMemoryUsedBytes()),
		MemoryTotalBytes:  Bytes(sample.GetMemoryTotalBytes()),
		DiskUsedBytes:     Bytes(sample.GetDiskUsedBytes()),
		DiskTotalBytes:    Bytes(sample.GetDiskTotalBytes()),
		IOPressurePercent: Number(sample.GetIoPressurePercent(), 100),
	}
	// Only the first 12 are looked at: a guest that sends 10000 costs no more
	// than one that sends 12.
	in := sample.GetProcesses()
	in = in[:min(len(in), MaxProcesses)]
	out.Processes = make([]db.SampleProcess, 0, len(in))
	for _, p := range in {
		if p.GetPid() <= 0 {
			continue
		}
		out.Processes = append(out.Processes, db.SampleProcess{
			PID:         p.GetPid(),
			CPUPercent:  Number(p.GetCpuPercent(), CPULimit(sample.GetVcpus())),
			MemoryBytes: Bytes(p.GetMemoryBytes()),
			Command:     Text(p.GetCommand(), StoredCommandChars),
		})
	}
	out.ProcessesTotal = int(max(min(sample.GetProcessesTotal(), maxTotal), uint32(len(out.Processes))))
	return out, true
}
