package node

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// VM health (Phase 3, node.proto "Health (no RPC)").
//
// A prober per ready session (probeHealth, one goroutine owned by Manager.wg)
// probes its VM at once and then every Config.HealthInterval: a Ping of the
// guest agent over vsock and, in TAP networking, a TCP connection to the
// health port the Ping named, over the guest's address.
//
// The prober is the only writer of its session's health: it folds each result
// into a healthState and publishes an immutable copy in readySession.health,
// which cloneVM loads without waiting for a probe. The health ends with the
// session, so a VM that is not READY reports UNKNOWN and every new READY
// period starts there.

const (
	// healthProbeTimeout bounds each half of a probe: the Ping, and the
	// connection to the health port with its read.
	healthProbeTimeout = 3 * time.Second
	// healthFailuresToDegrade is how many probes in a row must fail to make a
	// VM DEGRADED. One success makes it OK again.
	healthFailuresToDegrade = 2

	// Health.reason values.
	healthReasonAgent   = "guest_agent_unreachable"
	healthReasonNetwork = "network_unreachable"
)

// healthState is one ready session's health. The zero value is UNKNOWN: not
// probed yet.
type healthState struct {
	state nodev1.HealthState
	// reason is why the VM is DEGRADED; empty in every other state.
	reason string
	// sinceUnixMs is when state last changed (0 while UNKNOWN) and
	// checkedUnixMs the last probe (0 if never).
	sinceUnixMs   int64
	checkedUnixMs int64
	// failures counts the failed probes in a row, up to
	// healthFailuresToDegrade.
	failures int
}

// observe returns the health after a probe at now. An empty reason is a
// success; otherwise the probe failed for that reason.
func (h healthState) observe(now time.Time, reason string) healthState {
	ms := now.UnixMilli()
	h.checkedUnixMs = ms
	next := nodev1.HealthState_HEALTH_STATE_OK
	if reason == "" {
		h.failures = 0
	} else {
		h.failures = min(h.failures+1, healthFailuresToDegrade)
		if h.failures < healthFailuresToDegrade {
			return h
		}
		next = nodev1.HealthState_HEALTH_STATE_DEGRADED
	}
	if h.state != next {
		h.state, h.sinceUnixMs = next, ms
	}
	h.reason = reason
	return h
}

// proto renders the RPC view of h.
func (h healthState) proto() *nodev1.Health {
	return &nodev1.Health{
		State:           h.state,
		Reason:          h.reason,
		SinceUnixMs:     h.sinceUnixMs,
		CheckedAtUnixMs: h.checkedUnixMs,
	}
}

// healthLocked is v's VM.health: its ready session's while it reads READY,
// UNKNOWN otherwise. v.mu must be held; it never blocks.
func (v *vm) healthLocked() *nodev1.Health {
	var h healthState
	if v.state == nodev1.VMState_VM_STATE_READY && v.session != nil {
		if last := v.session.health.Load(); last != nil {
			h = *last
		}
	}
	return h.proto()
}

// probeHealth is the prober of one ready session. It returns when the session
// ends.
func (m *Manager) probeHealth(s *readySession) {
	ticker := time.NewTicker(m.cfg.HealthInterval)
	defer ticker.Stop()
	var h healthState
	for s.ctx.Err() == nil {
		reason := m.healthProbe(s)
		// A probe cut off by the session's end says nothing about the VM.
		if s.ctx.Err() != nil {
			return
		}
		next := h.observe(m.healthTime(), reason)
		if next.state != h.state {
			m.log.Info("node: vm health changed", "sandbox", s.sandboxID,
				"from", healthStateName(h.state), "to", healthStateName(next.state), "reason", next.reason)
		}
		h = next
		s.health.Store(&next)
		select {
		case <-s.ctx.Done():
		case <-ticker.C:
		}
	}
}

// healthProbe probes s's VM once and returns "" when it answered, else the
// Health.reason of the failure.
func (m *Manager) healthProbe(s *readySession) string {
	ctx, cancel := context.WithTimeout(s.ctx, m.healthBound())
	defer cancel()
	ping, err := s.client.Ping(ctx, &guestv1.PingRequest{})
	if err != nil {
		return healthReasonAgent
	}
	// The user-mode network has no path to the guest's address, and a guest
	// agent without a health listener names no port.
	if m.net == nil || ping.GetHealthPort() == 0 {
		return ""
	}
	ctx, cancel = context.WithTimeout(s.ctx, m.healthBound())
	defer cancel()
	if err := m.probeGuestPort(ctx, s.sandboxID, ping.GetHealthPort()); err != nil {
		return healthReasonNetwork
	}
	return ""
}

// probeGuestPort connects to the health port on the guest's address and reads
// its answer, all within ctx.
func (m *Manager) probeGuestPort(ctx context.Context, sandboxID string, port uint32) error {
	conn, err := m.net.DialGuest(ctx, sandboxID, port)
	if err != nil {
		return err
	}
	defer conn.Close()
	// Closing is what ends a read when ctx ends first.
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	var answer [3]byte
	if _, err := io.ReadAtLeast(conn, answer[:], 1); err != nil {
		return fmt.Errorf("read health answer: %w", err)
	}
	return nil
}

// healthBound is healthProbeTimeout, or the test seam's.
func (m *Manager) healthBound() time.Duration {
	if m.healthTimeout > 0 {
		return m.healthTimeout
	}
	return healthProbeTimeout
}

// healthTime is the clock probes are stamped with.
func (m *Manager) healthTime() time.Time {
	if m.healthNow != nil {
		return m.healthNow()
	}
	return time.Now()
}

// healthStateName names a state in logs.
func healthStateName(s nodev1.HealthState) string {
	switch s {
	case nodev1.HealthState_HEALTH_STATE_OK:
		return "OK"
	case nodev1.HealthState_HEALTH_STATE_DEGRADED:
		return "DEGRADED"
	default:
		return "UNKNOWN"
	}
}
