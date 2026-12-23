package node

import (
	"context"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// The Phase 7 file calls are proxied to the guest like the Phase 1 ones: an
// unknown VM is NOT_FOUND and a VM that is not READY FAILED_PRECONDITION
// (Manager.ready), and a guest agent that predates a call answers
// UNIMPLEMENTED, which passes through. The guest checks every argument
// itself; it runs the calls in its credential-dropped file helper.

// SearchFiles lists the entries under a guest directory whose name matches a
// glob.
func (m *Manager) SearchFiles(ctx context.Context, req *nodev1.SearchFilesRequest) (*nodev1.SearchFilesResponse, error) {
	client, err := m.ready(req.GetSandboxId())
	if err != nil {
		return nil, err
	}
	return client.SearchFiles(ctx, &guestv1.SearchFilesRequest{Path: req.GetPath(), Pattern: req.GetPattern()})
}

// FindInFiles lists the lines under a guest path that hold a text.
func (m *Manager) FindInFiles(ctx context.Context, req *nodev1.FindInFilesRequest) (*nodev1.FindInFilesResponse, error) {
	client, err := m.ready(req.GetSandboxId())
	if err != nil {
		return nil, err
	}
	return client.FindInFiles(ctx, &guestv1.FindInFilesRequest{
		Path:    req.GetPath(),
		Pattern: req.GetPattern(),
		Regex:   req.GetRegex(),
	})
}

// ReplaceInFiles replaces a text in each listed guest file.
func (m *Manager) ReplaceInFiles(ctx context.Context, req *nodev1.ReplaceInFilesRequest) (*nodev1.ReplaceInFilesResponse, error) {
	client, err := m.ready(req.GetSandboxId())
	if err != nil {
		return nil, err
	}
	return client.ReplaceInFiles(ctx, &guestv1.ReplaceInFilesRequest{
		Paths:    req.GetPaths(),
		Pattern:  req.GetPattern(),
		NewValue: req.GetNewValue(),
	})
}
