package telemetry

import "context"

// withCancel is context.WithCancel on a parent.
func withCancel(parent context.Context) (context.Context, func()) {
	ctx, cancel := context.WithCancel(parent)
	return ctx, cancel
}
