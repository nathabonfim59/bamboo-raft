package portrelay

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// portHelperScripted serves an upstream that reads the open frame, sends the
// frames and ends with err.
func portHelperScripted(t *testing.T, err error, frames ...*nodev1.PortFrame) nodev1.NodeClient {
	c, _ := portHelperStart(t, func(st ServerStream) error {
		if _, rerr := st.Recv(); rerr != nil {
			return rerr
		}
		for _, f := range frames {
			if serr := st.Send(f); serr != nil {
				return serr
			}
		}
		return err
	})
	return c
}

func portHelperForwardTo(t *testing.T, upstream nodev1.NodeClient) nodev1.NodeClient {
	c, _ := portHelperStart(t, func(st ServerStream) error {
		return Forward(st.Context(), st, portHelperUpstream(upstream))
	})
	return c
}

func TestForwardUpstreamEnds(t *testing.T) {
	data := dataFrame([]byte("abc"))
	tests := []struct {
		name   string
		frames []*nodev1.PortFrame
		err    error
		opened bool   // the caller gets opened
		data   string // and this much data
		want   codes.Code
	}{
		{"refused", nil, status.Error(codes.Unavailable, "refused"), false, "", codes.Unavailable},
		{"connect timeout", nil, status.Error(codes.DeadlineExceeded, "slow"), false, "", codes.DeadlineExceeded},
		{"limit", nil, status.Error(codes.ResourceExhausted, "full"), false, "", codes.ResourceExhausted},
		{"not found", nil, status.Error(codes.NotFound, "gone"), false, "", codes.NotFound},
		{"unknown becomes unavailable", nil, errors.New("boom"), false, "", codes.Unavailable},
		{"canceled becomes unavailable", nil, status.Error(codes.Canceled, "closing"), false, "", codes.Unavailable},
		{"OK before opened", nil, nil, false, "", codes.Unavailable},
		{"data before opened", []*nodev1.PortFrame{data}, nil, false, "", codes.Unavailable},
		{"OK", []*nodev1.PortFrame{openedFrame(), data, dataFrame(nil), data}, nil, true, "abcabc", codes.OK},
		{"status after data", []*nodev1.PortFrame{openedFrame(), data}, status.Error(codes.Unavailable, "reset"), true, "abc", codes.Unavailable},
		{"opened twice", []*nodev1.PortFrame{openedFrame(), openedFrame()}, nil, true, "", codes.Unavailable},
		{"open from upstream", []*nodev1.PortFrame{openedFrame(), portHelperOpenFrame(1)}, nil, true, "", codes.Unavailable},
		{"close_write from upstream", []*nodev1.PortFrame{openedFrame(), portHelperCloseWrite()}, nil, true, "", codes.Unavailable},
		{"oversize data", []*nodev1.PortFrame{openedFrame(), dataFrame(make([]byte, MaxFrame+1))}, nil, true, "", codes.InvalidArgument},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := portHelperForwardTo(t, portHelperScripted(t, tc.err, tc.frames...))
			st, err := nodetest.OpenPort(portHelperContext(t), c, "bx_test", 80, true)
			if !tc.opened {
				portHelperWantCode(t, err, tc.want)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got, err := nodetest.ReadPort(st)
			portHelperWantCode(t, err, tc.want)
			if string(got) != tc.data {
				t.Errorf("data %q, want %q", got, tc.data)
			}
		})
	}
}

// The upstream gets the caller's open frame, data and half-close.
func TestForwardPassesFrames(t *testing.T) {
	got := make(chan []*nodev1.PortFrame, 1)
	upstream, _ := portHelperStart(t, func(st ServerStream) error {
		var frames []*nodev1.PortFrame
		for {
			f, err := st.Recv()
			if err != nil {
				got <- frames
				return st.Send(openedFrame())
			}
			frames = append(frames, f)
		}
	})
	st, err := portHelperForwardTo(t, upstream).OpenPort(portHelperContext(t))
	if err != nil {
		t.Fatal(err)
	}
	st.Send(portHelperOpenFrame(1234))
	st.Send(dataFrame([]byte("one")))
	st.Send(dataFrame(nil))
	st.Send(dataFrame([]byte("two")))
	st.Send(portHelperCloseWrite())
	frames := portHelperReceive(t, got, "the upstream")
	if len(frames) != 3 || frames[0].GetOpen().GetPort() != 1234 || frames[0].GetOpen().GetSandboxId() != "bx_test" ||
		string(frames[1].GetData()) != "one" || string(frames[2].GetData()) != "two" {
		t.Errorf("upstream received %v", frames)
	}
}

func TestForwardOpenFails(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want codes.Code
	}{
		{"status", status.Error(codes.Unimplemented, "old agent"), codes.Unimplemented},
		{"plain error", errors.New("no connection"), codes.Unavailable},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := portHelperStart(t, func(st ServerStream) error {
				return Forward(st.Context(), st, func(context.Context) (ClientStream, error) { return nil, tc.err })
			})
			_, err := nodetest.OpenPort(portHelperContext(t), c, "bx_test", 80, true)
			portHelperWantCode(t, err, tc.want)
		})
	}
}

// portHelperSilent serves an upstream that never answers; canceled reports
// that its RPC was canceled.
func portHelperSilent(t *testing.T, opened bool) (c nodev1.NodeClient, reached, canceled <-chan struct{}) {
	in, out := make(chan struct{}, 1), make(chan struct{}, 1)
	c, _ = portHelperStart(t, func(st ServerStream) error {
		if _, err := st.Recv(); err != nil {
			return err
		}
		if opened {
			if err := st.Send(openedFrame()); err != nil {
				return err
			}
		}
		in <- struct{}{}
		<-st.Context().Done()
		out <- struct{}{}
		return st.Context().Err()
	})
	return c, in, out
}

func TestForwardNoOpenedInTime(t *testing.T) {
	upstream, _, canceled := portHelperSilent(t, false)
	c, _ := portHelperStart(t, func(st ServerStream) error {
		return forward(st.Context(), st, portHelperUpstream(upstream), 200*time.Millisecond)
	})
	_, err := nodetest.OpenPort(portHelperContext(t), c, "bx_test", 80, true)
	portHelperWantCode(t, err, codes.DeadlineExceeded)
	portHelperReceive(t, canceled, "the upstream to be canceled")
}

// The deadline is for `opened` only: an open stream may then stay idle.
func TestForwardDeadlineStopsAtOpened(t *testing.T) {
	upstream, _ := portHelperStart(t, portHelperServe)
	c, _ := portHelperStart(t, func(st ServerStream) error {
		return forward(st.Context(), st, portHelperUpstream(upstream), 200*time.Millisecond)
	})
	st := portHelperOpen(t, portHelperContext(t), c, portHelperTarget(t, portHelperEcho))
	time.Sleep(400 * time.Millisecond)
	st.Send(dataFrame([]byte("still here")))
	st.Send(portHelperCloseWrite())
	if got, err := nodetest.ReadPort(st); err != nil || string(got) != "still here" {
		t.Fatalf("got %q, %v", got, err)
	}
}

func TestForwardCallerCancelCancelsUpstream(t *testing.T) {
	for _, opened := range []bool{false, true} {
		t.Run(map[bool]string{false: "before opened", true: "after opened"}[opened], func(t *testing.T) {
			upstream, reached, canceled := portHelperSilent(t, opened)
			ctx, cancel := context.WithCancel(portHelperContext(t))
			defer cancel()
			st, err := portHelperForwardTo(t, upstream).OpenPort(ctx)
			if err != nil {
				t.Fatal(err)
			}
			st.Send(portHelperOpenFrame(80))
			portHelperReceive(t, reached, "the upstream")
			cancel()
			portHelperReceive(t, canceled, "the upstream to be canceled")
		})
	}
}

// Forward's ctx ends the stream with its cause, or as a canceled context.
func TestForwardContext(t *testing.T) {
	tests := []struct {
		name  string
		cause error
		want  codes.Code
	}{
		{"status cause", status.Error(codes.Unavailable, "sandbox stopped"), codes.Unavailable},
		{"plain cancel", nil, codes.Canceled},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			upstream, reached, canceled := portHelperSilent(t, true)
			vm, end := context.WithCancelCause(context.Background())
			defer end(nil)
			c, _ := portHelperStart(t, func(st ServerStream) error {
				return Forward(vm, st, portHelperUpstream(upstream))
			})
			st := portHelperOpen(t, portHelperContext(t), c, 80)
			portHelperReceive(t, reached, "the upstream")
			end(tc.cause)
			_, err := nodetest.ReadPort(st)
			portHelperWantCode(t, err, tc.want)
			portHelperReceive(t, canceled, "the upstream to be canceled")
		})
	}
}
