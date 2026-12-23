package guest

import (
	"errors"
	"io"
	"net"
	"sync"
	"time"
)

// Health listener.
//
// The node's health probe connects to a TCP port on the guest's address to
// check that the network path into the VM works. The agent answers every
// connection with a fixed line and closes it; Ping tells the node which port.
// Nothing here logs or touches the filesystem, so it keeps answering while the
// root filesystem is frozen.

const (
	// healthReply is what every health connection reads.
	healthReply = "ok\n"
	// healthWriteTimeout bounds writing healthReply to one connection.
	healthWriteTimeout = time.Second
	// maxHealthConns bounds the connections answered at once; more are closed
	// without an answer.
	maxHealthConns = 16
	// healthAcceptRetry is the pause after a failed Accept (for example out
	// of file descriptors).
	healthAcceptRetry = 100 * time.Millisecond
)

// StartHealth answers the node's health probes on ln, a TCP listener: each
// connection reads "ok\n" and is closed. Until stop is called, Ping reports
// ln's port as health_port. stop closes ln and returns once every goroutine
// has ended; it may be called more than once. A service has at most one
// health listener at a time.
func (s *Service) StartHealth(ln net.Listener) (stop func()) {
	if addr, ok := ln.Addr().(*net.TCPAddr); ok {
		s.healthPort.Store(uint32(addr.Port))
	}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() { serveHealth(ln, done, &wg) })
	return sync.OnceFunc(func() {
		s.healthPort.Store(0)
		close(done)
		ln.Close()
		wg.Wait()
	})
}

// serveHealth accepts connections until ln is closed or done is, answering
// each on a goroutine of wg.
func serveHealth(ln net.Listener, done <-chan struct{}, wg *sync.WaitGroup) {
	slots := make(chan struct{}, maxHealthConns)
	for {
		conn, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			select {
			case <-done:
				return
			case <-time.After(healthAcceptRetry):
				continue
			}
		}
		select {
		case slots <- struct{}{}:
			wg.Go(func() {
				defer func() { <-slots }()
				answerHealth(conn)
			})
		default:
			conn.Close()
		}
	}
}

// answerHealth writes healthReply to conn and closes it. A peer that does not
// take it within healthWriteTimeout is dropped: its probe fails on its side.
func answerHealth(conn net.Conn) {
	defer conn.Close()
	if err := conn.SetWriteDeadline(time.Now().Add(healthWriteTimeout)); err != nil {
		return
	}
	_, _ = io.WriteString(conn, healthReply)
}
