package portconn_test

import (
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
)

// BenchmarkDialPortThroughput measures one-way throughput of port
// connections on a fake node, through each stack (the edge's path is
// "gateway": edge → gateway → nodelink → node), with 1 and 16 connections
// at once. download: the guest service writes and the conn reads (an HTTP
// response); upload: the conn writes and the service discards. Each
// iteration moves 1 MiB per connection; MB/s is the aggregate.
func BenchmarkDialPortThroughput(b *testing.B) {
	const chunk = 1 << 20
	for _, st := range portconnStacks {
		for _, dir := range []string{"download", "upload"} {
			for _, conns := range []int{1, 16} {
				b.Run(fmt.Sprintf("%s/%s/conns=%d", st.name, dir, conns), func(b *testing.B) {
					e := portconnStart(b, st, 0, nil)
					src := make([]byte, chunk)
					e.serve(b, 8080, false, func(c net.Conn) {
						for {
							if _, err := c.Write(src); err != nil {
								return
							}
						}
					})
					e.serve(b, 8081, false, portconnHold)
					port := uint32(8080)
					if dir == "upload" {
						port = 8081
					}
					cs := make([]net.Conn, conns)
					for i := range cs {
						cs[i] = e.dial(b, port, false)
					}
					bufs := make([][]byte, conns)
					for i := range bufs {
						bufs[i] = make([]byte, chunk)
					}
					move := func(i int) error {
						if dir == "upload" {
							_, err := cs[i].Write(bufs[i])
							return err
						}
						_, err := io.ReadFull(cs[i], bufs[i])
						return err
					}
					b.SetBytes(int64(conns * chunk))
					for b.Loop() {
						if conns == 1 {
							if err := move(0); err != nil {
								b.Fatal(err)
							}
							continue
						}
						var wg sync.WaitGroup
						for i := range conns {
							wg.Go(func() {
								if err := move(i); err != nil {
									b.Error(err)
								}
							})
						}
						wg.Wait()
					}
				})
			}
		}
	}
}
