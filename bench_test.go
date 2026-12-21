package redgcon

import (
	"io"
	"net"
	"testing"
	"time"
)

// BenchmarkServer measures round trips over a real socket: the client
// sends a load's requests in one write and reads all the replies. The
// client doesn't allocate, so allocs/op counts the server's allocations,
// gnet's included. gnet allocates when a reply doesn't fit in the socket's
// send buffer, which happens to pipeline100 over a Unix socket on macOS,
// where the buffer is 8 KiB.
func BenchmarkServer(b *testing.B) {
	for _, network := range []string{"unix", "tcp"} {
		b.Run(network, func(b *testing.B) {
			s := &Server{Handler: benchHandler}
			var addr string
			if network == "unix" {
				addr = serve(b, s)
			} else {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					b.Fatal(err)
				}
				addr = ln.Addr().String()
				_ = ln.Close()
				s.Addr = addr
				start(b, s, "tcp", addr)
			}
			for _, l := range trafficLoads {
				b.Run(l.name, func(b *testing.B) {
					e, f := open(b, &Server{Handler: benchHandler})
					f.receive(e, l.req)
					want := len(f.out)

					c := dial(b, network, addr)
					_ = c.SetDeadline(time.Time{})
					req := []byte(l.req)
					got := make([]byte, want)
					b.SetBytes(int64(len(req) + want))
					b.ReportAllocs()
					for b.Loop() {
						if _, err := c.Write(req); err != nil {
							b.Fatal(err)
						}
						if _, err := io.ReadFull(c, got); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
		})
	}
}
