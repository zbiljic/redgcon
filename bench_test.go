package redgcon

import (
	"bufio"
	"io"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zbiljic/redgcon/keyspace"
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

// BenchmarkServerManyArgs sends one request of many 100-byte arguments over
// TCP to a server with one event loop and reads the reply, the number of
// arguments. The request arrives over many reads, so the time per byte stays
// flat as it grows only if each read costs work in proportion to the bytes
// it added.
func BenchmarkServerManyArgs(b *testing.B) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	s := &Server{Addr: addr, NumEventLoop: 1, Handler: func(conn *Conn, args [][]byte) {
		conn.WriteInt(len(args))
	}}
	start(b, s, "tcp", addr)
	for _, n := range []int{40000, 320000} {
		b.Run("args="+strconv.Itoa(n), func(b *testing.B) {
			arg := "$100\r\n" + strings.Repeat("v", 100) + "\r\n"
			req := []byte("*" + strconv.Itoa(n+1) + "\r\n$4\r\nMSET\r\n" + strings.Repeat(arg, n))
			want := ":" + strconv.Itoa(n+1) + "\r\n"
			got := make([]byte, len(want))
			c := dial(b, "tcp", addr)
			_ = c.SetDeadline(time.Time{})
			b.SetBytes(int64(len(req)))
			b.ReportAllocs()
			for b.Loop() {
				if _, err := c.Write(req); err != nil {
					b.Fatal(err)
				}
				if _, err := io.ReadFull(c, got); err != nil {
					b.Fatal(err)
				}
				if string(got) != want {
					b.Fatalf("reply %q, want %q", got, want)
				}
			}
		})
	}
}

// BenchmarkServerParallel runs commands over TCP from many clients at once,
// each on its own connection, against a server with one event loop and
// with one per CPU. Each op is one round trip of a load: a GET, a SET, or
// 16 GETs pipelined. get-nokeyspace is GET from a plain map that takes no
// locks, to show what the keyspace costs. Clients and server share the
// machine's CPUs.
func BenchmarkServerParallel(b *testing.B) {
	const keys = 10000
	ks := keyspace.New()
	var db keyspace.DB
	for i := range keys {
		k := []byte("key:" + strconv.Itoa(i))
		db.Begin(ks, 0)
		db.Declare(k)
		db.Lock()
		db.SetString(k, make([]byte, 100))
		db.Unlock()
	}
	cmds := kvCommands(b)

	loads := []struct {
		name    string
		handler Handler
		req     func(i int) string
		replies int
	}{
		{"get", cmds.Serve, func(i int) string { return array("GET", "key:"+strconv.Itoa(i%keys)) }, 1},
		{"set", cmds.Serve, func(i int) string { return array("SET", "key:"+strconv.Itoa(i%keys), strings.Repeat("v", 100)) }, 1},
		{"get-pipeline16", cmds.Serve, func(i int) string {
			var s strings.Builder
			for j := range 16 {
				s.WriteString(array("GET", "key:"+strconv.Itoa((i*16+j)%keys)))
			}
			return s.String()
		}, 16},
		{"get-nokeyspace", benchHandler, func(int) string { return array("GET", "key") }, 1},
	}
	for _, loops := range []int{1, runtime.GOMAXPROCS(0)} {
		for _, l := range loads {
			b.Run(l.name+"/loops="+strconv.Itoa(loops), func(b *testing.B) {
				ln, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					b.Fatal(err)
				}
				addr := ln.Addr().String()
				_ = ln.Close()
				s := &Server{Addr: addr, Handler: l.handler, Keyspace: ks, NumEventLoop: loops}
				start(b, s, "tcp", addr)

				// 4 clients per CPU, each with its requests made up front,
				// so that allocs/op counts only the server's allocations.
				const perCPU = 4
				clients := make([][][]byte, perCPU*runtime.GOMAXPROCS(0))
				for c := range clients {
					clients[c] = make([][]byte, 64)
					for i := range clients[c] {
						clients[c][i] = []byte(l.req(c*997 + i))
					}
				}
				var seq atomic.Int64
				b.SetParallelism(perCPU)
				b.ReportAllocs()
				b.ResetTimer()
				b.RunParallel(func(pb *testing.PB) {
					reqs := clients[seq.Add(1)-1]
					c, err := net.Dial("tcp", addr)
					if err != nil {
						b.Error(err)
						return
					}
					defer func() { _ = c.Close() }()
					r := bufio.NewReaderSize(c, 64<<10)
					i := 0
					for pb.Next() {
						if _, err := c.Write(reqs[i%len(reqs)]); err != nil {
							b.Error(err)
							return
						}
						i++
						for range l.replies {
							if err := skipReply(r); err != nil {
								b.Error(err)
								return
							}
						}
					}
				})
			})
		}
	}
}

// skipReply reads one simple reply or bulk string.
func skipReply(r *bufio.Reader) error {
	line, err := r.ReadSlice('\n')
	if err != nil {
		return err
	}
	if line[0] != '$' || line[1] == '-' {
		return nil
	}
	n := 0
	for _, c := range line[1 : len(line)-2] {
		n = n*10 + int(c-'0')
	}
	_, err = r.Discard(n + 2)
	return err
}
