package redgcon

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/panjf2000/gnet/v2"

	"github.com/zbiljic/redgcon/resp"
)

// testHandler serves the commands the tests send.
func testHandler(conn *Conn, args [][]byte) {
	switch strings.ToUpper(string(args[0])) {
	case "PING":
		conn.WriteString("PONG")
	case "ECHO":
		conn.WriteBulk(args[1])
	case "BIG":
		n, _ := strconv.Atoi(string(args[1]))
		conn.WriteBulk(bytes.Repeat([]byte{'x'}, n))
	case "RESP3":
		conn.SetProtocol(resp.RESP3)
		conn.WriteBool(true)
	case "INCR":
		n, _ := conn.Context().(int)
		n++
		conn.SetContext(n)
		conn.WriteInt(n)
	case "QUIT":
		conn.WriteString("OK")
		_ = conn.Close()
	default:
		conn.WriteError("ERR unknown command '" + string(args[0]) + "'")
	}
}

// serve starts s on a Unix socket in a new temporary directory and returns
// the address to dial. The test's cleanup shuts the server down and checks
// that ListenAndServe returned ErrServerClosed.
func serve(t testing.TB, s *Server) string {
	t.Helper()
	// A Unix socket path is limited to about 100 bytes, which t.TempDir
	// can exceed on macOS.
	dir, err := os.MkdirTemp("", "redgcon")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "s.sock")
	if s.Addr == "" {
		s.Addr = "unix://" + path
	}
	if s.Handler == nil {
		s.Handler = testHandler
	}
	return start(t, s, "unix", path)
}

// start runs s.ListenAndServe and waits until network address addr
// accepts connections.
func start(t testing.TB, s *Server, network, addr string) string {
	t.Helper()
	errc := make(chan error, 1)
	go func() { errc <- s.ListenAndServe() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		if err := <-errc; !errors.Is(err, ErrServerClosed) {
			t.Errorf("ListenAndServe: %v, want ErrServerClosed", err)
		}
	})
	deadline := time.Now().Add(5 * time.Second)
	for {
		c, err := net.Dial(network, addr)
		if err == nil {
			_ = c.Close()
			return addr
		}
		select {
		case err := <-errc:
			errc <- err // for the cleanup
			t.Fatalf("ListenAndServe: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("server didn't start: %v", err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func dial(t testing.TB, network, addr string) net.Conn {
	t.Helper()
	c, err := net.Dial(network, addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c
}

func send(t *testing.T, c net.Conn, s string) {
	t.Helper()
	if _, err := io.WriteString(c, s); err != nil {
		t.Fatal(err)
	}
}

// expect reads len(want) bytes and compares them with want.
func expect(t *testing.T, c net.Conn, want string) {
	t.Helper()
	got := make([]byte, len(want))
	if _, err := io.ReadFull(c, got); err != nil {
		t.Fatalf("read %q: got %q: %v", want, got, err)
	}
	if string(got) != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

// expectEOF checks that the server closed the connection.
func expectEOF(t *testing.T, c net.Conn) {
	t.Helper()
	var b [64]byte
	n, err := c.Read(b[:])
	if err != io.EOF {
		t.Fatalf("got %q, %v, want EOF", b[:n], err)
	}
}

// bulk returns s encoded as a bulk string.
func bulk(s string) string {
	return "$" + strconv.Itoa(len(s)) + "\r\n" + s + "\r\n"
}

// array returns a request of args.
func array(args ...string) string {
	s := "*" + strconv.Itoa(len(args)) + "\r\n"
	for _, a := range args {
		s += bulk(a)
	}
	return s
}

func TestServer(t *testing.T) {
	addr := serve(t, &Server{})
	tests := []struct {
		name, req, reply string
	}{
		{"array", array("PING"), "+PONG\r\n"},
		{"inline", "PING\r\n", "+PONG\r\n"},
		{"lowercase", "ping\r\n", "+PONG\r\n"},
		{"echo", array("ECHO", "hello world"), bulk("hello world")},
		{"echo empty", array("ECHO", ""), "$0\r\n\r\n"},
		{"echo binary", array("ECHO", "a\r\nb\x00"), bulk("a\r\nb\x00")},
		{"inline quoted", "ECHO \"a b\\n\"\r\n", bulk("a b\n")},
		{"empty lines", "\r\n\r\nPING\r\n", "+PONG\r\n"},
		{"empty array", "*0\r\n" + array("PING"), "+PONG\r\n"},
		{"unknown", array("NOPE"), "-ERR unknown command 'NOPE'\r\n"},
		{"pipeline", array("PING") + "PING\r\n" + array("ECHO", "x"), "+PONG\r\n+PONG\r\n" + bulk("x")},
	}
	c := dial(t, "unix", addr)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			send(t, c, tt.req)
			expect(t, c, tt.reply)
		})
	}
}

func TestServerPipeline(t *testing.T) {
	addr := serve(t, &Server{})
	c := dial(t, "unix", addr)
	const n = 10000
	send(t, c, strings.Repeat(array("PING"), n))
	expect(t, c, strings.Repeat("+PONG\r\n", n))
}

// TestServerSplit sends requests a byte at a time, so the server sees each
// one split across many reads.
func TestServerSplit(t *testing.T) {
	addr := serve(t, &Server{})
	c := dial(t, "unix", addr)
	req := array("ECHO", "split") + "ECHO inline\r\n" + array("PING")
	for i := range len(req) {
		send(t, c, req[i:i+1])
		time.Sleep(100 * time.Microsecond)
	}
	expect(t, c, bulk("split")+bulk("inline")+"+PONG\r\n")
}

// TestServerLarge sends and receives values much larger than a read or
// a socket buffer.
func TestServerLarge(t *testing.T) {
	addr := serve(t, &Server{})
	c := dial(t, "unix", addr)
	val := strings.Repeat("abcdefgh", 1<<17) // 1 MiB
	req := array("ECHO", val)
	go func() {
		// The server writes the reply while this is still sending.
		_, _ = io.WriteString(c, req+req)
	}()
	expect(t, c, bulk(val)+bulk(val))

	const size = 8 << 20
	send(t, c, array("BIG", strconv.Itoa(size))+array("PING"))
	expect(t, c, bulk(strings.Repeat("x", size))+"+PONG\r\n")
}

func TestServerContext(t *testing.T) {
	addr := serve(t, &Server{})
	c1 := dial(t, "unix", addr)
	c2 := dial(t, "unix", addr)
	send(t, c1, "INCR\r\nINCR\r\n")
	expect(t, c1, ":1\r\n:2\r\n")
	send(t, c2, "INCR\r\n")
	expect(t, c2, ":1\r\n")
	send(t, c1, "INCR\r\n")
	expect(t, c1, ":3\r\n")
}

func TestServerProtocol(t *testing.T) {
	addr := serve(t, &Server{})
	c := dial(t, "unix", addr)
	send(t, c, "RESP3\r\n")
	expect(t, c, "#t\r\n")
	c2 := dial(t, "unix", addr)
	send(t, c2, "ECHO x\r\n")
	expect(t, c2, bulk("x"))
}

// closedConns records the calls to Server.Closed.
type closedConns struct {
	mu   sync.Mutex
	errs []error
	ch   chan struct{}
}

func newClosedConns() *closedConns {
	return &closedConns{ch: make(chan struct{}, 100)}
}

func (cc *closedConns) closed(_ *Conn, err error) {
	cc.mu.Lock()
	cc.errs = append(cc.errs, err)
	cc.mu.Unlock()
	cc.ch <- struct{}{}
}

// wait waits for the next call to Closed and returns its error.
func (cc *closedConns) wait(t *testing.T) error {
	t.Helper()
	select {
	case <-cc.ch:
	case <-time.After(5 * time.Second):
		t.Fatal("Closed wasn't called")
	}
	cc.mu.Lock()
	defer cc.mu.Unlock()
	err := cc.errs[0]
	cc.errs = cc.errs[1:]
	return err
}

func TestServerProtocolError(t *testing.T) {
	tests := []struct {
		name, req string
		reply     string
		err       error
	}{
		{"bulk length", "*1\r\n$x\r\n", "-ERR Protocol error: invalid bulk length\r\n", resp.ErrInvalidBulkLength},
		{"expected $", "*1\r\n+PING\r\n", "-ERR Protocol error: expected '$', got '+'\r\n", nil},
		{"unbalanced", "ECHO \"a\r\n", "-ERR Protocol error: unbalanced quotes in request\r\n", resp.ErrUnbalancedQuotes},
		{"too many args", array("ECHO", "a", "b", "c"), "-ERR Protocol error: invalid multibulk length\r\n", resp.ErrInvalidMultibulkLength},
		{"bulk too long", array("ECHO", "0123456789abcdefg"), "-ERR Protocol error: invalid bulk length\r\n", resp.ErrInvalidBulkLength},
	}
	cc := newClosedConns()
	addr := serve(t, &Server{Closed: cc.closed, MaxArgs: 3, MaxBulkLen: 16})
	if err := cc.wait(t); err != nil { // serve's check
		t.Fatal(err)
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := dial(t, "unix", addr)
			// The PING before the error is answered; the one after it isn't.
			send(t, c, array("PING")+tt.req+array("PING"))
			expect(t, c, "+PONG\r\n"+tt.reply)
			expectEOF(t, c)
			err := cc.wait(t)
			if _, ok := errors.AsType[*resp.ProtocolError](err); !ok {
				t.Fatalf("Closed got %v, want a *resp.ProtocolError", err)
			}
			if tt.err != nil && !errors.Is(err, tt.err) {
				t.Fatalf("Closed got %v, want %v", err, tt.err)
			}
		})
	}
}

func TestServerQuit(t *testing.T) {
	cc := newClosedConns()
	addr := serve(t, &Server{Closed: cc.closed})
	c := dial(t, "unix", addr)
	send(t, c, "PING\r\nQUIT\r\nPING\r\n")
	expect(t, c, "+PONG\r\n+OK\r\n")
	expectEOF(t, c)
	if err := cc.wait(t); err != nil {
		t.Fatalf("Closed got %v, want nil", err)
	}
}

// TestServerQuitSlowReader checks that a connection closing with more
// replies queued than its socket takes is closed only after they are sent.
func TestServerQuitSlowReader(t *testing.T) {
	addr := serve(t, &Server{})
	c := dial(t, "unix", addr)
	const n = 8 << 20
	send(t, c, "BIG "+strconv.Itoa(n)+"\r\nQUIT\r\n")
	time.Sleep(200 * time.Millisecond) // until the server is closing
	got, err := io.ReadAll(c)
	if err != nil {
		t.Fatal(err)
	}
	want := "$" + strconv.Itoa(n) + "\r\n" + strings.Repeat("x", n) + "\r\n+OK\r\n"
	if string(got) != want {
		t.Fatalf("got %d bytes, want %d", len(got), len(want))
	}
}

// TestServerOutputLimit checks that a client that doesn't read its replies
// is closed once more than MaxOutputBuffer bytes of them are queued, also
// when it asked to close with QUIT and the server would otherwise wait for
// it to read them, and that a client reading its replies is not.
func TestServerOutputLimit(t *testing.T) {
	cc := newClosedConns()
	addr := serve(t, &Server{Closed: cc.closed, MaxOutputBuffer: 1 << 20})
	if err := cc.wait(t); err != nil { // serve's check
		t.Fatal(err)
	}
	// An 8 MiB reply is more than any default socket buffer takes.
	big := "BIG " + strconv.Itoa(8<<20) + "\r\n"
	for _, tt := range []struct{ name, req string }{
		{"no read", big},
		{"quit", big + "QUIT\r\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if runtime.GOOS == "windows" {
				t.Skip("gnet's writes on Windows wait for the socket instead of queueing")
			}
			c := dial(t, "unix", addr)
			send(t, c, tt.req)
			// Closed is called without the client reading.
			if err := cc.wait(t); !errors.Is(err, ErrOutputLimit) {
				t.Fatalf("Closed got %v, want ErrOutputLimit", err)
			}
		})
	}
	t.Run("under limit", func(t *testing.T) {
		c := dial(t, "unix", addr)
		send(t, c, strings.Repeat("PING\r\n", 100))
		expect(t, c, strings.Repeat("+PONG\r\n", 100))
		send(t, c, "PING\r\n")
		expect(t, c, "+PONG\r\n")
	})
}

// TestServerIdleTimeout checks that a client that sends nothing is closed
// with ErrIdleTimeout no sooner than IdleTimeout and no later than a second
// after it, that a client sending requests more often isn't, and that
// with no IdleTimeout a silent client isn't.
func TestServerIdleTimeout(t *testing.T) {
	const idle = 200 * time.Millisecond
	cc := newClosedConns()
	addr := serve(t, &Server{Closed: cc.closed, IdleTimeout: idle})
	if err := cc.wait(t); err != nil { // serve's check
		t.Fatal(err)
	}
	t.Run("silent", func(t *testing.T) {
		c := dial(t, "unix", addr)
		start := time.Now()
		send(t, c, "PING\r\n")
		expect(t, c, "+PONG\r\n")
		expectEOF(t, c)
		if d := time.Since(start); d < idle || d > idle+time.Second {
			t.Fatalf("closed after %v, want from %v to %v", d, idle, idle+time.Second)
		}
		if err := cc.wait(t); !errors.Is(err, ErrIdleTimeout) {
			t.Fatalf("Closed got %v, want ErrIdleTimeout", err)
		}
	})
	t.Run("active", func(t *testing.T) {
		c := dial(t, "unix", addr)
		for range 20 {
			time.Sleep(50 * time.Millisecond)
			send(t, c, "PING\r\n")
			expect(t, c, "+PONG\r\n")
		}
	})
	t.Run("default", func(t *testing.T) {
		addr := serve(t, &Server{})
		c := dial(t, "unix", addr)
		time.Sleep(time.Second)
		send(t, c, "PING\r\n")
		expect(t, c, "+PONG\r\n")
	})
}

// TestServerWriteTimeout checks that a client that doesn't read its
// replies is closed with ErrWriteTimeout no sooner than WriteTimeout and
// no later than a second after it, also when it asked to close with QUIT,
// and that a client reading slowly but steadily isn't.
func TestServerWriteTimeout(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("gnet's writes on Windows wait for the socket instead of queueing")
	}
	const write = 200 * time.Millisecond
	cc := newClosedConns()
	addr := serve(t, &Server{Closed: cc.closed, WriteTimeout: write})
	if err := cc.wait(t); err != nil { // serve's check
		t.Fatal(err)
	}
	// An 8 MiB reply is more than any default socket buffer takes.
	big := "BIG " + strconv.Itoa(8<<20) + "\r\n"
	for _, tt := range []struct{ name, req string }{
		{"no read", big},
		{"quit", big + "QUIT\r\n"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := dial(t, "unix", addr)
			start := time.Now()
			send(t, c, tt.req)
			// Closed is called without the client reading.
			err := cc.wait(t)
			if d := time.Since(start); d < write || d > write+time.Second {
				t.Fatalf("closed after %v, want from %v to %v", d, write, write+time.Second)
			}
			if !errors.Is(err, ErrWriteTimeout) {
				t.Fatalf("Closed got %v, want ErrWriteTimeout", err)
			}
		})
	}
	t.Run("slow reader", func(t *testing.T) {
		cc := newClosedConns()
		addr := serve(t, &Server{Closed: cc.closed, WriteTimeout: 300 * time.Millisecond})
		if err := cc.wait(t); err != nil { // serve's check
			t.Fatal(err)
		}
		c := dial(t, "unix", addr)
		const n = 2 << 20
		send(t, c, "BIG "+strconv.Itoa(n)+"\r\n")
		want := bulk(strings.Repeat("x", n))
		got := make([]byte, 0, len(want))
		buf := make([]byte, 64<<10)
		start := time.Now()
		for len(got) < len(want) {
			time.Sleep(50 * time.Millisecond)
			m, err := io.ReadFull(c, buf[:min(len(buf), len(want)-len(got))])
			if err != nil {
				t.Fatalf("after %d bytes: %v", len(got), err)
			}
			got = append(got, buf[:m]...)
		}
		if string(got) != want {
			t.Fatal("wrong reply")
		}
		if d := time.Since(start); d < time.Second {
			t.Fatalf("read the reply in %v, want over a second", d)
		}
		send(t, c, "PING\r\n")
		expect(t, c, "+PONG\r\n")
		select {
		case <-cc.ch:
			t.Fatal("Closed called for a client that reads")
		default:
		}
	})
}

// TestServerIdleTimeoutReplies checks that replies being sent count as
// activity for IdleTimeout, as in Redis: a client that sends nothing while
// it reads a large reply slowly, for many times IdleTimeout, isn't closed,
// with IdleTimeout alone or with WriteTimeout. And that a client that
// neither sends nor reads is closed with ErrIdleTimeout no sooner than
// IdleTimeout and no later than a second after it, although replies wait.
func TestServerIdleTimeoutReplies(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("gnet's writes on Windows wait for the socket instead of queueing")
	}
	const idle = 300 * time.Millisecond
	// An 8 MiB reply is more than any default socket buffer takes, so
	// replies wait on the server while the client reads the first 2 MiB.
	const n, slow = 8 << 20, 2 << 20
	big := "BIG " + strconv.Itoa(n) + "\r\n"
	for _, tt := range []struct {
		name  string
		write time.Duration
	}{
		{"idle", 0},
		{"idle and write", idle},
	} {
		t.Run("slow reader/"+tt.name, func(t *testing.T) {
			cc := newClosedConns()
			addr := serve(t, &Server{Closed: cc.closed, IdleTimeout: idle, WriteTimeout: tt.write})
			if err := cc.wait(t); err != nil { // serve's check
				t.Fatal(err)
			}
			c := dial(t, "unix", addr)
			send(t, c, big)
			want := bulk(strings.Repeat("x", n))
			got := make([]byte, 0, len(want))
			buf := make([]byte, 64<<10)
			for len(got) < slow {
				time.Sleep(50 * time.Millisecond)
				m, err := io.ReadFull(c, buf)
				if err != nil {
					t.Fatalf("after %d bytes: %v", len(got), err)
				}
				got = append(got, buf[:m]...)
			}
			rest := make([]byte, len(want)-len(got))
			if _, err := io.ReadFull(c, rest); err != nil {
				t.Fatalf("after %d bytes: %v", len(got), err)
			}
			if string(got)+string(rest) != want {
				t.Fatal("wrong reply")
			}
			send(t, c, "PING\r\n")
			expect(t, c, "+PONG\r\n")
			select {
			case <-cc.ch:
				t.Fatal("Closed called for a client that reads")
			default:
			}
		})
	}
	for _, tt := range []struct {
		name  string
		write time.Duration
	}{
		{"idle", 0},
		{"idle and write", time.Minute},
	} {
		t.Run("no read/"+tt.name, func(t *testing.T) {
			cc := newClosedConns()
			addr := serve(t, &Server{Closed: cc.closed, IdleTimeout: idle, WriteTimeout: tt.write})
			if err := cc.wait(t); err != nil { // serve's check
				t.Fatal(err)
			}
			c := dial(t, "unix", addr)
			start := time.Now()
			send(t, c, big)
			// Closed is called without the client reading.
			err := cc.wait(t)
			if d := time.Since(start); d < idle || d > idle+time.Second {
				t.Fatalf("closed after %v, want from %v to %v", d, idle, idle+time.Second)
			}
			if !errors.Is(err, ErrIdleTimeout) {
				t.Fatalf("Closed got %v, want ErrIdleTimeout", err)
			}
		})
	}
}

func TestServerClientClose(t *testing.T) {
	cc := newClosedConns()
	addr := serve(t, &Server{Closed: cc.closed})
	c := dial(t, "unix", addr)
	send(t, c, "PING\r\n")
	expect(t, c, "+PONG\r\n")
	_ = c.Close()
	if err := cc.wait(t); err != nil {
		t.Fatalf("Closed got %v, want nil", err)
	}
}

func TestServerAccept(t *testing.T) {
	cc := newClosedConns()
	var mu sync.Mutex
	n := 0
	addr := serve(t, &Server{
		Accept: func(conn *Conn) bool {
			if conn.RemoteAddr() == nil {
				t.Error("RemoteAddr is nil")
			}
			mu.Lock()
			defer mu.Unlock()
			n++
			if n%2 == 0 {
				conn.WriteError("ERR max clients")
				return false
			}
			conn.SetContext(100)
			return true
		},
		Closed: cc.closed,
	})
	// serve's own dial to check the server was up was the first.
	c := dial(t, "unix", addr)
	expect(t, c, "-ERR max clients\r\n")
	expectEOF(t, c)

	c = dial(t, "unix", addr)
	send(t, c, "INCR\r\n")
	expect(t, c, ":101\r\n")
	_ = c.Close()

	// Closed is called for the connections Accept let in: serve's and the
	// last one, not the rejected one.
	for range 2 {
		if err := cc.wait(t); err != nil {
			t.Fatalf("Closed got %v, want nil", err)
		}
	}
	select {
	case <-cc.ch:
		t.Fatal("Closed called for a rejected connection")
	case <-time.After(50 * time.Millisecond):
	}
}

func TestServerAcceptClose(t *testing.T) {
	addr := serve(t, &Server{
		Accept: func(conn *Conn) bool {
			conn.WriteString("bye")
			_ = conn.Close()
			return true
		},
	})
	c := dial(t, "unix", addr)
	expect(t, c, "+bye\r\n")
	expectEOF(t, c)
}

func TestServerShutdown(t *testing.T) {
	cc := newClosedConns()
	s := &Server{Closed: cc.closed}
	addr := serve(t, s)
	if err := cc.wait(t); err != nil { // serve's check
		t.Fatal(err)
	}
	c := dial(t, "unix", addr)
	send(t, c, "PING\r\n")
	expect(t, c, "+PONG\r\n")

	start := time.Now()
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 400*time.Millisecond {
		t.Errorf("Shutdown took %v", d)
	}
	expectEOF(t, c)
	if err := cc.wait(t); err != nil {
		t.Fatalf("Closed got %v, want nil", err)
	}
	if _, err := net.Dial("unix", addr); err == nil {
		t.Fatal("dial after Shutdown succeeded")
	}
	if err := s.ListenAndServe(); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("ListenAndServe after Shutdown: %v", err)
	}
}

func TestServerShutdownBeforeServe(t *testing.T) {
	s := &Server{Addr: "unix:///nonexistent/s.sock", Handler: testHandler}
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := s.ListenAndServe(); !errors.Is(err, ErrServerClosed) {
		t.Fatalf("ListenAndServe: %v, want ErrServerClosed", err)
	}
}

func TestServerErrors(t *testing.T) {
	// gnet removes a Unix socket's path, so the server refuses one that
	// isn't a socket.
	dir := t.TempDir()
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, addr := range []string{"unix://" + dir, "unix://" + file, "UNIX://" + file, "unix://" + file + "?x"} {
		err := (&Server{Addr: addr, Handler: testHandler}).ListenAndServe()
		if err == nil || !strings.Contains(err.Error(), "isn't a socket") {
			t.Errorf("ListenAndServe on %s: %v", addr, err)
		}
	}
	if _, err := os.Stat(file); err != nil {
		t.Errorf("the server removed %s: %v", file, err)
	}

	err := (&Server{Addr: "unix:///nonexistent/dir/s.sock", Handler: testHandler}).ListenAndServe()
	if err == nil || !strings.Contains(err.Error(), "/nonexistent/dir/s.sock") {
		t.Errorf("ListenAndServe on a bad path: %v", err)
	}

	s := &Server{}
	addr := serve(t, s)
	if err := s.ListenAndServe(); err == nil {
		t.Error("second ListenAndServe succeeded")
	}
	_ = addr
}

func TestServerTCP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	s := &Server{Addr: addr, Handler: testHandler, Multicore: true, TCPKeepAlive: time.Minute}
	start(t, s, "tcp", addr)
	c := dial(t, "tcp", addr)
	send(t, c, "PING\r\n")
	expect(t, c, "+PONG\r\n")
}

// TestServerRestartTCP checks that a server can listen again at once on
// the port of one that shut down with a client connected, which leaves the
// closed connection's port in TIME_WAIT.
func TestServerRestartTCP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	s := &Server{Addr: addr, Handler: testHandler}
	start(t, s, "tcp", addr)
	c := dial(t, "tcp", addr)
	send(t, c, "PING\r\n")
	expect(t, c, "+PONG\r\n")
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	start(t, &Server{Addr: addr, Handler: testHandler}, "tcp", addr)
}

// TestServerConcurrent runs many clients on several event loops at once.
func TestServerConcurrent(t *testing.T) {
	addr := serve(t, &Server{NumEventLoop: 4})
	var wg sync.WaitGroup
	for i := range 32 {
		wg.Go(func() {
			c, err := net.Dial("unix", addr)
			if err != nil {
				t.Error(err)
				return
			}
			defer func() { _ = c.Close() }()
			_ = c.SetDeadline(time.Now().Add(10 * time.Second))
			var req, want strings.Builder
			for j := range 100 {
				v := strconv.Itoa(i*1000 + j)
				req.WriteString(array("ECHO", v))
				want.WriteString(bulk(v))
			}
			for range 10 {
				if _, err := io.WriteString(c, req.String()); err != nil {
					t.Error(err)
					return
				}
				got := make([]byte, want.Len())
				if _, err := io.ReadFull(c, got); err != nil {
					t.Error(err)
					return
				}
				if string(got) != want.String() {
					t.Errorf("client %d: wrong replies", i)
					return
				}
			}
		})
	}
	wg.Wait()
}

// TestServerOptions checks the gnet options a Server's fields turn into.
func TestServerOptions(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	tests := []struct {
		name string
		s    *Server
		want gnet.Options
	}{
		{"zero", &Server{}, gnet.Options{ReuseAddr: runtime.GOOS != "windows", Ticker: true}},
		{"set", &Server{
			Multicore: true, ReusePort: true, NumEventLoop: 3,
			TCPKeepAlive: time.Minute, Logger: logger,
		}, gnet.Options{
			Multicore: true, ReusePort: true, NumEventLoop: 3,
			TCPKeepAlive: time.Minute, ReuseAddr: runtime.GOOS != "windows", Ticker: true,
		}},
	}
	for _, tt := range tests {
		var got gnet.Options
		for _, opt := range tt.s.options() {
			opt(&got)
		}
		g, ok := got.Logger.(gnetLogger)
		if !ok || g.l == nil {
			t.Errorf("%s: logger %#v", tt.name, got.Logger)
		}
		if tt.s.Logger != nil && g.l != tt.s.Logger {
			t.Errorf("%s: Server.Logger not used", tt.name)
		}
		got.Logger = nil
		if got != tt.want {
			t.Errorf("%s: options %+v, want %+v", tt.name, got, tt.want)
		}
	}
}

func TestProtoAddr(t *testing.T) {
	tests := []struct{ in, want string }{
		{"", "tcp://:6379"},
		{":7000", "tcp://:7000"},
		{"127.0.0.1:7000", "tcp://127.0.0.1:7000"},
		{"[::1]:7000", "tcp://[::1]:7000"},
		{"tcp4://0.0.0.0:7000", "tcp4://0.0.0.0:7000"},
		{"unix:///tmp/s.sock", "unix:///tmp/s.sock"},
	}
	for _, tt := range tests {
		if got := protoAddr(tt.in); got != tt.want {
			t.Errorf("protoAddr(%q) = %q, want %q", tt.in, got, tt.want)
		}
	}
}

// TestServerDefaultCommands checks that a Server with no Handler serves
// DefaultCommands, and that each connection gets the next ID.
func TestServerDefaultCommands(t *testing.T) {
	dir, err := os.MkdirTemp("", "redgcon")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "s.sock")
	start(t, &Server{Addr: "unix://" + path}, "unix", path) // its check takes ID 1

	c := dial(t, "unix", path)
	send(t, c, array("HELLO", "3")+array("COMMAND", "COUNT")+array("NOPE"))
	expect(t, c, "%7\r\n"+bulk("server")+bulk("redgcon")+bulk("version")+bulk("7.4.0")+
		bulk("proto")+":3\r\n"+bulk("id")+":2\r\n"+bulk("mode")+bulk("standalone")+
		bulk("role")+bulk("master")+bulk("modules")+"*0\r\n")
	n := len(DefaultCommands.sorted)
	expect(t, c, ":"+strconv.Itoa(n)+"\r\n")
	expect(t, c, "-ERR unknown command 'NOPE', with args beginning with: \r\n")

	c2 := dial(t, "unix", path)
	send(t, c2, array("HELLO"))
	expect(t, c2, "*14\r\n"+bulk("server")+bulk("redgcon")+bulk("version")+bulk("7.4.0")+
		bulk("proto")+":2\r\n"+bulk("id")+":3\r\n")
}
