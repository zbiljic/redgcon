package redgcon

import (
	"bytes"
	"errors"
	"net"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"weak"

	"github.com/panjf2000/gnet/v2"

	"github.com/zbiljic/redgcon/keyspace"
)

// fakeConn is the part of a gnet.Conn that OnTraffic uses. in holds the
// bytes received and not yet discarded, as gnet keeps them between reads,
// and out the bytes written. read counts the bytes handed out by Peek and
// Read, the work gnet does to give OnTraffic its input.
type fakeConn struct {
	gnet.Conn // nil: any other method panics
	ctx       any
	in, out   []byte
	writes    int
	peeks     int
	read      int
	writeErr  error // returned by Write, which then writes nothing
	outbound  int   // what OutboundBuffered says gnet has yet to send
	wakes     int
}

func (f *fakeConn) Context() any         { return f.ctx }
func (f *fakeConn) SetContext(v any)     { f.ctx = v }
func (f *fakeConn) RemoteAddr() net.Addr { return nil }

func (f *fakeConn) InboundBuffered() int  { return len(f.in) }
func (f *fakeConn) OutboundBuffered() int { return f.outbound }

func (f *fakeConn) Wake(gnet.AsyncCallback) error {
	f.wakes++
	return nil
}

func (f *fakeConn) Peek(n int) ([]byte, error) {
	if n != -1 {
		panic("Peek: only -1 is expected")
	}
	f.peeks++
	f.read += len(f.in)
	return f.in, nil
}

func (f *fakeConn) Read(p []byte) (int, error) {
	n := copy(p, f.in)
	f.in = f.in[:copy(f.in, f.in[n:])]
	f.read += n
	return n, nil
}

func (f *fakeConn) Discard(n int) (int, error) {
	// gnet's Discard(0) drops everything, so OnTraffic must not call it.
	if n <= 0 || n > len(f.in) {
		panic("Discard: bad count")
	}
	// Move what is left to the front, so the buffer is reused as gnet's
	// is, rather than shrinking until appending to it allocates.
	f.in = f.in[:copy(f.in, f.in[n:])]
	return n, nil
}

func (f *fakeConn) Write(b []byte) (int, error) {
	if f.writeErr != nil {
		return 0, f.writeErr
	}
	f.out = append(f.out, b...)
	f.writes++
	return len(b), nil
}

// open opens a fake connection on a new events for s.
func open(t testing.TB, s *Server) (*events, *fakeConn) {
	t.Helper()
	if s.Handler == nil {
		s.Handler = testHandler
	}
	e := &events{srv: s, handler: s.Handler}
	f := &fakeConn{}
	if out, action := e.OnOpen(f); len(out) > 0 || action != gnet.None {
		t.Fatalf("OnOpen: %q, %v", out, action)
	}
	return e, f
}

// receive adds b to the connection's input and runs OnTraffic.
func (f *fakeConn) receive(e *events, b string) gnet.Action {
	f.in = append(f.in, b...)
	return e.OnTraffic(f)
}

// TestOnTrafficSplit splits a pipeline at every byte: the first read gets
// the bytes before the cut, the second the rest.
func TestOnTrafficSplit(t *testing.T) {
	req := array("ECHO", "hello") + "ECHO \"a b\" c\r\n" + "\r\n" + array("PING") + "PING\r\n"
	// testHandler's ECHO replies with the first argument and ignores the
	// rest.
	want := bulk("hello") + bulk("a b") + "+PONG\r\n+PONG\r\n"
	for i := range len(req) + 1 {
		e, f := open(t, &Server{})
		if a := f.receive(e, req[:i]); a != gnet.None {
			t.Fatalf("cut %d: first read: action %v", i, a)
		}
		if a := f.receive(e, req[i:]); a != gnet.None {
			t.Fatalf("cut %d: second read: action %v", i, a)
		}
		if string(f.out) != want || len(f.in) != 0 {
			t.Fatalf("cut %d: wrote %q, left %q", i, f.out, f.in)
		}
	}
}

// TestOnTrafficFlush checks that replies are sent in chunks of about
// flushSize while a large pipeline is handled, not all at the end.
func TestOnTrafficFlush(t *testing.T) {
	e, f := open(t, &Server{})
	v := strings.Repeat("v", 1000)
	const n = 100
	f.receive(e, strings.Repeat(array("ECHO", v), n))
	if want := strings.Repeat(bulk(v), n); string(f.out) != want {
		t.Fatalf("wrong replies: %d bytes, want %d", len(f.out), len(want))
	}
	// A write goes out each time flushSize bytes are waiting, and the rest
	// at the end.
	per := (flushSize + len(bulk(v)) - 1) / len(bulk(v))
	if want := (n + per - 1) / per; f.writes != want {
		t.Fatalf("%d writes, want %d", f.writes, want)
	}
}

// TestOnTrafficBatch checks that the replies to a pipeline that fits in
// flushSize go out in one write.
func TestOnTrafficBatch(t *testing.T) {
	e, f := open(t, &Server{})
	f.receive(e, strings.Repeat("PING\r\n", 100))
	if f.writes != 1 || string(f.out) != strings.Repeat("+PONG\r\n", 100) {
		t.Fatalf("%d writes of %q", f.writes, f.out)
	}
}

// TestOnTrafficWriteError checks that a failed write closes the connection,
// whether it happens while a large pipeline is handled or at its end.
func TestOnTrafficWriteError(t *testing.T) {
	for _, req := range []string{
		"PING\r\n",
		"BIG 100000\r\nPING\r\n",
	} {
		e, f := open(t, &Server{})
		f.writeErr = net.ErrClosed
		if a := f.receive(e, req); a != gnet.Close {
			t.Errorf("%q: action %v, want Close", req, a)
		}
	}
}

// TestOnTrafficOutputLimit checks that a connection closes with
// ErrOutputLimit once more than MaxOutputBuffer bytes wait to be sent,
// also one that is closing and would otherwise wait for them to be sent,
// and never when the limit is zero.
func TestOnTrafficOutputLimit(t *testing.T) {
	tests := []struct {
		name, req string
		max       int
		outbound  int
		action    gnet.Action
		err       error
	}{
		{"over", "PING\r\n", 100, 101, gnet.Close, ErrOutputLimit},
		{"at", "PING\r\n", 100, 100, gnet.None, nil},
		{"no limit", "PING\r\n", 0, 1 << 30, gnet.None, nil},
		{"quit", "QUIT\r\n", 100, 101, gnet.Close, ErrOutputLimit},
		{"protocol error", "*1\r\n$x\r\n", 100, 101, gnet.Close, ErrOutputLimit},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			e, f := open(t, &Server{MaxOutputBuffer: tt.max})
			c := f.ctx.(*Conn)
			f.outbound = tt.outbound
			if a := f.receive(e, tt.req); a != tt.action {
				t.Fatalf("action %v, want %v", a, tt.action)
			}
			if !errors.Is(c.err, tt.err) {
				t.Fatalf("err %v, want %v", c.err, tt.err)
			}
		})
	}
}

// TestOnTrafficReplyBuffer checks that the reply buffer is kept for the
// next read unless it grew past keptReplyCap.
func TestOnTrafficReplyBuffer(t *testing.T) {
	e, f := open(t, &Server{})
	c := f.ctx.(*Conn)
	f.receive(e, "ECHO hello\r\n")
	if cap(c.w.Bytes()) == 0 {
		t.Fatal("small reply buffer dropped")
	}
	f.receive(e, "BIG 100000\r\n")
	if got := cap(c.w.Bytes()); got != 0 {
		t.Fatalf("large reply buffer kept: cap %d", got)
	}
	if len(f.out) != len(bulk("hello"))+len(bulk(strings.Repeat("x", 100000))) {
		t.Fatalf("wrote %d bytes", len(f.out))
	}
}

// TestOnTrafficLargeValue sends a large value in many reads and checks that
// the server takes each byte from gnet's buffers about once.
func TestOnTrafficLargeValue(t *testing.T) {
	e, f := open(t, &Server{})
	v := strings.Repeat("v", 1<<20)
	req := array("PING") + array("ECHO", v) + array("PING")
	const chunk = 64 << 10
	for i := 0; i < len(req); i += chunk {
		f.receive(e, req[i:min(i+chunk, len(req))])
	}
	if want := "+PONG\r\n" + bulk(v) + "+PONG\r\n"; string(f.out) != want || len(f.in) != 0 {
		t.Fatalf("wrote %d bytes, left %d", len(f.out), len(f.in))
	}
	if f.read > 2*len(req) {
		t.Fatalf("read %d bytes of a %d-byte request", f.read, len(req))
	}
}

// TestOnTrafficManyArgs sends a request of many small arguments in many
// reads and checks that the server takes each byte from gnet's buffers
// about once, rather than all it has buffered at every read.
func TestOnTrafficManyArgs(t *testing.T) {
	e, f := open(t, &Server{Handler: func(conn *Conn, args [][]byte) {
		conn.WriteInt(len(args))
	}})
	const n = 20000
	arg := "$100\r\n" + strings.Repeat("v", 100) + "\r\n"
	req := "*" + strconv.Itoa(n) + "\r\n" + strings.Repeat(arg, n)
	const chunk = 4 << 10
	for i := 0; i < len(req); i += chunk {
		f.receive(e, req[i:min(i+chunk, len(req))])
	}
	if want := ":" + strconv.Itoa(n) + "\r\n"; string(f.out) != want || len(f.in) != 0 {
		t.Fatalf("wrote %q, left %d", f.out, len(f.in))
	}
	if f.read > 2*len(req) {
		t.Fatalf("read %d bytes of a %d-byte request", f.read, len(req))
	}
	if c := f.ctx.(*Conn); c.in != nil {
		t.Fatalf("kept an input buffer of %d bytes", cap(c.in))
	}
}

// TestOnTrafficDropsLargeInput checks that once a large split request is
// handled, nothing keeps the buffer that held it alive: not the
// connection, nor the parser's arguments, which point into it.
func TestOnTrafficDropsLargeInput(t *testing.T) {
	var arg weak.Pointer[byte]
	e, f := open(t, &Server{Handler: func(conn *Conn, args [][]byte) {
		arg = weak.Make(&args[1][0])
		conn.WriteInt(len(args))
	}})
	req := array("SET", "k", strings.Repeat("v", 4*keptInputCap))
	const chunk = 4 << 10
	for i := 0; i < len(req); i += chunk {
		f.receive(e, req[i:min(i+chunk, len(req))])
	}
	if string(f.out) != ":3\r\n" {
		t.Fatalf("wrote %q", f.out)
	}
	runtime.GC()
	if arg.Value() != nil {
		t.Fatal("the buffer of a handled request is still reachable")
	}
	runtime.KeepAlive(f) // and through it the Conn and its parser
}

// TestOnTrafficLargeValueLast checks that a large value is handled when its
// last byte arrives, with nothing after it.
func TestOnTrafficLargeValueLast(t *testing.T) {
	e, f := open(t, &Server{})
	v := strings.Repeat("v", 100000)
	req := array("ECHO", v)
	f.receive(e, req[:1000])
	f.receive(e, req[1000:])
	if string(f.out) != bulk(v) || len(f.in) != 0 {
		t.Fatalf("wrote %d bytes, left %d", len(f.out), len(f.in))
	}
}

// TestOnOpenGreeting checks that replies Accept writes are sent once, by
// OnOpen, and not again with the replies to the first read.
func TestOnOpenGreeting(t *testing.T) {
	e := &events{srv: &Server{Accept: func(c *Conn) bool {
		c.WriteString("HELLO")
		return true
	}}, handler: testHandler}
	f := &fakeConn{}
	if out, action := e.OnOpen(f); string(out) != "+HELLO\r\n" || action != gnet.None {
		t.Fatalf("OnOpen: %q, %v", out, action)
	}
	f.receive(e, "PING\r\n")
	if string(f.out) != "+PONG\r\n" {
		t.Fatalf("wrote %q", f.out)
	}
}

// TestOnOpenRefused checks that a connection Accept refuses with a reply
// closes once gnet has sent the reply, which it does after OnOpen.
func TestOnOpenRefused(t *testing.T) {
	refuse := func(reply string) *events {
		return &events{srv: &Server{Accept: func(c *Conn) bool {
			if reply != "" {
				c.WriteError(reply)
			}
			return false
		}}, handler: testHandler}
	}
	f := &fakeConn{}
	if out, action := refuse("").OnOpen(f); len(out) != 0 || action != gnet.Close {
		t.Fatalf("OnOpen with no reply: %q, %v", out, action)
	}
	e := refuse("ERR max clients")
	f = &fakeConn{outbound: 1}
	if out, action := e.OnOpen(f); string(out) != "-ERR max clients\r\n" || action != gnet.None || f.wakes != 1 {
		t.Fatalf("OnOpen: %q, %v, %d wakes", out, action, f.wakes)
	}
	if a := f.receive(e, "PING\r\n"); a != gnet.None || len(f.in) != 0 || len(f.out) != 0 {
		t.Fatalf("action %v, left %q, wrote %q: want the PING dropped", a, f.in, f.out)
	}
	f.outbound = 0
	if a := e.OnTraffic(f); a != gnet.Close {
		t.Fatalf("action %v once sent, want Close", a)
	}
}

// TestOnClose checks that OnClose drops the connection's context, so a gnet
// connection reused for another client doesn't keep it.
func TestOnClose(t *testing.T) {
	e, f := open(t, &Server{})
	e.OnClose(f, nil)
	if f.ctx != nil {
		t.Fatalf("context %v after OnClose", f.ctx)
	}
}

// TestOnBootShutdown checks that an engine booting after Shutdown stops at
// once.
func TestOnBootShutdown(t *testing.T) {
	e := &events{srv: &Server{shutdown: true}}
	if a := e.OnBoot(gnet.Engine{}); a != gnet.Shutdown {
		t.Fatalf("action %v, want Shutdown", a)
	}
	e = &events{srv: &Server{}}
	if a := e.OnBoot(gnet.Engine{}); a != gnet.None {
		t.Fatalf("action %v, want None", a)
	}
}

func TestOnTrafficClose(t *testing.T) {
	e, f := open(t, &Server{})
	if a := f.receive(e, "PING\r\nQUIT\r\nPING\r\n"); a != gnet.Close {
		t.Fatalf("action %v, want Close", a)
	}
	if string(f.out) != "+PONG\r\n+OK\r\n" {
		t.Fatalf("wrote %q", f.out)
	}
	if string(f.in) != "PING\r\n" {
		t.Fatalf("left %q, want the PING after QUIT", f.in)
	}
}

// TestOnTrafficCloseQueued checks that a connection closing with replies
// gnet has yet to send stays open, dropping requests, until OnTick wakes
// it after they are sent.
func TestOnTrafficCloseQueued(t *testing.T) {
	e, f := open(t, &Server{})
	e.ks = keyspace.New()
	f.outbound = 1
	if a := f.receive(e, "QUIT\r\n"); a != gnet.None {
		t.Fatalf("action %v with replies queued, want None", a)
	}
	if a := f.receive(e, "PING\r\n"); a != gnet.None || len(f.in) != 0 {
		t.Fatalf("action %v, left %q: want None and the PING dropped", a, f.in)
	}
	e.OnTick()
	if f.wakes != 1 {
		t.Fatalf("OnTick woke the connection %d times, want 1", f.wakes)
	}
	f.outbound = 0
	if a := e.OnTraffic(f); a != gnet.Close {
		t.Fatalf("action %v once sent, want Close", a)
	}
	if string(f.out) != "+OK\r\n" {
		t.Fatalf("wrote %q", f.out)
	}
	e.OnClose(f, nil)
	e.OnTick()
	if f.wakes != 1 {
		t.Fatal("OnTick woke a closed connection")
	}
}

func TestOnTrafficNoContext(t *testing.T) {
	e := &events{srv: &Server{}, handler: testHandler}
	if a := e.OnTraffic(&fakeConn{in: []byte("PING\r\n")}); a != gnet.Close {
		t.Fatalf("action %v, want Close", a)
	}
}

var (
	cmdPing = []byte("PING")
	cmdEcho = []byte("ECHO")
	cmdGet  = []byte("GET")
)

// benchValues is the data benchHandler's GET reads.
var benchValues = map[string][]byte{"key": bytes.Repeat([]byte{'v'}, 100)}

// benchHandler answers PING, ECHO and GET without allocating.
func benchHandler(conn *Conn, args [][]byte) {
	switch name := args[0]; {
	case bytes.EqualFold(name, cmdPing):
		conn.WriteString("PONG")
	case bytes.EqualFold(name, cmdEcho) && len(args) == 2:
		conn.WriteBulk(args[1])
	case bytes.EqualFold(name, cmdGet) && len(args) == 2:
		if v, ok := benchValues[string(args[1])]; ok {
			conn.WriteBulk(v)
		} else {
			conn.WriteNull()
		}
	default:
		conn.WriteError("ERR unknown command")
	}
}

// trafficLoads are the requests the allocation test and BenchmarkOnTraffic
// send in one read.
var trafficLoads = []struct {
	name string
	req  string
}{
	{"ping", array("PING")},
	{"get", array("GET", "key")},
	{"inline", "GET key\r\n"},
	{"pipeline100", strings.Repeat(array("GET", "key"), 50) + strings.Repeat(array("ECHO", strings.Repeat("e", 64)), 50)},
}

func TestOnTrafficNoAllocs(t *testing.T) {
	for _, l := range trafficLoads {
		t.Run(l.name, func(t *testing.T) {
			e, f := open(t, &Server{Handler: benchHandler})
			req := []byte(l.req)
			run := func() {
				f.in = append(f.in[:0], req...)
				f.out = f.out[:0]
				e.OnTraffic(f)
			}
			run() // grow the buffers
			zeroAllocs(t, run)
		})
	}
	t.Run("split", func(t *testing.T) {
		e, f := open(t, &Server{Handler: benchHandler})
		req := []byte(trafficLoads[3].req)
		run := func() {
			f.out = f.out[:0]
			for i := 0; i < len(req); i += 7 {
				f.in = append(f.in, req[i:min(i+7, len(req))]...)
				e.OnTraffic(f)
			}
			f.in = f.in[:0]
		}
		run()
		zeroAllocs(t, run)
	})
}

// zeroAllocs fails t when f allocates in any of 100 calls. It counts them
// as one run because AllocsPerRun rounds the average per run down, which
// would hide an allocation that happens once every few calls. The race
// detector allocates for its own bookkeeping, so under it the check is
// skipped.
func zeroAllocs(t *testing.T, f func()) {
	t.Helper()
	if raceEnabled {
		t.Skip("the race detector allocates")
	}
	n := testing.AllocsPerRun(1, func() {
		for range 100 {
			f()
		}
	})
	if n != 0 {
		t.Fatalf("%v allocations in 100 calls, want 0", n)
	}
}

// BenchmarkOnTraffic measures parsing, dispatch and encoding for one read,
// without the network.
func BenchmarkOnTraffic(b *testing.B) {
	for _, l := range trafficLoads {
		b.Run(l.name, func(b *testing.B) {
			e, f := open(b, &Server{Handler: benchHandler})
			req := []byte(l.req)
			b.SetBytes(int64(len(req)))
			b.ReportAllocs()
			for b.Loop() {
				f.in = append(f.in[:0], req...)
				f.out = f.out[:0]
				e.OnTraffic(f)
			}
		})
	}
}
