package redgcon

import (
	"bytes"
	"errors"
	"net"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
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

// clock drives OnTick by hand for a connection's timeouts.
type clock struct {
	t   *testing.T
	e   *events
	now time.Duration
}

// newClock returns a clock for e and ticks once, at 1s, which starts the
// timers of the connections open.
func newClock(t *testing.T, e *events) *clock {
	e.ks = keyspace.New()
	k := &clock{t: t, e: e, now: time.Second}
	e.tick(k.read)
	return k
}

func (k *clock) read() int64 { return int64(k.now) }

// advance moves the clock on by d and ticks.
func (k *clock) advance(d time.Duration) {
	k.now += d
	k.e.tick(k.read)
}

// TestOnTrafficIdleTimeout checks that OnTick wakes a connection on which
// nothing has arrived for IdleTimeout, which then closes with
// ErrIdleTimeout, and not before, even when a wake-up finds a request
// that is only partly here.
func TestOnTrafficIdleTimeout(t *testing.T) {
	const idle = 200 * time.Millisecond
	for _, partial := range []string{"", "*1\r\n$4\r\nPI"} {
		e, f := open(t, &Server{IdleTimeout: idle})
		c := f.ctx.(*Conn)
		k := newClock(t, e)
		k.advance(100 * time.Millisecond)
		if a := f.receive(e, "PING\r\n"+partial); a != gnet.None {
			t.Fatalf("action %v, want None", a)
		}
		// The sweep after the read starts the idle time; that is at most
		// a sweep after it, so it never ends early.
		k.advance(100 * time.Millisecond)
		k.advance(100 * time.Millisecond)
		if a := e.OnTraffic(f); a != gnet.None || f.wakes != 0 {
			t.Fatalf("%q: action %v, %d wakes before the timeout", partial, a, f.wakes)
		}
		k.advance(100 * time.Millisecond)
		if f.wakes != 1 {
			t.Fatalf("%q: %d wakes, want 1", partial, f.wakes)
		}
		// The first wake-up past the timeout only notes it, as do others
		// queued with it; one at least a sweep later closes.
		for range 2 {
			if a := e.OnTraffic(f); a != gnet.None {
				t.Fatalf("%q: action %v on a wake-up just past the timeout, want None", partial, a)
			}
		}
		k.advance(100 * time.Millisecond)
		if a := e.OnTraffic(f); a != gnet.None {
			t.Fatalf("%q: action %v on the next tick, which may be moments later, want None", partial, a)
		}
		k.advance(100 * time.Millisecond)
		if f.wakes != 3 {
			t.Fatalf("%q: %d wakes, want 3", partial, f.wakes)
		}
		if a := e.OnTraffic(f); a != gnet.Close || c.err != ErrIdleTimeout {
			t.Fatalf("%q: action %v, err %v, want Close and ErrIdleTimeout", partial, a, c.err)
		}
		e.OnClose(f, nil)
		if len(e.timers) != 0 {
			t.Fatal("OnClose left the timer")
		}
	}
}

// TestOnTrafficIdleActive checks that a connection that receives a request
// every sweep isn't timed out, and that bytes arriving between the sweep
// and the wake-up keep it open.
func TestOnTrafficIdleActive(t *testing.T) {
	e, f := open(t, &Server{IdleTimeout: 200 * time.Millisecond})
	k := newClock(t, e)
	for range 10 {
		k.advance(100 * time.Millisecond)
		if a := f.receive(e, "PING\r\n"); a != gnet.None {
			t.Fatalf("action %v, want None", a)
		}
	}
	if f.wakes != 0 {
		t.Fatalf("%d wakes", f.wakes)
	}
	// The last read came after the sweep, so the idle time starts at the
	// next one.
	k.advance(200 * time.Millisecond)
	k.advance(100 * time.Millisecond)
	if f.wakes != 0 {
		t.Fatalf("%d wakes before the timeout", f.wakes)
	}
	k.advance(100 * time.Millisecond)
	if f.wakes != 1 {
		t.Fatalf("%d wakes, want 1", f.wakes)
	}
	// A request arrives before the wake-up runs.
	if a := f.receive(e, "PING\r\n"); a != gnet.None {
		t.Fatalf("action %v, want None", a)
	}
	if a := e.OnTraffic(f); a != gnet.None {
		t.Fatalf("action %v on the wake-up after a read, want None", a)
	}
}

// TestOnTrafficIdleTrickle checks that a request arriving a few bytes at a
// time, every 300 ms for many times IdleTimeout, keeps the connection open
// while it waits in c.in: each read counts, however little it brings next
// to what is already there. Then no sweep finds it due; the wake-ups it
// would get if a read went uncounted are run, and would close it.
// It covers a large value, which waits until it is all here, and many
// arguments, which are parsed as they arrive.
func TestOnTrafficIdleTrickle(t *testing.T) {
	reqs := map[string]string{
		"large value": "*1\r\n$200\r\n" + strings.Repeat("v", 200) + "\r\n",
		"many args":   "*30\r\n" + strings.Repeat("$1\r\na\r\n", 30),
	}
	for name, req := range reqs {
		e, f := open(t, &Server{
			IdleTimeout: time.Second,
			Handler:     func(conn *Conn, args [][]byte) { conn.WriteInt(len(args)) },
		})
		c := f.ctx.(*Conn)
		k := newClock(t, e)
		const piece = 3
		for i := 0; i < len(req); i += piece {
			for range 3 {
				k.advance(100 * time.Millisecond)
				for f.wakes > 0 {
					f.wakes--
					if a := e.OnTraffic(f); a != gnet.None {
						t.Fatalf("%s: action %v, err %v on a wake-up at byte %d", name, a, c.err, i)
					}
				}
			}
			if a := f.receive(e, req[i:min(i+piece, len(req))]); a != gnet.None {
				t.Fatalf("%s: action %v, err %v at byte %d", name, a, c.err, i)
			}
			if i+piece < len(req) && (len(c.in) == 0 || len(f.in) != 0) {
				t.Fatalf("%s: at byte %d, c.in holds %d and gnet %d", name, i, len(c.in), len(f.in))
			}
		}
		if string(f.out) != ":1\r\n" && string(f.out) != ":30\r\n" {
			t.Fatalf("%s: wrote %q", name, f.out)
		}
	}
}

// TestOnTrafficWriteTimeout checks that a connection whose replies stay
// queued with none sent for WriteTimeout closes with ErrWriteTimeout,
// that sending some of them restarts the time, and that a connection that
// is closing, which waits for its replies to be sent, is timed out too.
func TestOnTrafficWriteTimeout(t *testing.T) {
	const write = 200 * time.Millisecond
	for _, req := range []string{"PING\r\n", "QUIT\r\n"} {
		e, f := open(t, &Server{WriteTimeout: write})
		c := f.ctx.(*Conn)
		k := newClock(t, e)
		f.outbound = 1000
		if a := f.receive(e, req); a != gnet.None {
			t.Fatalf("%q: action %v, want None", req, a)
		}
		// Every sweep wakes it while replies wait, to see whether they
		// are being sent.
		step := func(want gnet.Action) {
			t.Helper()
			wakes := f.wakes
			k.advance(100 * time.Millisecond)
			if f.wakes != wakes+1 && !c.closing {
				t.Fatalf("%q at %v: not woken", req, k.now)
			}
			if a := e.OnTraffic(f); a != want {
				t.Fatalf("%q at %v: action %v, want %v", req, k.now, a, want)
			}
		}
		step(gnet.None) // the time starts
		step(gnet.None)
		f.outbound = 900 // some were sent
		step(gnet.None)
		step(gnet.None) // the time starts again
		step(gnet.None)
		step(gnet.None) // timed out, to be confirmed a sweep later
		step(gnet.None)
		step(gnet.Close)
		if c.err != ErrWriteTimeout {
			t.Fatalf("%q: err %v, want ErrWriteTimeout", req, c.err)
		}
	}
}

// TestOnTrafficTimeoutLateLoop checks that a connection found timed out
// isn't closed if bytes arrive, or replies are sent, before the next
// sweep: after a handler held the loop up, gnet may run the wake-up before
// the read or write that waited meanwhile.
func TestOnTrafficTimeoutLateLoop(t *testing.T) {
	t.Run("idle", func(t *testing.T) {
		e, f := open(t, &Server{IdleTimeout: 200 * time.Millisecond})
		k := newClock(t, e)
		for range 4 {
			k.advance(100 * time.Millisecond)
		}
		if a := e.OnTraffic(f); a != gnet.None || f.wakes == 0 {
			t.Fatalf("action %v, %d wakes: want the timeout noted", a, f.wakes)
		}
		f.receive(e, "PING\r\n") // the read that waited
		k.advance(100 * time.Millisecond)
		if a := e.OnTraffic(f); a != gnet.None {
			t.Fatalf("action %v after a read, want None", a)
		}
	})
	t.Run("idle sent", func(t *testing.T) {
		e, f := open(t, &Server{IdleTimeout: 200 * time.Millisecond})
		k := newClock(t, e)
		f.outbound = 1000
		f.receive(e, "PING\r\n")
		for range 4 {
			k.advance(100 * time.Millisecond)
		}
		if a := e.OnTraffic(f); a != gnet.None || f.wakes == 0 {
			t.Fatalf("action %v, %d wakes: want the timeout noted", a, f.wakes)
		}
		// Replies sent before a look that would confirm the timeout.
		f.outbound = 500
		k.advance(100 * time.Millisecond)
		k.advance(100 * time.Millisecond)
		if a := e.OnTraffic(f); a != gnet.None {
			t.Fatalf("action %v after replies were sent, want None", a)
		}
	})
	t.Run("write", func(t *testing.T) {
		e, f := open(t, &Server{WriteTimeout: 200 * time.Millisecond})
		k := newClock(t, e)
		f.outbound = 1000
		f.receive(e, "PING\r\n")
		for range 3 {
			k.advance(100 * time.Millisecond)
		}
		if a := e.OnTraffic(f); a != gnet.None {
			t.Fatalf("action %v, want the timeout noted", a)
		}
		f.outbound = 500 // the write that waited
		k.advance(100 * time.Millisecond)
		if a := e.OnTraffic(f); a != gnet.None {
			t.Fatalf("action %v after replies were sent, want None", a)
		}
	})
}

// TestOnTrafficWriteSent checks that once the replies are sent, the write
// time stops and OnTick stops waking the connection.
func TestOnTrafficWriteSent(t *testing.T) {
	e, f := open(t, &Server{WriteTimeout: 200 * time.Millisecond})
	k := newClock(t, e)
	f.outbound = 1000
	f.receive(e, "PING\r\n")
	for range 5 {
		k.advance(100 * time.Millisecond)
		f.outbound -= 100
		if a := e.OnTraffic(f); a != gnet.None {
			t.Fatalf("action %v while replies are sent, want None", a)
		}
	}
	f.outbound = 0
	if a := e.OnTraffic(f); a != gnet.None {
		t.Fatalf("action %v, want None", a)
	}
	wakes := f.wakes
	for range 5 {
		k.advance(100 * time.Millisecond)
	}
	if f.wakes != wakes {
		t.Fatalf("%d wakes with no replies waiting", f.wakes-wakes)
	}
}

// TestOnTrafficIdleSending checks that replies being sent count as
// activity for IdleTimeout, alone or with WriteTimeout: every sweep wakes
// a connection whose replies wait, to see whether some were sent, and
// keeps it open while they are. Once they stop being sent, it closes with
// ErrIdleTimeout, no sooner than IdleTimeout after the last were sent.
func TestOnTrafficIdleSending(t *testing.T) {
	const idle = 200 * time.Millisecond
	for _, write := range []time.Duration{0, time.Minute} {
		e, f := open(t, &Server{IdleTimeout: idle, WriteTimeout: write})
		c := f.ctx.(*Conn)
		k := newClock(t, e)
		f.outbound = 1000
		f.receive(e, "PING\r\n")
		// Run OnTraffic for each wake-up, as gnet would.
		pump := func() gnet.Action {
			for ; f.wakes > 0; f.wakes-- {
				if a := e.OnTraffic(f); a != gnet.None {
					return a
				}
			}
			return gnet.None
		}
		for range 10 {
			k.advance(100 * time.Millisecond)
			if f.wakes == 0 {
				t.Fatalf("write %v at %v: not woken while replies wait", write, k.now)
			}
			f.outbound -= 50 // the client reads some
			if a := pump(); a != gnet.None {
				t.Fatalf("write %v at %v: action %v, err %v while replies are sent", write, k.now, a, c.err)
			}
		}
		// The client stops reading; the loop saw the last replies sent.
		last := k.now
		a := gnet.None
		for a == gnet.None && k.now < last+idle+time.Second {
			k.advance(100 * time.Millisecond)
			a = pump()
		}
		if a != gnet.Close || c.err != ErrIdleTimeout {
			t.Fatalf("write %v: action %v, err %v, want Close and ErrIdleTimeout", write, a, c.err)
		}
		if d := k.now - last; d < idle {
			t.Fatalf("write %v: closed %v after the last replies were sent, want at least %v", write, d, idle)
		}
	}
}

// TestOnTrafficSentThenQueued checks that replies sent before the loop
// looks are noted although the handler then queues more than were sent.
func TestOnTrafficSentThenQueued(t *testing.T) {
	e, f := open(t, &Server{
		IdleTimeout: 200 * time.Millisecond,
		Handler: func(conn *Conn, _ [][]byte) {
			conn.WriteString("PONG")
			// gnet queues it behind the replies waiting.
			conn.gc.(*fakeConn).outbound += 2000
		},
	})
	tm := f.ctx.(*Conn).tm
	k := newClock(t, e)
	f.outbound = 1000
	f.receive(e, "PING\r\n") // 3000 wait
	k.advance(100 * time.Millisecond)
	if tm.sent.Load() {
		t.Fatal("sent set with no replies sent")
	}
	f.outbound = 2500        // 500 sent
	f.receive(e, "PING\r\n") // and 2000 more queued: 4500 wait
	if f.outbound != 4500 || !tm.sent.Load() {
		t.Fatalf("%d waiting, sent %v, want 4500 and set", f.outbound, tm.sent.Load())
	}
}

// TestOnTrafficWriteTimeoutGreeting checks that what Accept writes is
// timed too: a client that never reads it nor sends anything is closed
// with ErrWriteTimeout, and once it is sent the connection isn't woken.
func TestOnTrafficWriteTimeoutGreeting(t *testing.T) {
	for _, sent := range []bool{false, true} {
		e := &events{srv: &Server{
			WriteTimeout: 200 * time.Millisecond,
			Accept: func(c *Conn) bool {
				c.WriteString("HELLO")
				return true
			},
		}, handler: testHandler}
		f := &fakeConn{}
		out, _ := e.OnOpen(f)
		if !sent {
			f.outbound = len(out) // gnet queued it all
		}
		c := f.ctx.(*Conn)
		k := newClock(t, e)
		// Run OnTraffic for each wake-up, as gnet would.
		a, handled := gnet.None, 0
		for range 5 {
			for ; handled < f.wakes && a == gnet.None; handled++ {
				a = e.OnTraffic(f)
			}
			k.advance(100 * time.Millisecond)
		}
		switch {
		case sent && (f.wakes != 1 || a != gnet.None):
			t.Fatalf("greeting sent: %d wakes, action %v, want 1 wake-up and None", f.wakes, a)
		case !sent && (a != gnet.Close || c.err != ErrWriteTimeout):
			t.Fatalf("greeting unread: action %v, err %v, want Close and ErrWriteTimeout", a, c.err)
		}
	}
}

// TestTimerSweepClock checks that a sweep reads the clock for a read it
// finds after it started, rather than using its start time, which would
// date the read too early and could time the connection out early.
func TestTimerSweepClock(t *testing.T) {
	e, f := open(t, &Server{IdleTimeout: 200 * time.Millisecond, WriteTimeout: 200 * time.Millisecond})
	k := newClock(t, e)
	f.outbound = 1000
	f.receive(e, "PING\r\n")
	start := k.now + 100*time.Millisecond
	calls := 0
	e.tick(func() int64 {
		calls++
		if calls == 1 {
			return int64(start)
		}
		return int64(start + 150*time.Millisecond) // the sweep ran late
	})
	tm := f.ctx.(*Conn).tm
	want := int64(start + 150*time.Millisecond)
	if got := tm.idleSince.Load(); got != want {
		t.Fatalf("idleSince %v, want %v", time.Duration(got), time.Duration(want))
	}
	if got := tm.stalled.Load(); got != want {
		t.Fatalf("stalled %v, want %v", time.Duration(got), time.Duration(want))
	}
}

// TestTimerSweepRace checks that a read, or replies being sent, while a
// sweep takes in the last one isn't lost: the sweep clears the flag before
// it reads the clock, so what happens meanwhile sets it again.
func TestTimerSweepRace(t *testing.T) {
	e, f := open(t, &Server{IdleTimeout: 200 * time.Millisecond, WriteTimeout: 200 * time.Millisecond})
	tm := f.ctx.(*Conn).tm
	k := newClock(t, e)
	f.outbound = 1000
	f.receive(e, "PING\r\n")
	k.advance(100 * time.Millisecond) // starts the write time
	f.outbound = 900
	f.receive(e, "PING\r\n") // a read, and some replies sent
	k.now += 100 * time.Millisecond
	e.tick(func() int64 {
		// The loop runs while the sweep reads the clock: neither time may
		// be used meanwhile, and what it sees sets the flags again.
		if tm.idleSince.Load() != 0 && !tm.read.Load() || tm.stalled.Load() != 0 && !tm.sent.Load() {
			t.Error("a cleared flag with a time the loop could use")
		}
		f.outbound -= 100
		f.receive(e, "PING\r\n")
		return int64(k.now)
	})
	if !tm.read.Load() || !tm.sent.Load() {
		t.Fatalf("read %v, sent %v after the sweep, want both set", tm.read.Load(), tm.sent.Load())
	}
}

// TestOnTrafficNoTimeouts checks that a server with no timeouts times no
// connection.
func TestOnTrafficNoTimeouts(t *testing.T) {
	e, f := open(t, &Server{})
	if c := f.ctx.(*Conn); c.tm != nil || len(e.timers) != 0 {
		t.Fatal("a timer with no timeouts")
	}
	k := newClock(t, e)
	f.outbound = 1000
	f.receive(e, "PING\r\n")
	for range 100 {
		k.advance(100 * time.Millisecond)
	}
	if f.wakes != 0 {
		t.Fatalf("%d wakes", f.wakes)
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
