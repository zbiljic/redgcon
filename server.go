package redgcon

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/panjf2000/gnet/v2"

	"github.com/zbiljic/redgcon/keyspace"
	"github.com/zbiljic/redgcon/resp"
)

// DefaultAddr is the address a [Server] with an empty Addr listens on.
const DefaultAddr = ":6379"

// ErrServerClosed is returned by [Server.ListenAndServe] after a call to
// [Server.Shutdown].
var ErrServerClosed = errors.New("redgcon: server closed")

// ErrOutputLimit is what [Server.Closed] receives for a connection that the
// server closed because more than [Server.MaxOutputBuffer] bytes of its
// replies were waiting to be sent.
var ErrOutputLimit = errors.New("redgcon: output buffer limit exceeded")

// The server sends replies once it has handled every command in a read, or
// sooner once flushSize bytes of them are waiting. After sending, it keeps
// a reply buffer of up to keptReplyCap bytes for the next read and drops
// a larger one, so a single large reply doesn't pin memory for the life of
// the connection.
const (
	flushSize    = 16 << 10
	keptReplyCap = 64 << 10
)

// Every expireInterval, the server removes up to expireBatch expired keys
// that no command has looked up. When a quarter of those it looks at have
// expired, it goes again after expireBusyInterval, as Redis does.
const (
	expireInterval     = 100 * time.Millisecond
	expireBusyInterval = 10 * time.Millisecond
	expireBatch        = 1000
)

// Server serves the Redis protocol. Set the fields before calling
// [Server.ListenAndServe] and don't change them after.
type Server struct {
	// Addr is the address to listen on: "host:port" or ":port" for TCP, or
	// a gnet address such as "tcp4://127.0.0.1:6379" or
	// "unix:///tmp/redis.sock". Empty means [DefaultAddr]. gnet removes a
	// Unix socket's path before listening and after, so ListenAndServe
	// refuses a path that exists and isn't a socket.
	Addr string

	// Handler handles every command. Nil means [DefaultCommands].Serve.
	Handler Handler

	// Keyspace holds the databases the commands share, which they reach
	// through [Conn.DB]. Nil means a new, empty one. The server removes
	// its expired keys periodically.
	Keyspace *keyspace.Keyspace

	// Accept, if set, is called for each new connection and closes it by
	// returning false. Replies it writes on conn, such as an error, are sent
	// before the connection closes.
	Accept func(conn *Conn) bool

	// Closed, if set, is called when a connection that Accept let in has
	// closed. err is nil when the client or the server closed it normally,
	// a *resp.ProtocolError when the client sent a malformed request,
	// [ErrOutputLimit] when the client didn't read its replies fast enough
	// to stay under MaxOutputBuffer, and the network error otherwise.
	Closed func(conn *Conn, err error)

	// MaxArgs, MaxBulkLen and MaxInlineLen limit the size of a request, as
	// the fields of the same name in [resp.Parser] do. Zero means Redis's
	// defaults. A request over a limit closes the connection with an error.
	MaxArgs      int
	MaxBulkLen   int
	MaxInlineLen int

	// MaxOutputBuffer, if above zero, is the most bytes of replies that
	// may wait to be sent on a connection: the server closes a connection
	// whose client doesn't read fast enough to stay under it, as Redis's
	// client-output-buffer-limit hard limit does, and drops the replies
	// the socket doesn't take as it closes. It counts only what the socket
	// didn't take, so a single reply, or the replies to the requests
	// pipelined in one read, larger than the limit can close the
	// connection even if the client reads. Zero means no limit, Redis's
	// default for ordinary clients. On Windows, where gnet's writes wait
	// for the socket instead of queueing replies, the limit has no effect.
	MaxOutputBuffer int

	// Multicore runs one event loop per CPU. Otherwise the server runs one
	// loop, so handlers never run at the same time, as in Redis.
	Multicore bool

	// NumEventLoop, if above zero, sets the number of event loops and
	// overrides Multicore.
	NumEventLoop int

	// ReusePort sets SO_REUSEPORT on the listener.
	ReusePort bool

	// TCPKeepAlive, if above zero, turns on TCP keep-alive with this idle
	// time.
	TCPKeepAlive time.Duration

	// Logger receives gnet's log messages. Nil means none are logged.
	Logger *slog.Logger

	nextID atomic.Uint64 // the last connection ID handed out

	mu       sync.Mutex
	started  bool
	shutdown bool
	booted   bool
	eng      gnet.Engine
	done     chan struct{}
}

// ListenAndServe listens on s.Addr and serves connections until an error
// occurs or [Server.Shutdown] is called, when it returns [ErrServerClosed].
// A Server serves only once.
func (s *Server) ListenAndServe() error {
	handler := s.Handler
	if handler == nil {
		handler = DefaultCommands.Serve
	}
	ks := s.Keyspace
	if ks == nil {
		ks = keyspace.New()
	}
	addr := protoAddr(s.Addr)

	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()
		return ErrServerClosed
	}
	if s.started {
		s.mu.Unlock()
		return errors.New("redgcon: Server.ListenAndServe called twice")
	}
	s.started = true
	done := make(chan struct{})
	s.done = done
	s.mu.Unlock()
	defer close(done)

	err := checkSocketPath(addr)
	if err == nil {
		ev := &events{srv: s, handler: handler, ks: ks}
		err = gnet.Run(ev, addr, s.options()...)
		// gnet keeps every engine it ran, with ev, in a package
		// variable, so ev lets go of the server and its keyspace.
		*ev = events{}
	}

	s.mu.Lock()
	shutdown := s.shutdown
	s.mu.Unlock()
	if shutdown {
		return ErrServerClosed
	}
	if err != nil {
		return fmt.Errorf("redgcon: serve %s: %w", addr, err)
	}
	return nil
}

// Shutdown stops the server: it closes the listener and every connection
// and waits for [Server.ListenAndServe] to return, or for ctx to end. Replies
// a connection's socket doesn't take at once are dropped. Handlers aren't
// interrupted: one that is running finishes first. So a handler, such as
// a SHUTDOWN command's, must call it on another goroutine.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.shutdown = true
	booted, eng, done := s.booted, s.eng, s.done
	s.mu.Unlock()
	if done == nil {
		return nil // never started
	}
	if booted {
		// Engine.Stop starts the shutdown, then polls every 500ms until
		// it ends. A done context makes it return as soon as it has
		// started it; waiting on done instead returns when it ends.
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		_ = eng.Stop(stopped)
	}
	// Before the engine boots, OnBoot sees s.shutdown and stops it.
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("redgcon: shutdown: %w", ctx.Err())
	}
}

func (s *Server) options() []gnet.Option {
	logger := s.Logger
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	opts := []gnet.Option{
		gnet.WithLogger(gnetLogger{logger}),
		gnet.WithMulticore(s.Multicore),
		gnet.WithReusePort(s.ReusePort),
		// As net.Listen does, so a restart can listen while connections
		// the last run closed are in TIME_WAIT. Not on Windows, where it
		// would let another socket bind the port too.
		gnet.WithReuseAddr(runtime.GOOS != "windows"),
		gnet.WithTicker(true),
	}
	if s.NumEventLoop > 0 {
		opts = append(opts, gnet.WithNumEventLoop(s.NumEventLoop))
	}
	if s.TCPKeepAlive > 0 {
		opts = append(opts, gnet.WithTCPKeepAlive(s.TCPKeepAlive))
	}
	return opts
}

// protoAddr turns a Server address into a gnet one, which names the network.
func protoAddr(addr string) string {
	if addr == "" {
		addr = DefaultAddr
	}
	if strings.Contains(addr, "://") {
		return addr
	}
	return "tcp://" + addr
}

// checkSocketPath returns an error if addr is a Unix socket address whose
// path exists and isn't a socket, which gnet would remove, even a
// directory with everything in it. It finds the path as gnet does.
func checkSocketPath(addr string) error {
	p, ok := strings.CutPrefix(addr, "unix://")
	if !ok || runtime.GOOS != "windows" {
		u, err := url.Parse(strings.ReplaceAll(addr, "%", "%25"))
		if err != nil || u.Scheme != "unix" {
			return nil // gnet reports a bad address
		}
		p = path.Join(u.Host, u.Path)
	}
	fi, err := os.Lstat(p)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err != nil:
		return fmt.Errorf("check socket path: %w", err)
	case fi.Mode().Type() != fs.ModeSocket:
		return fmt.Errorf("%s exists and isn't a socket", p)
	}
	return nil
}

// events handles gnet's events for a Server.
type events struct {
	gnet.BuiltinEventEngine
	srv     *Server
	handler Handler
	ks      *keyspace.Keyspace

	// draining holds the connections that are closing but still have
	// replies queued, which OnTick wakes to check on.
	mu       sync.Mutex
	draining map[gnet.Conn]struct{}
}

func (e *events) OnBoot(eng gnet.Engine) gnet.Action {
	s := e.srv
	s.mu.Lock()
	defer s.mu.Unlock()
	s.booted, s.eng = true, eng
	if s.shutdown {
		return gnet.Shutdown
	}
	return gnet.None
}

// OnTick removes expired keys and wakes the connections that are waiting
// for their replies to be sent before closing, on gnet's ticker goroutine.
func (e *events) OnTick() (time.Duration, gnet.Action) {
	e.mu.Lock()
	for gc := range e.draining {
		_ = gc.Wake(nil)
	}
	e.mu.Unlock()
	if e.ks.RemoveExpired(expireBatch) >= expireBatch/4 {
		return expireBusyInterval, gnet.None
	}
	return expireInterval, gnet.None
}

func (e *events) OnOpen(gc gnet.Conn) ([]byte, gnet.Action) {
	s := e.srv
	c := &Conn{
		gc: gc,
		id: s.nextID.Add(1),
		ks: e.ks,
		parser: resp.Parser{
			MaxArgs:      s.MaxArgs,
			MaxBulkLen:   s.MaxBulkLen,
			MaxInlineLen: s.MaxInlineLen,
		},
		maxOutput: s.MaxOutputBuffer,
	}
	gc.SetContext(c)
	if s.Accept != nil && !s.Accept(c) {
		return closeAfterOpen(gc, c)
	}
	c.accepted = true
	if c.closing {
		return closeAfterOpen(gc, c)
	}
	// gnet sends the bytes before the next event, so the buffer is free
	// to reuse by the time OnTraffic resets it.
	return c.w.Bytes(), gnet.None
}

// closeAfterOpen closes a connection that Accept refused or closed. What
// Accept wrote, gnet sends after OnOpen returns, so the connection wakes
// then to close once it is sent.
func closeAfterOpen(gc gnet.Conn, c *Conn) ([]byte, gnet.Action) {
	out := c.w.Bytes()
	if len(out) == 0 || gc.Wake(nil) != nil {
		return out, gnet.Close
	}
	c.closing = true
	return out, gnet.None
}

func (e *events) OnClose(gc gnet.Conn, err error) gnet.Action {
	c, ok := gc.Context().(*Conn)
	if !ok {
		return gnet.None
	}
	if c.closing {
		e.mu.Lock()
		delete(e.draining, gc)
		e.mu.Unlock()
	}
	if !c.accepted {
		return gnet.None
	}
	gc.SetContext(nil)
	if e.srv.Closed == nil {
		return gnet.None
	}
	switch {
	case c.err != nil:
		err = c.err
	case errors.Is(err, io.EOF):
		err = nil
	}
	e.srv.Closed(c, err)
	return gnet.None
}

// OnTraffic handles the requests that have arrived on a connection. It
// calls the handler for each whole one, sends the replies and leaves
// a request that is only partly here for the next read.
//
//noalloc:root
func (e *events) OnTraffic(gc gnet.Conn) gnet.Action {
	c, ok := gc.Context().(*Conn)
	if !ok {
		return gnet.Close
	}
	if c.closing {
		// Woken by OnTick, or more requests, which are dropped.
		if n := gc.InboundBuffered(); n > 0 {
			_, _ = gc.Discard(n) //noalloc:exempt cold: a closing connection drops what it receives
		}
		return e.closeWhenSent(gc)
	}
	// A large value arrives over many reads. Wait until gnet has buffered
	// all of it, rather than copying the buffered part and parsing it again
	// at every read, which would take time quadratic in its size.
	// A request of many arguments is still parsed again from its first
	// byte at every read: Need covers only the large value it stops in.
	if c.need > 0 {
		if gc.InboundBuffered() < c.need {
			return gnet.None
		}
		c.need = 0
	}
	c.w.Reset(c.w.Bytes()[:0])

	buf, _ := gc.Peek(-1) //noalloc:exempt amortized: gnet copies a request split across reads into a pooled buffer
	var off int
	for off < len(buf) && !c.closing {
		args, n, err := c.parser.Next(buf[off:])
		off += n
		if err != nil {
			c.err = err
			c.w.WriteError("ERR " + err.Error()) //noalloc:exempt cold: a protocol error closes the connection
			c.closing = true
			break
		}
		if len(args) == 0 {
			// The rest of the request is still to come.
			c.need = c.parser.Need()
			break
		}
		// noalloc checks the handlers it can see reach here, such as
		// Commands.Serve; an application checks its own.
		e.handler(c, args)
		if len(c.w.Bytes()) >= flushSize {
			if err := c.flush(); err != nil {
				return gnet.Close
			}
		}
	}
	// The arguments point into buf, which Discard may recycle, so it
	// waits until the handlers are done. Discard(0) would drop everything.
	if off > 0 {
		_, _ = gc.Discard(off) //noalloc:exempt amortized: gnet puts the pooled buffer back
	}
	if err := c.flush(); err != nil {
		return gnet.Close
	}
	if c.closing {
		return e.closeWhenSent(gc)
	}
	return gnet.None
}

// closeWhenSent closes a connection that is closing once gnet has sent
// its replies: gnet makes one try when it closes a connection and drops
// what the socket doesn't take. Until then, OnTick wakes it to check.
func (e *events) closeWhenSent(gc gnet.Conn) gnet.Action {
	if gc.OutboundBuffered() == 0 {
		return gnet.Close
	}
	e.mu.Lock()
	if e.draining == nil {
		e.draining = make(map[gnet.Conn]struct{})
	}
	e.draining[gc] = struct{}{} //noalloc:exempt cold: a connection closing while its socket is full
	e.mu.Unlock()
	return gnet.None
}

// flush sends the replies written so far. gnet closes the connection when
// the write fails. It returns ErrOutputLimit, and sets c.err to it, when
// more than c.maxOutput bytes are left waiting to be sent.
func (c *Conn) flush() error {
	b := c.w.Bytes()
	if len(b) == 0 {
		return nil
	}
	_, err := c.gc.Write(b) //noalloc:exempt measured: gnet allocates only to queue what a full socket doesn't take (BenchmarkServer)
	if cap(b) > keptReplyCap {
		b = nil
	}
	c.w.Reset(b[:0])
	if err == nil && c.maxOutput > 0 && c.gc.OutboundBuffered() > c.maxOutput {
		c.err = ErrOutputLimit
		return ErrOutputLimit
	}
	return err
}
