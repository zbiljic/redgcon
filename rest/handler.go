package rest

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/zbiljic/redgcon"
	"github.com/zbiljic/redgcon/keyspace"
)

// The limits a [Config] with zeros gets.
const (
	defaultMaxBodyBytes  = 1 << 20
	defaultMaxCommands   = 1000
	defaultMaxReplyBytes = 8 << 20
)

// The errors for a whole request, besides those for its body in decode.go.
const (
	errUnknownPath       = "ERR unknown path"
	errMethod            = "ERR method not allowed, use POST"
	errPathMethod        = "ERR method not allowed, use GET or POST"
	errUnauthorizedReply = "WRONGPASS invalid or missing auth token"
	errAuthFailed        = "ERR could not check the auth token"
	errBodyTooLarge      = "ERR request body is too large"
	errURLTooLarge       = "ERR request is too large"
	errReadBody          = "ERR could not read the request body"
	errEncoding          = "ERR unsupported Upstash-Encoding"
	errResponseFormat    = "ERR unsupported Upstash-Response-Format"
)

// The errors for one command.
const (
	errReplyTooLarge = "ERR reply is too large"
	errInvalidReply  = "ERR invalid reply from the command"
	errCanceled      = "ERR canceled before the command ran"
)

// Config configures a [Handler].
type Config struct {
	// Commands is the table of commands to run. Nil means
	// [redgcon.DefaultCommands].
	Commands *redgcon.Commands

	// Keyspace holds the keys the commands use. It is required. To share keys
	// with a [redgcon.Server], set its Keyspace to the same one.
	Keyspace *keyspace.Keyspace

	// Auth checks each request's bearer token. It is required. For a single
	// token use [Token].
	Auth AuthFunc

	// MaxBodyBytes is the largest request body accepted. For a command in the
	// path, the path and the query count too. 0 means 1 MiB.
	MaxBodyBytes int

	// MaxCommands is the most commands accepted in one pipeline. 0 means
	// 1000.
	MaxCommands int

	// MaxReplyBytes is how large the replies to one request may be together,
	// measured in RESP2, before they become JSON. A reply that doesn't fit in
	// what is left is replaced with an error. 0 means 8 MiB.
	//
	// It isn't a limit on memory. A reply's size is known only once the command
	// has finished it, and JSON can take six bytes for one of a string's, so
	// the body sent can be about six times as large.
	MaxReplyBytes int
}

// Handler serves a table of commands over HTTP. Use it as an [http.Handler],
// or call [Handler.Serve] from another HTTP server. It is safe for concurrent
// use. Create one with [New].
type Handler struct {
	cmds          *redgcon.Commands
	ks            *keyspace.Keyspace
	auth          AuthFunc
	maxBodyBytes  int
	maxCommands   int
	maxReplyBytes int
}

// New returns a Handler for cfg. It returns an error if cfg has no Keyspace or
// no Auth, or if a limit is negative.
func New(cfg Config) (*Handler, error) {
	switch {
	case cfg.Keyspace == nil:
		return nil, errors.New("rest: Config.Keyspace is nil")
	case cfg.Auth == nil:
		return nil, errors.New("rest: Config.Auth is nil")
	case cfg.MaxBodyBytes < 0:
		return nil, errors.New("rest: Config.MaxBodyBytes is negative")
	case cfg.MaxCommands < 0:
		return nil, errors.New("rest: Config.MaxCommands is negative")
	case cfg.MaxReplyBytes < 0:
		return nil, errors.New("rest: Config.MaxReplyBytes is negative")
	}
	h := &Handler{
		cmds:          cfg.Commands,
		ks:            cfg.Keyspace,
		auth:          cfg.Auth,
		maxBodyBytes:  cfg.MaxBodyBytes,
		maxCommands:   cfg.MaxCommands,
		maxReplyBytes: cfg.MaxReplyBytes,
	}
	if h.cmds == nil {
		h.cmds = redgcon.DefaultCommands
	}
	if h.maxBodyBytes == 0 {
		h.maxBodyBytes = defaultMaxBodyBytes
	}
	if h.maxCommands == 0 {
		h.maxCommands = defaultMaxCommands
	}
	if h.maxReplyBytes == 0 {
		h.maxReplyBytes = defaultMaxReplyBytes
	}
	return h, nil
}

// Request is what [Handler.Serve] needs of an HTTP request.
type Request struct {
	// Method is the HTTP method, such as "POST".
	Method string

	// Path is the URL's path below the one the Handler is mounted at, with the
	// escapes the client sent: "" or "/" for a command in the body, "/pipeline"
	// for several, or a command itself, such as "/get/k".
	Path string

	// Query is the URL's query, with its escapes and without the "?". Only
	// a command in the path uses it.
	Query string

	// Authorization, Encoding and ResponseFormat are the values of the
	// Authorization, Upstash-Encoding and Upstash-Response-Format headers, or
	// "" for one that is missing.
	Authorization, Encoding, ResponseFormat string

	// Body is the whole request body. Serve doesn't change it, and uses it
	// only until it returns.
	Body []byte
}

// Serve runs the commands in req, appends the JSON reply to dst and returns
// the HTTP status and the extended slice. dst must not overlap req.Body.
//
// Serve depends on no HTTP server, so that any of them can call it. The code
// that does must:
//
//   - limit the size of a body while it reads it. Serve refuses a body over
//     [Config.MaxBodyBytes], but by then it is in memory.
//   - set Content-Type to application/json and Cache-Control to no-store.
//   - set Allow when the status is 405: to POST if Path is "", "/" or
//     "/pipeline", else to "GET, POST".
//   - never log the Authorization header or the body. The URL of a command in
//     the path holds keys and values too.
//
// Once ctx is canceled, the commands that haven't started don't run.
//
//noalloc:root
func (h *Handler) Serve(ctx context.Context, req *Request, dst []byte) (status int, reply []byte) {
	call, status, msg := h.begin(ctx, req)
	if status != http.StatusOK {
		return status, appendError(dst, msg)
	}
	s := states.Get().(*state) //noalloc:exempt growth: a pooled state is reused by later requests
	status, reply = h.run(ctx, s, call, req.Body, dst)
	// A panic in a command skips this and drops the state.
	s.release()
	states.Put(s) //noalloc:exempt measured: the pool keeps the state (TestServeNoAllocs)
	return status, reply
}

// ServeHTTP answers r as [Handler.Serve] does. It reads the body only after
// the token was accepted. The Handler takes the whole path of r.URL as the one
// below its mount point, so mount it with [http.StripPrefix]. Anything else
// that changes r.URL.Path must change r.URL.RawPath in the same way, or an
// escaped slash in an argument splits it in two.
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	call, status, msg := h.begin(ctx, &Request{
		Method:         r.Method,
		Path:           escapedPath(r.URL),
		Query:          r.URL.RawQuery,
		Authorization:  r.Header.Get("Authorization"),
		Encoding:       r.Header.Get("Upstash-Encoding"),
		ResponseFormat: r.Header.Get("Upstash-Response-Format"),
	})
	if status != http.StatusOK {
		if status == http.StatusMethodNotAllowed {
			allow := "POST"
			if call.path != "" {
				allow = "GET, POST"
			}
			w.Header().Set("Allow", allow)
		}
		writeReply(w, status, appendError(nil, msg))
		return
	}

	s := states.Get().(*state)
	var err error
	if !call.noBody {
		body := http.MaxBytesReader(w, r.Body, int64(h.maxBodyBytes))
		if n := r.ContentLength; n > 0 && n <= int64(h.maxBodyBytes) {
			// ReadFrom wants this much room left to see the end of the body.
			s.body.Grow(int(n) + bytes.MinRead)
		}
		_, err = s.body.ReadFrom(body)
	}
	if err != nil {
		status, msg = http.StatusBadRequest, errReadBody
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			status, msg = http.StatusRequestEntityTooLarge, errBodyTooLarge
		}
		s.out = appendError(s.out, msg)
	} else {
		status, s.out = h.run(ctx, s, call, s.body.Bytes(), s.out)
	}
	writeReply(w, status, s.out)
	s.release()
	states.Put(s)
}

// escapedPath returns the path of u as the client sent it. Unlike u.EscapedPath,
// it keeps the client's escapes when the path also has characters that should
// have been escaped, such as the é in /get/a%2Fb/é. There, EscapedPath would
// return the escaped slash as a plain one.
func escapedPath(u *url.URL) string {
	if u.RawPath != "" {
		// Something that changed only Path has left RawPath out of date.
		if path, err := url.PathUnescape(u.RawPath); err == nil && path == u.Path {
			return u.RawPath
		}
	}
	return u.EscapedPath()
}

func writeReply(w http.ResponseWriter, status int, reply []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	// An error means that the client is gone.
	_, _ = w.Write(reply)
}

// state holds the buffers of one request. They are reused by later ones.
type state struct {
	cmds commands
	resp []byte       // the RESP2 reply of the command that ran last
	body bytes.Buffer // ServeHTTP's request body
	out  []byte       // ServeHTTP's reply
}

var states = sync.Pool{New: func() any { return new(state) }}

// release makes s ready for the next request, and drops what is too large to
// keep.
func (s *state) release() {
	s.cmds.release()
	s.resp, s.out = s.resp[:0], s.out[:0]
	if cap(s.resp) > maxKeptBytes {
		s.resp = nil
	}
	if cap(s.out) > maxKeptBytes {
		s.out = nil
	}
	s.body.Reset()
	if s.body.Cap() > maxKeptBytes {
		s.body = bytes.Buffer{}
	}
}

// call is what everything about a request but its body says to run.
type call struct {
	pipeline    bool
	path, query string // a command in the path, without the first slash; path is "" if there is none
	noBody      bool   // the method gives a body no meaning
	b64         bool
	policy      Policy
}

// begin checks everything about req but its body. If the request can't go on,
// the status isn't 200 and msg is the error for it.
func (h *Handler) begin(ctx context.Context, req *Request) (c call, status int, msg string) {
	switch req.Path {
	case "", "/":
	case "/pipeline":
		c.pipeline = true
	default:
		// Paths below /pipeline, and /multi-exec, which clients of this format
		// send transactions to, aren't commands.
		path, ok := strings.CutPrefix(req.Path, "/")
		name, _, _ := strings.Cut(path, "/")
		if s, err := url.PathUnescape(name); err == nil { //noalloc:exempt measured: only an escape allocates (TestServeNoAllocs)
			name = s
		}
		if !ok || name == "pipeline" || name == "multi-exec" {
			return c, http.StatusNotFound, errUnknownPath
		}
		c.path, c.query = path, req.Query
	}
	c.noBody = c.path != "" && req.Method == http.MethodGet
	if req.Method != http.MethodPost && !c.noBody {
		if c.path != "" {
			return c, http.StatusMethodNotAllowed, errPathMethod
		}
		return c, http.StatusMethodNotAllowed, errMethod
	}
	switch {
	case req.Encoding == "":
	case strings.EqualFold(req.Encoding, "base64"):
		c.b64 = true
	default:
		return c, http.StatusBadRequest, errEncoding
	}
	if f := req.ResponseFormat; f != "" && !strings.EqualFold(f, "json") {
		return c, http.StatusBadRequest, errResponseFormat
	}
	token := bearerToken(req.Authorization)
	if token == "" {
		return c, http.StatusUnauthorized, errUnauthorizedReply
	}
	policy, err := h.auth(ctx, token) //noalloc:exempt measured: with Token it allocates nothing (TestServeNoAllocs); another AuthFunc is the application's
	switch {
	case err == nil:
		c.policy = policy
		return c, http.StatusOK, ""
	case errors.Is(err, ErrUnauthorized):
		return c, http.StatusUnauthorized, errUnauthorizedReply
	default:
		return c, http.StatusInternalServerError, errAuthFailed
	}
}

// run runs the command in the path, or those in body, which it decodes whole
// before the first one starts, and appends the reply to dst.
func (h *Handler) run(ctx context.Context, s *state, c call, body, dst []byte) (status int, reply []byte) {
	if c.noBody {
		body = nil
	}
	if len(body) > h.maxBodyBytes {
		return http.StatusRequestEntityTooLarge, appendError(dst, errBodyTooLarge)
	}
	if c.path != "" && len(c.path)+len(c.query)+len(body) > h.maxBodyBytes {
		return http.StatusRequestEntityTooLarge, appendError(dst, errURLTooLarge)
	}
	var err error
	switch {
	case c.path == "":
		err = s.cmds.decode(body, c.pipeline, h.maxCommands)
	case len(body) == 0 && c.query != "" && !c.noBody:
		// The body should be the argument before those in the query. An empty
		// value must not make SET k NX store "NX".
		err = errQueryNoBody
	default:
		err = s.cmds.decodeURL(c.path, c.query, body)
	}
	if err != nil {
		return http.StatusBadRequest, appendError(dst, err.Error())
	}
	left := h.maxReplyBytes
	if !c.pipeline {
		dst, failed := h.runCommand(ctx, s, c, s.cmds.at(0), &left, dst)
		if failed {
			return http.StatusBadRequest, dst
		}
		return http.StatusOK, dst
	}
	dst = append(dst, '[') //noalloc:exempt growth: the caller reuses its buffer
	for i := range s.cmds.len() {
		if i > 0 {
			dst = append(dst, ',') //noalloc:exempt growth: the caller reuses its buffer
		}
		dst, _ = h.runCommand(ctx, s, c, s.cmds.at(i), &left, dst)
	}
	return http.StatusOK, append(dst, ']') //noalloc:exempt growth: the caller reuses its buffer
}

// runCommand runs one command and appends its result, or its error, to dst.
// left is how many bytes of replies the request may still have.
func (h *Handler) runCommand(ctx context.Context, s *state, c call, args [][]byte, left *int, dst []byte) (out []byte, failed bool) {
	if ctx.Err() != nil {
		return appendError(dst, errCanceled), true
	}
	if needsConnection(args[0]) {
		return appendError(dst, "ERR command '"+quoteName(args[0])+"' is not available over HTTP"), true //noalloc:exempt cold: a refused command is a client error
	}
	if c.policy != nil {
		if err := c.policy(args); err != nil { //noalloc:exempt cold: Token has no policy; another AuthFunc's is the application's
			return appendError(dst, "NOPERM this token has no permissions to run the '"+quoteName(args[0])+"' command"), true //noalloc:exempt cold: a refused command is a client error
		}
		// The policy may have taken long enough for the client to give up.
		if ctx.Err() != nil {
			return appendError(dst, errCanceled), true
		}
	}
	s.resp = h.cmds.Exec(h.ks, args, s.resp[:0])
	if len(s.resp) > *left {
		return appendError(dst, errReplyTooLarge), true
	}
	*left -= len(s.resp)
	out, failed, ok := appendReply(dst, s.resp, c.b64)
	if !ok {
		return appendError(dst, errInvalidReply), true
	}
	return out, failed
}

// quoteName returns a command's name for an error, cut to the length Redis
// quotes.
func quoteName(name []byte) string {
	return string(name[:min(len(name), 128)]) //noalloc:exempt cold: a refused command is a client error
}

// needsConnection reports whether the command called name, in any case, sets
// up or depends on the state of a connection, blocks it, or streams replies
// on it. HTTP has no connection to keep them for.
//
// It is a list of names because a table doesn't export its commands' flags,
// and because PUBLISH, which has the pubsub flag, does work over HTTP.
func needsConnection(name []byte) bool {
	var buf [len("punsubscribe")]byte // the longest name below
	if len(name) > len(buf) {
		return false
	}
	lower := buf[:len(name)]
	for i, c := range name {
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		lower[i] = c
	}
	switch string(lower) {
	case "hello", "auth", "select", "quit", "reset", "client",
		"multi", "exec", "discard", "watch", "unwatch",
		"monitor", "subscribe", "unsubscribe", "psubscribe", "punsubscribe",
		"ssubscribe", "sunsubscribe",
		"blpop", "brpop", "brpoplpush", "blmove", "blmpop",
		"bzpopmin", "bzpopmax", "bzmpop", "wait", "waitaof":
		return true
	}
	return false
}
