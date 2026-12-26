package rest

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zbiljic/redgcon"
	"github.com/zbiljic/redgcon/keyspace"
)

const testToken = "a-token-that-is-longer-than-thirty-two-bytes"

// testCommands returns a table of a few string commands, and one that writes
// any reply.
func testCommands(t testing.TB) *redgcon.Commands {
	t.Helper()
	cmds := redgcon.NewCommands()
	key := func(name string, arity int, h redgcon.Handler) redgcon.Command {
		return redgcon.Command{Name: name, Arity: arity, FirstKey: 1, LastKey: 1, KeyStep: 1, Handler: h}
	}
	err := cmds.Add(
		key("get", 2, func(conn *redgcon.Conn, args [][]byte) {
			v, found, _ := conn.DB().String(args[1])
			if !found {
				conn.WriteNull()
				return
			}
			conn.WriteBulk(v)
		}),
		// set key value [EX seconds], which checks nothing.
		key("set", -3, func(conn *redgcon.Conn, args [][]byte) {
			conn.DB().SetString(args[1], args[2])
			if len(args) == 5 {
				secs, _ := strconv.Atoi(string(args[4]))
				conn.DB().Expire(args[1], time.Now().Add(time.Duration(secs)*time.Second))
			}
			conn.WriteString("OK")
		}),
		key("incr", 2, func(conn *redgcon.Conn, args [][]byte) {
			v, found, _ := conn.DB().String(args[1])
			n, err := strconv.Atoi(string(v))
			if found && err != nil {
				conn.WriteError("ERR value is not an integer or out of range")
				return
			}
			conn.DB().SetString(args[1], strconv.AppendInt(nil, int64(n+1), 10))
			conn.WriteInt(n + 1)
		}),
		// raw writes its argument as the reply.
		redgcon.Command{Name: "raw", Arity: 2, Handler: func(conn *redgcon.Conn, args [][]byte) {
			conn.WriteRaw(args[1])
		}},
	)
	if err != nil {
		t.Fatal(err)
	}
	return cmds
}

// request is a test's request. The zero value is a POST to the root with the
// right token.
type request struct {
	method   string // "" means POST
	path     string
	auth     string // "" means testToken, "-" no header
	encoding string
	format   string
	body     string
	chunked  bool // ServeHTTP isn't told how long the body is
}

func (r request) core() *Request {
	req := &Request{
		Method: r.method, Path: r.path, Authorization: r.auth,
		Encoding: r.encoding, ResponseFormat: r.format, Body: []byte(r.body),
	}
	if req.Method == "" {
		req.Method = http.MethodPost
	}
	switch req.Authorization {
	case "":
		req.Authorization = "Bearer " + testToken
	case "-":
		req.Authorization = ""
	}
	return req
}

func (r request) http(ctx context.Context) *http.Request {
	c := r.core()
	var body io.Reader = strings.NewReader(r.body)
	if r.chunked {
		body = io.MultiReader(body) // hides the length
	}
	req := httptest.NewRequestWithContext(ctx, c.Method, "http://test/", body)
	req.URL.Path = c.Path
	for name, v := range map[string]string{
		"Authorization":           c.Authorization,
		"Upstash-Encoding":        c.Encoding,
		"Upstash-Response-Format": c.ResponseFormat,
	} {
		if v != "" {
			req.Header.Set(name, v)
		}
	}
	return req
}

// pair is two Handlers made alike, each with its own keyspace. One gets every
// request through Serve and the other through ServeHTTP, so that a request
// doesn't run twice on the same keys.
type pair struct {
	core, http *Handler
}

// newPair returns a pair for cfg, filling in what it leaves out.
func newPair(t testing.TB, cfg Config) pair {
	t.Helper()
	if cfg.Commands == nil {
		cfg.Commands = testCommands(t)
	}
	if cfg.Auth == nil {
		cfg.Auth = Token(testToken)
	}
	var hs [2]*Handler
	for i := range hs {
		cfg.Keyspace = keyspace.New()
		h, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		hs[i] = h
	}
	return pair{hs[0], hs[1]}
}

// do sends r both ways, checks that the replies are the same valid JSON, and
// returns them.
func (p pair) do(t testing.TB, r request) (status int, body string) {
	t.Helper()
	status, reply := p.core.Serve(t.Context(), r.core(), []byte("kept"))
	body, found := strings.CutPrefix(string(reply), "kept")
	if !found {
		t.Fatalf("%+v: Serve didn't keep dst: %q", r, reply)
	}
	rec := httptest.NewRecorder()
	p.http.ServeHTTP(rec, r.http(t.Context()))
	if rec.Code != status || rec.Body.String() != body {
		t.Fatalf("%+v: ServeHTTP replied %d %s, Serve %d %s", r, rec.Code, rec.Body, status, body)
	}
	if !jsontext.Value(body).IsValid() {
		t.Fatalf("%+v: invalid JSON: %s", r, body)
	}
	for name, want := range map[string]string{"Content-Type": "application/json", "Cache-Control": "no-store"} {
		if got := rec.Header().Get(name); got != want {
			t.Errorf("%+v: %s is %q, want %q", r, name, got, want)
		}
	}
	want := ""
	if status == http.StatusMethodNotAllowed {
		want = "POST"
	}
	if got := rec.Header().Get("Allow"); got != want {
		t.Errorf("%+v: Allow is %q, want %q", r, got, want)
	}
	return status, body
}

// want sends r both ways and checks the reply.
func (p pair) want(t testing.TB, r request, status int, body string) {
	t.Helper()
	if gotStatus, got := p.do(t, r); gotStatus != status || got != body {
		t.Errorf("%+v: got %d %s, want %d %s", r, gotStatus, got, status, body)
	}
}

func TestNew(t *testing.T) {
	ks, auth := keyspace.New(), Token("t")
	for name, cfg := range map[string]Config{
		"no keyspace":            {Auth: auth},
		"no auth":                {Keyspace: ks},
		"negative body limit":    {Keyspace: ks, Auth: auth, MaxBodyBytes: -1},
		"negative command limit": {Keyspace: ks, Auth: auth, MaxCommands: -1},
		"negative reply limit":   {Keyspace: ks, Auth: auth, MaxReplyBytes: -1},
	} {
		if h, err := New(cfg); err == nil || h != nil {
			t.Errorf("%s: got %v, %v; want an error", name, h, err)
		}
	}
	h, err := New(Config{Keyspace: ks, Auth: auth})
	if err != nil {
		t.Fatal(err)
	}
	if h.cmds != redgcon.DefaultCommands || h.maxBodyBytes != 1<<20 || h.maxCommands != 1000 || h.maxReplyBytes != 8<<20 {
		t.Errorf("wrong defaults: %+v", h)
	}
}

func TestSingleCommand(t *testing.T) {
	p := newPair(t, Config{})
	p.want(t, request{body: `["SET","k","v","EX",100]`}, 200, `{"result":"OK"}`)
	p.want(t, request{body: `["get","k"]`}, 200, `{"result":"v"}`)
	p.want(t, request{path: "/", body: `["get","k"]`}, 200, `{"result":"v"}`)
	p.want(t, request{body: `["get","missing"]`}, 200, `{"result":null}`)
	p.want(t, request{body: `["incr","n"]`}, 200, `{"result":1}`)
	p.want(t, request{body: `["GET"]`}, 400, `{"error":"ERR wrong number of arguments for 'get' command"}`)
	p.want(t, request{body: `["NOPE","a"]`}, 400, `{"error":"ERR unknown command 'NOPE', with args beginning with: 'a' "}`)
	p.want(t, request{body: `["raw",":1\r\n:2\r\n"]`}, 400, `{"error":"ERR invalid reply from the command"}`)
	p.want(t, request{body: `["raw",""]`}, 400, `{"error":"ERR invalid reply from the command"}`)
	p.want(t, request{body: `["COMMAND","COUNT"]`}, 200, `{"result":6}`)
}

func TestPipeline(t *testing.T) {
	p := newPair(t, Config{})
	p.want(t, request{path: "/pipeline", body: `[["SET","k","x"],["INCR","k"],["GET","k"]]`}, 200,
		`[{"result":"OK"},{"error":"ERR value is not an integer or out of range"},{"result":"x"}]`)
	p.want(t, request{path: "/pipeline", body: `[["GET","k"]]`}, 200, `[{"result":"x"}]`)
	// A reply that breaks off part way leaves nothing behind.
	p.want(t, request{path: "/pipeline", body: `[["raw","*2\r\n:1\r\n"],["GET","k"]]`}, 200,
		`[{"error":"ERR invalid reply from the command"},{"result":"x"}]`)
}

func TestArguments(t *testing.T) {
	p := newPair(t, Config{})
	for arg, want := range map[string]string{"1.50": "1.50", "true": "true", "false": "false", "1e3": "1e3", `"\u00e9"`: "é"} {
		p.want(t, request{body: `["SET","k",` + arg + `]`}, 200, `{"result":"OK"}`)
		p.want(t, request{body: `["GET","k"]`}, 200, `{"result":"`+want+`"}`)
	}
}

// TestMalformedBody checks that no command runs when the body is invalid, even
// at its end. TestDecode has more cases of it.
func TestMalformedBody(t *testing.T) {
	const invalid = `{"error":"ERR invalid request body"}`
	p := newPair(t, Config{MaxCommands: 2})
	for _, tt := range []struct{ path, body, want string }{
		{"", "", invalid},
		{"", `[]`, `{"error":"ERR empty command"}`},
		{"", `["SET","k","v"]x`, invalid},
		{"", "[\"SET\",\"k\",\"\xff\"]", invalid},
		{"", `["SET","k","\ud83d"]`, invalid},
		{"", `["SET","k","v",null]`, invalid},
		{"", `["SET","k","v",[]]`, invalid},
		{"", `["SET","k","v",{}]`, invalid},
		{"/pipeline", "", invalid},
		{"/pipeline", `[]`, `{"error":"ERR empty pipeline"}`},
		{"/pipeline", `[["SET","k","v"],[]]`, `{"error":"ERR empty command"}`},
		{"/pipeline", `[["SET","k","v"],["GET",null]]`, invalid},
		{"/pipeline", `[["SET","k","v"]`, invalid},
		{"/pipeline", `[["SET","k","v"]] 1`, invalid},
		{"/pipeline", `[["SET","k","v"],["GET","k"],["GET","k"]]`, `{"error":"ERR too many commands"}`},
	} {
		p.want(t, request{path: tt.path, body: tt.body}, 400, tt.want)
	}
	p.want(t, request{body: `["GET","k"]`}, 200, `{"result":null}`)
}

func TestReplyEncoding(t *testing.T) {
	p := newPair(t, Config{})
	p.want(t, request{body: `["raw","*4\r\n:9007199254740993\r\n$-1\r\n*-1\r\n+a\r\n"]`}, 200, `{"result":[9007199254740993,null,null,"a"]}`)

	// The byte 0xff can't be sent in JSON, so set it directly.
	for _, h := range []*Handler{p.core, p.http} {
		h.cmds.Exec(h.ks, [][]byte{[]byte("SET"), []byte("bin"), {0xff}}, nil)
	}
	p.want(t, request{body: `["GET","bin"]`}, 200, "{\"result\":\"\ufffd\"}")
	for _, encoding := range []string{"base64", "Base64"} {
		p.want(t, request{encoding: encoding, body: `["GET","bin"]`}, 200, `{"result":"/w=="}`)
	}

	p.want(t, request{encoding: "base64", body: `["SET","k","OK"]`}, 200, `{"result":"OK"}`)
	p.want(t, request{encoding: "base64", body: `["GET","k"]`}, 200, `{"result":"T0s="}`)
	p.want(t, request{encoding: "base64", path: "/pipeline", body: `[["SET","k","OK"],["GET","k"],["INCR","k"]]`}, 200,
		`[{"result":"OK"},{"result":"T0s="},{"error":"ERR value is not an integer or out of range"}]`)

	for _, format := range []string{"json", "JSON"} {
		p.want(t, request{format: format, body: `["GET","k"]`}, 200, `{"result":"OK"}`)
	}
	p.want(t, request{encoding: "gzip", body: `["SET","k","x"]`}, 400, `{"error":"ERR unsupported Upstash-Encoding"}`)
	p.want(t, request{format: "resp2", body: `["SET","k","x"]`}, 400, `{"error":"ERR unsupported Upstash-Response-Format"}`)
	p.want(t, request{body: `["GET","k"]`}, 200, `{"result":"OK"}`)
}

func TestAuth(t *testing.T) {
	const unauthorized = `{"error":"WRONGPASS invalid or missing auth token"}`
	p := newPair(t, Config{})
	for _, auth := range []string{
		"-", "Bearer", "Bearer ", "Bearer   ", "Bearer wrong", "Bearer " + testToken + "x", "Bearer " + testToken[1:],
		"Basic " + testToken, testToken, "Bearer" + testToken,
	} {
		p.want(t, request{auth: auth, body: `["SET","k","v"]`}, 401, unauthorized)
	}
	for _, auth := range []string{"bearer " + testToken, "BEARER  " + testToken + " "} {
		p.want(t, request{auth: auth, body: `["GET","k"]`}, 200, `{"result":null}`)
	}

	// A token in the URL doesn't count.
	r := request{auth: "-", body: `["SET","k","v"]`}.http(t.Context())
	r.URL.RawQuery = "_token=" + testToken
	rec := httptest.NewRecorder()
	p.http.ServeHTTP(rec, r)
	if rec.Code != 401 || rec.Body.String() != unauthorized {
		t.Errorf("token in the URL: got %d %s", rec.Code, rec.Body)
	}

	// An empty token accepts nothing, and isn't called for a missing one.
	auth := Token("")
	for _, token := range []string{"", "x"} {
		if _, err := auth(t.Context(), token); err != ErrUnauthorized {
			t.Errorf("Token(\"\") with %q: %v", token, err)
		}
	}
	p = newPair(t, Config{Auth: func(_ context.Context, token string) (Policy, error) {
		if token == "" {
			t.Error("AuthFunc called without a token")
		}
		return nil, fmt.Errorf("wrapped: %w", ErrUnauthorized)
	}})
	p.want(t, request{auth: "-"}, 401, unauthorized)
	p.want(t, request{auth: "Bearer x"}, 401, unauthorized)
}

func TestPolicy(t *testing.T) {
	p := newPair(t, Config{Auth: func(context.Context, string) (Policy, error) {
		return func(args [][]byte) error {
			if strings.EqualFold(string(args[0]), "incr") {
				return errors.New("no")
			}
			return nil
		}, nil
	}})
	p.want(t, request{path: "/pipeline", body: `[["SET","k","1"],["Incr","k"],["GET","k"]]`}, 200,
		`[{"result":"OK"},{"error":"NOPERM this token has no permissions to run the 'Incr' command"},{"result":"1"}]`)
	p.want(t, request{body: `["INCR","k"]`}, 400, `{"error":"NOPERM this token has no permissions to run the 'INCR' command"}`)
	p.want(t, request{body: `["GET","k"]`}, 200, `{"result":"1"}`)

	long := strings.Repeat("x", 129)
	p = newPair(t, Config{Auth: func(context.Context, string) (Policy, error) {
		return func([][]byte) error { return errors.New("no") }, nil
	}})
	p.want(t, request{body: `["` + long + `"]`}, 400, `{"error":"NOPERM this token has no permissions to run the '`+long[:128]+`' command"}`)
}

// TestErrorsHideDetails checks that no reply holds the token or the text of an
// error from the application's functions.
func TestErrorsHideDetails(t *testing.T) {
	secret := errors.New("secret of the application")
	const body = `["GET","k"]`
	for name, tt := range map[string]struct {
		auth   AuthFunc
		status int
		want   string
	}{
		"rejected": {
			func(context.Context, string) (Policy, error) { return nil, errors.Join(ErrUnauthorized, secret) },
			401, `{"error":"WRONGPASS invalid or missing auth token"}`,
		},
		"failed": {
			func(context.Context, string) (Policy, error) { return nil, secret },
			500, `{"error":"ERR could not check the auth token"}`,
		},
		"refused": {
			func(context.Context, string) (Policy, error) { return func([][]byte) error { return secret }, nil },
			400, `{"error":"NOPERM this token has no permissions to run the 'GET' command"}`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			status, got := newPair(t, Config{Auth: tt.auth}).do(t, request{body: body})
			if status != tt.status || got != tt.want {
				t.Errorf("got %d %s, want %d %s", status, got, tt.status, tt.want)
			}
			if strings.Contains(got, "secret") || strings.Contains(got, testToken) {
				t.Errorf("the reply gives away details: %s", got)
			}
		})
	}
}

func TestNoConnectionState(t *testing.T) {
	cmds := testCommands(t)
	denied := strings.Fields(`hello auth select quit reset client multi exec
		discard watch unwatch monitor subscribe unsubscribe psubscribe
		punsubscribe ssubscribe sunsubscribe blpop brpop brpoplpush blmove
		blmpop bzpopmin bzpopmax bzmpop wait waitaof`)
	for _, name := range denied {
		if name == "hello" {
			continue // built in
		}
		if err := cmds.Add(redgcon.Command{Name: name, Arity: -1, Handler: func(*redgcon.Conn, [][]byte) {
			t.Errorf("%s ran", name)
		}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := cmds.Add(redgcon.Command{Name: "publish", Arity: 3, Flags: redgcon.FlagPubSub, Handler: func(conn *redgcon.Conn, _ [][]byte) {
		conn.WriteInt(0)
	}}); err != nil {
		t.Fatal(err)
	}
	p := newPair(t, Config{Commands: cmds})
	for _, name := range denied {
		for _, name := range []string{name, strings.ToUpper(name), strings.ToUpper(name[:1]) + name[1:]} {
			want := `{"error":"ERR command '` + name + `' is not available over HTTP"}`
			p.want(t, request{body: `["` + name + `","1"]`}, 400, want)
			p.want(t, request{path: "/pipeline", body: `[["SET","k","v"],["` + name + `"]]`}, 200, `[{"result":"OK"},`+want+`]`)
		}
	}
	p.want(t, request{body: `["PUBLISH","c","m"]`}, 200, `{"result":0}`)
}

func TestBodyLimit(t *testing.T) {
	const body = `["SET","k","0123456789"]`
	for _, chunked := range []bool{false, true} {
		p := newPair(t, Config{MaxBodyBytes: len(body)})
		p.want(t, request{body: body + " ", chunked: chunked}, 413, `{"error":"ERR request body is too large"}`)
		p.want(t, request{body: `["GET","k"]`, chunked: chunked}, 200, `{"result":null}`)
		p.want(t, request{body: body, chunked: chunked}, 200, `{"result":"OK"}`)
	}

	// The default limit, with a body larger than the buffers that are kept.
	value := strings.Repeat("x", 1<<20-len(`["SET","k",""]`))
	p := newPair(t, Config{})
	p.want(t, request{body: `["SET","k","` + value + `"]`}, 200, `{"result":"OK"}`)
	p.want(t, request{body: `["GET","k"]`}, 200, `{"result":"`+value+`"}`)
	p.want(t, request{body: `["SET","k","` + value + `x"]`}, 413, `{"error":"ERR request body is too large"}`)
}

func TestCommandLimit(t *testing.T) {
	p := newPair(t, Config{})
	pipeline := func(n int) string {
		return "[" + strings.TrimSuffix(strings.Repeat(`["INCR","n"],`, n), ",") + "]"
	}
	p.want(t, request{path: "/pipeline", body: pipeline(1001)}, 400, `{"error":"ERR too many commands"}`)
	if status, body := p.do(t, request{path: "/pipeline", body: pipeline(1000)}); status != 200 || !strings.HasSuffix(body, `{"result":1000}]`) {
		t.Errorf("1000 commands: got %d %s", status, body)
	}
}

func TestReplyLimit(t *testing.T) {
	const tooLarge = `{"error":"ERR reply is too large"}`
	cmds := testCommands(t)
	// size n writes a bulk string whose whole reply is n bytes long, for an n
	// from 108 to 1007.
	if err := cmds.Add(redgcon.Command{Name: "size", Arity: 2, Handler: func(conn *redgcon.Conn, args [][]byte) {
		n, _ := strconv.Atoi(string(args[1]))
		conn.WriteBulkString(strings.Repeat("x", n-len("$100\r\n\r\n")))
	}}); err != nil {
		t.Fatal(err)
	}
	p := newPair(t, Config{Commands: cmds, MaxReplyBytes: 350})
	if status, body := p.do(t, request{body: `["size",350]`}); status != 200 {
		t.Errorf("at the limit: got %d %s", status, body)
	}
	p.want(t, request{body: `["size",351]`}, 400, tooLarge)

	// After 200 bytes, 151 don't fit but the 5 of an OK do, and leave 145.
	x := func(n int) string { return `{"result":"` + strings.Repeat("x", n) + `"}` }
	p.want(t, request{path: "/pipeline", body: `[["size",200],["size",151],["SET","k","v"],["size",146],["GET","k"]]`}, 200,
		"["+x(192)+","+tooLarge+`,{"result":"OK"},`+tooLarge+`,{"result":"v"}]`)
	// Each request starts with the whole limit.
	p.want(t, request{path: "/pipeline", body: `[["size",200]]`}, 200, "["+x(192)+"]")
}

func TestMethodsAndPaths(t *testing.T) {
	p := newPair(t, Config{})
	const (
		unknown = `{"error":"ERR unknown path"}`
		method  = `{"error":"ERR method not allowed, use POST"}`
	)
	for _, m := range []string{"GET", "PUT", "DELETE", "OPTIONS"} {
		p.want(t, request{method: m}, 405, method)
		p.want(t, request{method: m, path: "/pipeline"}, 405, method)
	}
	for _, path := range []string{"/multi-exec", "/set/foo", "/pipeline/", "//", "pipeline", "/PIPELINE"} {
		p.want(t, request{path: path, body: `["GET","k"]`}, 404, unknown)
		p.want(t, request{path: path, method: "GET", auth: "-"}, 404, unknown)
	}
	// The path and the method are checked before the token.
	p.want(t, request{method: "GET", auth: "-"}, 405, method)
}

// failingBody fails after its data was read.
type failingBody struct {
	io.Reader
	reads int
}

func (b *failingBody) Read(p []byte) (int, error) {
	b.reads++
	n, err := b.Reader.Read(p)
	if err == io.EOF {
		err = errors.New("secret network error")
	}
	return n, err
}

func (b *failingBody) Close() error { return nil }

func TestAuthBeforeBody(t *testing.T) {
	p := newPair(t, Config{})
	body := &failingBody{Reader: strings.NewReader(`["GET","k"]`)}
	r := request{auth: "Bearer wrong"}.http(t.Context())
	r.Body = body
	rec := httptest.NewRecorder()
	p.http.ServeHTTP(rec, r)
	if rec.Code != 401 || body.reads != 0 {
		t.Errorf("rejected token: status %d after %d reads of the body", rec.Code, body.reads)
	}

	// With the right token the body is read, and its error isn't sent.
	r = request{}.http(t.Context())
	r.Body = body
	rec = httptest.NewRecorder()
	p.http.ServeHTTP(rec, r)
	if got := rec.Body.String(); rec.Code != 400 || got != `{"error":"ERR could not read the request body"}` {
		t.Errorf("body that can't be read: got %d %s", rec.Code, got)
	}
}

func TestServeKeepsNothing(t *testing.T) {
	h := newPair(t, Config{}).core
	req := request{body: `["SET","key","value"]`}.core()
	if status, reply := h.Serve(t.Context(), req, nil); status != 200 {
		t.Fatalf("got %d %s", status, reply)
	}
	for i := range req.Body {
		req.Body[i] = 'x'
	}
	if _, reply := h.Serve(t.Context(), request{body: `["GET","key"]`}.core(), nil); string(reply) != `{"result":"value"}` {
		t.Errorf("got %s", reply)
	}
}

func TestCancel(t *testing.T) {
	const canceled = `{"error":"ERR canceled before the command ran"}`
	cmds := testCommands(t)
	var cancel context.CancelFunc
	if err := cmds.Add(redgcon.Command{Name: "cancel", Arity: 1, Handler: func(conn *redgcon.Conn, _ [][]byte) {
		cancel()
		conn.WriteString("OK")
	}}); err != nil {
		t.Fatal(err)
	}
	p := newPair(t, Config{Commands: cmds})
	r := request{path: "/pipeline", body: `[["INCR","n"],["CANCEL"],["INCR","n"],["HELLO"]]`}
	const want = `[{"result":1},{"result":"OK"},` + canceled + `,` + canceled + `]`

	ctx, c := context.WithCancel(t.Context())
	cancel = c
	if status, reply := p.core.Serve(ctx, r.core(), nil); status != 200 || string(reply) != want {
		t.Errorf("Serve: got %d %s, want 200 %s", status, reply, want)
	}
	if status, reply := p.core.Serve(ctx, request{body: `["INCR","n"]`}.core(), nil); status != 400 || string(reply) != canceled {
		t.Errorf("Serve, canceled before: got %d %s, want 400 %s", status, reply, canceled)
	}

	ctx, c = context.WithCancel(t.Context())
	cancel = c
	rec := httptest.NewRecorder()
	p.http.ServeHTTP(rec, r.http(ctx))
	if rec.Code != 200 || rec.Body.String() != want {
		t.Errorf("ServeHTTP: got %d %s, want 200 %s", rec.Code, rec.Body, want)
	}

	p.want(t, request{body: `["GET","n"]`}, 200, `{"result":"1"}`)
}

// TestCancelDuringPolicy checks that a command doesn't run if the request is
// canceled while its policy decides.
func TestCancelDuringPolicy(t *testing.T) {
	const canceled = `{"error":"ERR canceled before the command ran"}`
	var cancel context.CancelFunc
	p := newPair(t, Config{Auth: func(context.Context, string) (Policy, error) {
		return func([][]byte) error {
			cancel()
			return nil
		}, nil
	}})
	r := request{body: `["INCR","n"]`}

	ctx, c := context.WithCancel(t.Context())
	cancel = c
	if status, reply := p.core.Serve(ctx, r.core(), nil); status != 400 || string(reply) != canceled {
		t.Errorf("Serve: got %d %s, want 400 %s", status, reply, canceled)
	}
	ctx, c = context.WithCancel(t.Context())
	cancel = c
	rec := httptest.NewRecorder()
	p.http.ServeHTTP(rec, r.http(ctx))
	if rec.Code != 400 || rec.Body.String() != canceled {
		t.Errorf("ServeHTTP: got %d %s, want 400 %s", rec.Code, rec.Body, canceled)
	}
	p.want(t, request{body: `["GET","n"]`}, 200, `{"result":null}`)
}

// TestPanic checks that a command's panic reaches the caller, and that its key
// can be used afterwards.
func TestPanic(t *testing.T) {
	cmds := testCommands(t)
	if err := cmds.Add(redgcon.Command{Name: "panic", Arity: 2, FirstKey: 1, LastKey: 1, KeyStep: 1, Handler: func(*redgcon.Conn, [][]byte) {
		panic("test")
	}}); err != nil {
		t.Fatal(err)
	}
	p := newPair(t, Config{Commands: cmds})
	for name, serve := range map[string]func(){
		"Serve":     func() { p.core.Serve(t.Context(), request{body: `["PANIC","k"]`}.core(), nil) },
		"ServeHTTP": func() { p.http.ServeHTTP(httptest.NewRecorder(), request{body: `["PANIC","k"]`}.http(t.Context())) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("%s didn't panic", name)
				}
			}()
			serve()
		}()
	}
	p.want(t, request{body: `["SET","k","v"]`}, 200, `{"result":"OK"}`)
}

func TestSharedKeyspace(t *testing.T) {
	// A Unix socket's path has a limit that t.TempDir can exceed.
	dir, err := os.MkdirTemp("", "rest")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "s.sock")
	cmds, ks := testCommands(t), keyspace.New()
	srv := &redgcon.Server{Addr: "unix://" + path, Handler: cmds.Serve, Keyspace: ks}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	t.Cleanup(func() {
		_ = srv.Shutdown(context.Background())
		if err := <-errc; !errors.Is(err, redgcon.ErrServerClosed) {
			t.Errorf("ListenAndServe: %v", err)
		}
	})
	var c net.Conn
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		if c, err = net.Dial("unix", path); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
	defer func() { _ = c.Close() }()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	resp := func(req, want string) {
		t.Helper()
		if _, err := c.Write([]byte(req)); err != nil {
			t.Fatal(err)
		}
		got := make([]byte, len(want))
		if _, err := io.ReadFull(c, got); err != nil || string(got) != want {
			t.Fatalf("%q: got %q, %v; want %q", req, got, err, want)
		}
	}

	h, err := New(Config{Commands: cmds, Keyspace: ks, Auth: Token(testToken)})
	if err != nil {
		t.Fatal(err)
	}
	resp("*3\r\n$3\r\nSET\r\n$1\r\na\r\n$4\r\nresp\r\n", "+OK\r\n")
	if _, reply := h.Serve(t.Context(), request{body: `["GET","a"]`}.core(), nil); string(reply) != `{"result":"resp"}` {
		t.Errorf("over HTTP: got %s", reply)
	}
	if _, reply := h.Serve(t.Context(), request{body: `["SET","b","http"]`}.core(), nil); string(reply) != `{"result":"OK"}` {
		t.Errorf("over HTTP: got %s", reply)
	}
	resp("*2\r\n$3\r\nGET\r\n$1\r\nb\r\n", "$4\r\nhttp\r\n")
}

// TestServeConcurrent runs requests with their own tokens and values at once:
// no reply holds another's data, and no token gets another's policy. Run it
// with -race.
func TestServeConcurrent(t *testing.T) {
	p := newPair(t, Config{Auth: func(_ context.Context, token string) (Policy, error) {
		return func(args [][]byte) error {
			if len(args) > 1 && !strings.HasPrefix(string(args[1]), token) {
				return errors.New("another token's key")
			}
			return nil
		}, nil
	}})
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			token := fmt.Sprintf("t%d", i)
			for n := range 200 {
				// The lengths differ, so that a stale byte would show.
				value := strings.Repeat(token, 1+(n*7+i)%50)
				r := request{
					path: "/pipeline", auth: "Bearer " + token,
					body: fmt.Sprintf(`[["SET","%s","%s"],["GET","%[1]s"],["GET","x"]]`, token, value),
				}
				want := `[{"result":"OK"},{"result":"` + value + `"},{"error":"NOPERM this token has no permissions to run the 'GET' command"}]`
				if status, got := p.do(t, r); status != 200 || got != want {
					t.Errorf("got %d %s, want %s", status, got, want)
					return
				}
			}
		})
	}
	wg.Wait()
}

func FuzzServe(f *testing.F) {
	for _, body := range []string{
		`["SET","k","v"]`, `["GET","k"]`, `[["SET","k",1],["GET","k"]]`, `[]`, `[[]]`, ``,
		`["raw","*1\r\n$1\r\na\r\n"]`, `["raw","%1\r\n+a\r\n:1\r\n"]`, `["\ud83d"]`, `["hello"]`,
	} {
		f.Add([]byte(body), false, false)
		f.Add([]byte(body), true, true)
	}
	cmds := testCommands(f)
	f.Fuzz(func(t *testing.T, body []byte, pipeline, b64 bool) {
		h, err := New(Config{Commands: cmds, Keyspace: keyspace.New(), Auth: Token("t"), MaxBodyBytes: 4096, MaxCommands: 8})
		if err != nil {
			t.Fatal(err)
		}
		req := &Request{Method: "POST", Authorization: "Bearer t", Body: body}
		if pipeline {
			req.Path = "/pipeline"
		}
		if b64 {
			req.Encoding = "base64"
		}
		status, reply := h.Serve(t.Context(), req, nil)
		if !jsontext.Value(reply).IsValid() {
			t.Errorf("invalid JSON: %q", reply)
		}
		switch status {
		case 200, 400, 413:
		default:
			t.Errorf("status %d", status)
		}
	})
}

// serveLoads are the requests that TestServeNoAllocs and BenchmarkServe send.
func serveLoads() map[string]request {
	return map[string]request{
		"get":         {body: `["GET","k"]`},
		"set":         {body: `["SET","k","0123456789abcdef"]`},
		"pipeline-16": {path: "/pipeline", body: "[" + strings.Repeat(`["GET","k"],["SET","k","0123456789abcdef"],`, 7) + `["GET","k"],["GET","k"]]`},
		"base64":      {encoding: "base64", body: `["GET","k"]`},
		"escapes":     {body: `["SET","k","\u00e9\n"]`},
	}
}

func TestServeNoAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector allocates, and drops values from a sync.Pool")
	}
	for name, r := range serveLoads() {
		t.Run(name, func(t *testing.T) {
			h := newPair(t, Config{}).core
			req := r.core()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var dst []byte
			run := func() {
				var status int
				if status, dst = h.Serve(ctx, req, dst[:0]); status != 200 {
					t.Fatalf("got %d %s", status, dst)
				}
			}
			// Create the key and grow the buffers.
			h.cmds.Exec(h.ks, [][]byte{[]byte("SET"), []byte("k"), []byte("0123456789abcdef")}, nil)
			for range 10 {
				run()
			}
			// AllocsPerRun rounds the average down, so count 100 calls as one
			// run. A garbage collection may empty the pool in the middle:
			// then try again.
			var n float64
			for range 5 {
				n = testing.AllocsPerRun(1, func() {
					for range 100 {
						run()
					}
				})
				if n == 0 {
					return
				}
			}
			t.Errorf("%v allocations in 100 calls, want 0", n)
		})
	}
}

func BenchmarkServe(b *testing.B) {
	loads := serveLoads()
	loads["set-64KiB"] = request{body: `["SET","k","` + strings.Repeat("x", 64<<10) + `"]`}
	for _, name := range []string{"get", "pipeline-16", "set-64KiB"} {
		b.Run(name, func(b *testing.B) {
			h := newPair(b, Config{}).core
			h.cmds.Exec(h.ks, [][]byte{[]byte("SET"), []byte("k"), []byte("0123456789abcdef")}, nil)
			req := loads[name].core()
			b.SetBytes(int64(len(req.Body)))
			b.ReportAllocs()
			var dst []byte
			for b.Loop() {
				_, dst = h.Serve(b.Context(), req, dst[:0])
			}
		})
	}
}

// BenchmarkServeHTTP measures what the net/http types add to Serve, without
// the network.
func BenchmarkServeHTTP(b *testing.B) {
	h := newPair(b, Config{}).http
	r := request{body: `["GET","k"]`}
	req := r.http(b.Context())
	body := strings.NewReader(r.body)
	req.Body = io.NopCloser(body)
	w := &discardWriter{header: http.Header{}}
	b.ReportAllocs()
	for b.Loop() {
		body.Reset(r.body)
		clear(w.header)
		h.ServeHTTP(w, req)
	}
}

type discardWriter struct{ header http.Header }

func (w *discardWriter) Header() http.Header         { return w.header }
func (w *discardWriter) WriteHeader(int)             {}
func (w *discardWriter) Write(b []byte) (int, error) { return len(b), nil }
