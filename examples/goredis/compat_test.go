package main

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/zbiljic/redgcon"
	_ "github.com/zbiljic/redgcon/examples/commands/kv"
)

// serve starts a server of redgcon.DefaultCommands, which the kv package
// fills, on a Unix socket and returns the socket's path once it accepts
// connections. It runs several event loops, as examples/server does, so
// that commands on different connections run at the same time.
func serve(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "goredis")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "s.sock")
	srv := &redgcon.Server{Addr: "unix://" + path, NumEventLoop: 4}
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	t.Cleanup(func() {
		_ = srv.Shutdown(context.Background())
		if err := <-errc; !errors.Is(err, redgcon.ErrServerClosed) {
			t.Errorf("ListenAndServe: %v", err)
		}
	})
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		c, err := net.Dial("unix", path)
		if err == nil {
			_ = c.Close()
			return path
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
}

// client returns a go-redis client of the server at path, closed when the
// test ends. opt sets the options other than the address. The client
// doesn't retry, so a connection the server drops fails the test.
func client(t *testing.T, path string, opt redis.Options) *redis.Client {
	t.Helper()
	opt.MaxRetries = -1
	opt.Network = "unix"
	opt.Addr = path
	c := redis.NewClient(&opt)
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestGoRedisHandshake(t *testing.T) {
	// Default options, retries included: only the address is set.
	c := redis.NewClient(&redis.Options{Addr: serve(t)})
	t.Cleanup(func() { _ = c.Close() })
	got, err := c.Ping(t.Context()).Result()
	if err != nil || got != "PONG" {
		t.Fatalf("Ping = %q, %v; want PONG", got, err)
	}
}

func TestGoRedis(t *testing.T) {
	path := serve(t)
	for _, proto := range []int{2, 3} {
		t.Run("resp"+strconv.Itoa(proto), func(t *testing.T) {
			ctx := t.Context()
			c := client(t, path, redis.Options{Protocol: proto})
			if err := c.FlushDB(ctx).Err(); err != nil {
				t.Fatalf("FlushDB: %v", err)
			}
			if got := helloProto(t, c); got != int64(proto) {
				t.Errorf("HELLO proto = %d, want %d", got, proto)
			}
			t.Run("commands", func(t *testing.T) { testCommands(t, c) })
			t.Run("pipeline", func(t *testing.T) { testPipeline(t, c) })
			t.Run("select", func(t *testing.T) { testSelect(t, path, c, proto) })
			t.Run("command", func(t *testing.T) { testCommandInfo(t, c) })
		})
	}
}

// helloProto returns the protocol HELLO reports for c's connection, in
// either protocol's reply shape.
func helloProto(t *testing.T, c *redis.Client) int64 {
	t.Helper()
	v, err := c.Do(t.Context(), "hello").Result()
	if err != nil {
		t.Fatalf("HELLO: %v", err)
	}
	switch v := v.(type) {
	case map[any]any:
		n, _ := v["proto"].(int64)
		return n
	case []any:
		for i := 0; i+1 < len(v); i += 2 {
			if v[i] == "proto" {
				n, _ := v[i+1].(int64)
				return n
			}
		}
	}
	t.Fatalf("HELLO = %#v, want a map with proto", v)
	return 0
}

// testCommands runs the kv commands and checks each result is Redis's.
func testCommands(t *testing.T, c *redis.Client) {
	ctx := t.Context()
	check := func(name string, got, want any, err error) {
		t.Helper()
		if err != nil || got != want {
			t.Errorf("%s = %v, %v; want %v", name, got, err, want)
		}
	}
	s, err := c.Set(ctx, "k", "v", 0).Result()
	check("SET k v", s, "OK", err)
	s, err = c.Get(ctx, "k").Result()
	check("GET k", s, "v", err)
	if _, err := c.Get(ctx, "missing").Result(); !errors.Is(err, redis.Nil) {
		t.Errorf("GET missing error = %v, want redis.Nil", err)
	}
	n, err := c.Incr(ctx, "n").Result()
	check("INCR n", n, int64(1), err)
	n, err = c.Incr(ctx, "n").Result()
	check("INCR n", n, int64(2), err)
	_, err = c.Incr(ctx, "k").Result()
	if err == nil || err.Error() != "ERR value is not an integer or out of range" {
		t.Errorf("INCR k error = %v, want ERR value is not an integer or out of range", err)
	}
	b, err := c.Expire(ctx, "k", time.Minute).Result()
	check("EXPIRE k 60", b, true, err)
	ttl, err := c.TTL(ctx, "k").Result()
	if err != nil || ttl <= 0 || ttl > time.Minute {
		t.Errorf("TTL k = %v, %v; want (0, 1m]", ttl, err)
	}
	ttl, err = c.TTL(ctx, "n").Result()
	check("TTL n", ttl, time.Duration(-1), err)
	ttl, err = c.TTL(ctx, "missing").Result()
	check("TTL missing", ttl, time.Duration(-2), err)
	s, err = c.Set(ctx, "e", "1", 30*time.Second).Result()
	check("SET e 1 EX 30", s, "OK", err)
	n, err = c.Exists(ctx, "k", "n", "missing").Result()
	check("EXISTS k n missing", n, int64(2), err)
	s, err = c.Type(ctx, "k").Result()
	check("TYPE k", s, "string", err)
	s, err = c.Type(ctx, "missing").Result()
	check("TYPE missing", s, "none", err)
	n, err = c.DBSize(ctx).Result()
	check("DBSIZE", n, int64(3), err)
	n, err = c.Del(ctx, "k", "missing").Result()
	check("DEL k missing", n, int64(1), err)
	s, err = c.FlushDB(ctx).Result()
	check("FLUSHDB", s, "OK", err)
	n, err = c.DBSize(ctx).Result()
	check("DBSIZE after FLUSHDB", n, int64(0), err)
}

// testPipeline sends 100 commands in one pipeline and checks every reply.
func testPipeline(t *testing.T, c *redis.Client) {
	ctx := t.Context()
	if err := c.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB: %v", err)
	}
	cmds, err := c.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i := range 50 {
			k := "p" + strconv.Itoa(i)
			p.Set(ctx, k, i, 0)
			p.Incr(ctx, k)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("pipeline: %v", err)
	}
	if len(cmds) != 100 {
		t.Fatalf("pipeline ran %d commands, want 100", len(cmds))
	}
	for i := range 50 {
		if s := cmds[2*i].(*redis.StatusCmd).Val(); s != "OK" {
			t.Errorf("SET p%d = %q, want OK", i, s)
		}
		if n := cmds[2*i+1].(*redis.IntCmd).Val(); n != int64(i+1) {
			t.Errorf("INCR p%d = %d, want %d", i, n, i+1)
		}
	}
	if err := c.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB: %v", err)
	}
}

// testSelect checks a client on database 1 doesn't share keys with c, a
// client on database 0.
func testSelect(t *testing.T, path string, c *redis.Client, proto int) {
	ctx := t.Context()
	c1 := client(t, path, redis.Options{Protocol: proto, DB: 1})
	if err := c1.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB on 1: %v", err)
	}
	if err := c1.Set(ctx, "only1", "x", 0).Err(); err != nil {
		t.Fatalf("SET on 1: %v", err)
	}
	if s, err := c1.Get(ctx, "only1").Result(); err != nil || s != "x" {
		t.Errorf("GET on 1 = %q, %v; want x", s, err)
	}
	if _, err := c.Get(ctx, "only1").Result(); !errors.Is(err, redis.Nil) {
		t.Errorf("GET on 0 error = %v, want redis.Nil", err)
	}
	if n, err := c.DBSize(ctx).Result(); err != nil || n != 0 {
		t.Errorf("DBSIZE on 0 = %d, %v; want 0", n, err)
	}
	if err := c1.FlushDB(ctx).Err(); err != nil {
		t.Fatalf("FlushDB on 1: %v", err)
	}
}

// testCommandInfo checks go-redis parses the server's COMMAND reply.
func testCommandInfo(t *testing.T, c *redis.Client) {
	cmds, err := c.Command(t.Context()).Result()
	if err != nil {
		t.Fatalf("COMMAND: %v", err)
	}
	get, ok := cmds["get"]
	if !ok {
		t.Fatalf("COMMAND has no get among %d commands", len(cmds))
	}
	if get.Arity != 2 || get.FirstKeyPos != 1 || get.LastKeyPos != 1 || get.StepCount != 1 || !get.ReadOnly {
		t.Errorf("get = %+v, want arity 2, keys 1 1 1, readonly", get)
	}
	for _, name := range []string{"set", "incr", "command", "hello"} {
		if _, ok := cmds[name]; !ok {
			t.Errorf("COMMAND has no %s", name)
		}
	}
}

func TestGoRedisConcurrent(t *testing.T) {
	ctx := t.Context()
	c := client(t, serve(t), redis.Options{})
	const workers, each = 8, 1000
	var wg sync.WaitGroup
	errc := make(chan error, workers)
	for range workers {
		wg.Go(func() {
			for range each {
				if err := c.Incr(ctx, "shared").Err(); err != nil {
					errc <- err
					return
				}
			}
		})
	}
	wg.Wait()
	close(errc)
	for err := range errc {
		t.Errorf("INCR: %v", err)
	}
	if s, err := c.Get(ctx, "shared").Result(); err != nil || s != strconv.Itoa(workers*each) {
		t.Errorf("GET shared = %q, %v; want %d", s, err, workers*each)
	}
}

func TestRun(t *testing.T) {
	var out strings.Builder
	if err := run(t.Context(), serve(t), &out); err != nil {
		t.Fatalf("run: %v", err)
	}
	for _, want := range []string{
		"greeting = hello\n",
		"counter = 1\n",
		"pipeline = [1 2 3 4 5 6 7 8 9 10]\n",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("output %q lacks %q", out.String(), want)
		}
	}
	// The server rounds the time to live to whole seconds, so a slow run
	// can see 59.
	if !strings.Contains(out.String(), "session expires in 1m0s\n") &&
		!strings.Contains(out.String(), "session expires in 59s\n") {
		t.Errorf("output %q lacks a session TTL of 1m0s or 59s", out.String())
	}
}
