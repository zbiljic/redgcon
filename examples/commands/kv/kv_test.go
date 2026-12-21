package kv_test

import (
	"bufio"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/zbiljic/redgcon"
	_ "github.com/zbiljic/redgcon/examples/commands/kv"
)

// serve starts a server of redgcon.DefaultCommands on a Unix socket and
// returns a connection to it.
func serve(t *testing.T) net.Conn {
	t.Helper()
	dir, err := os.MkdirTemp("", "kv")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	path := filepath.Join(dir, "s.sock")
	srv := &redgcon.Server{Addr: "unix://" + path}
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
			t.Cleanup(func() { _ = c.Close() })
			_ = c.SetDeadline(time.Now().Add(10 * time.Second))
			return c
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
	}
}

func TestKV(t *testing.T) {
	c := serve(t)
	r := bufio.NewReader(c)
	tests := []struct{ req, want string }{
		{"PING", "+PONG"},
		{"ECHO hi", "$2 hi"},
		{"GET a", "$-1"},
		{"SET a 1", "+OK"},
		{"GET a", "$1 1"},
		{"INCR a", ":2"},
		{"INCR n", ":1"},
		{"SET s x", "+OK"},
		{"INCR s", "-ERR value is not an integer or out of range"},
		{"SET big 9223372036854775807", "+OK"},
		{"INCR big", "-ERR value is not an integer or out of range"},
		{"TYPE a", "+string"},
		{"TYPE none", "+none"},
		{"EXISTS a n none", ":2"},
		{"TTL a", ":-1"},
		{"TTL none", ":-2"},
		{"EXPIRE a 100", ":1"},
		{"EXPIRE none 100", ":0"},
		{"TTL a", ":100"},
		{"INCR a", ":3"}, // keeps the expiry
		{"TTL a", ":100"},
		{"SET a 5", "+OK"}, // removes it
		{"TTL a", ":-1"},
		{"SET e v EX 50", "+OK"},
		{"TTL e", ":50"},
		{"SET e v px 2000", "+OK"},
		{"TTL e", ":2"},
		{"SET e v EX 0", "-ERR invalid expire time in 'set' command"},
		{"SET e v EX x", "-ERR value is not an integer or out of range"},
		{"SET e v KEEP 1", "-ERR syntax error"},
		{"SET e v EX", "-ERR syntax error"},
		{"EXPIRE e -1", ":1"},
		{"EXISTS e", ":0"},
		{"DBSIZE", ":4"}, // a, n, s, big
		{"DEL a n none", ":2"},
		{"DBSIZE", ":2"},
		{"SELECT 1", "+OK"},
		{"DBSIZE", ":0"},
		{"SELECT 16", "-ERR DB index is out of range"},
		{"SELECT x", "-ERR value is not an integer or out of range"},
		{"SELECT 0", "+OK"},
		{"FLUSHDB invalid", "-ERR syntax error"},
		{"FLUSHDB SYNC x", "-ERR syntax error"},
		{"FLUSHDB \u017fync", "-ERR syntax error"}, // folds to "sync" in Unicode
		{"DBSIZE", ":2"},
		{"FLUSHDB async", "+OK"},
		{"DBSIZE", ":0"},
		{"FLUSHDB", "+OK"},
		{"GET", "-ERR wrong number of arguments for 'get' command"},
		{"QUIT", "+OK"},
	}
	for _, tt := range tests {
		if _, err := io.WriteString(c, tt.req+"\r\n"); err != nil {
			t.Fatal(err)
		}
		got, err := readReply(r)
		if err != nil {
			t.Fatalf("%s: %v", tt.req, err)
		}
		if got != tt.want {
			t.Errorf("%s: got %q, want %q", tt.req, got, tt.want)
		}
	}
}

// readReply reads a simple reply or a bulk string, and returns it on one
// line: a bulk string as "$len value".
func readReply(r *bufio.Reader) (string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return "", err
	}
	line = strings.TrimSuffix(line, "\r\n")
	if !strings.HasPrefix(line, "$") || line == "$-1" {
		return line, nil
	}
	n, err := strconv.Atoi(line[1:])
	if err != nil {
		return "", err
	}
	b := make([]byte, n+2)
	if _, err := io.ReadFull(r, b); err != nil {
		return "", err
	}
	return line + " " + string(b[:n]), nil
}
