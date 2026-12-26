package redgcon

import (
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/zbiljic/redgcon/keyspace"
)

// exec runs args, given as strings, on t with Exec and returns the reply.
func exec(t *Commands, ks *keyspace.Keyspace, args ...string) string {
	b := make([][]byte, len(args))
	for i, a := range args {
		b[i] = []byte(a)
	}
	return string(t.Exec(ks, b, nil))
}

func TestExec(t *testing.T) {
	cmds := kvCommands(t)
	ks := keyspace.New()
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"GET", "k"}, "$-1\r\n"},
		{[]string{"SET", "k", "v"}, "+OK\r\n"},
		{[]string{"get", "k"}, "$1\r\nv\r\n"},
		{[]string{"MGETN", "1", "k"}, "*1\r\n$1\r\nv\r\n"},
		{[]string{"NOPE", "k"}, "-ERR unknown command 'NOPE', with args beginning with: 'k' \r\n"},
		{[]string{"GET"}, "-ERR wrong number of arguments for 'get' command\r\n"},
		{nil, "-ERR empty command\r\n"},
	}
	for _, tt := range tests {
		if got := exec(cmds, ks, tt.args...); got != tt.want {
			t.Errorf("%q: got %q, want %q", tt.args, got, tt.want)
		}
	}

	dst := []byte("kept ")
	for range 2 {
		dst = cmds.Exec(ks, [][]byte{[]byte("GET"), []byte("k")}, dst)
	}
	if got, want := string(dst), "kept $1\r\nv\r\n$1\r\nv\r\n"; got != want {
		t.Errorf("appending: got %q, want %q", got, want)
	}

	if got, want := exec(cmds, nil, "COMMAND", "COUNT"), exec(cmds, ks, "COMMAND", "COUNT"); got != want {
		t.Errorf("COMMAND COUNT without a keyspace: got %q, want %q", got, want)
	}
}

// TestExecFresh checks that a command starts with a new connection state
// whatever the command before it changed.
func TestExecFresh(t *testing.T) {
	cmds := kvCommands(t)
	err := cmds.Add(
		Command{Name: "setcontext", Arity: 1, Handler: func(conn *Conn, _ [][]byte) {
			conn.SetContext("ctx")
			conn.WriteString("OK")
		}},
		Command{Name: "close", Arity: 1, Handler: func(conn *Conn, _ [][]byte) {
			_ = conn.Close()
			conn.WriteString("OK")
		}},
		Command{Name: "state", Arity: 1, Handler: func(conn *Conn, _ [][]byte) {
			conn.WriteString(fmt.Sprintf("db %d, RESP%d, name %q, context %v, id %d, addr %v, closing %v",
				conn.DB().Index(), conn.Protocol(), conn.Name(), conn.Context(), conn.ID(), conn.RemoteAddr(), conn.closing))
		}},
	)
	if err != nil {
		t.Fatal(err)
	}
	ks := keyspace.New()
	const fresh = "+db 0, RESP2, name \"\", context <nil>, id 0, addr <nil>, closing false\r\n"
	for _, args := range [][]string{
		{"STATE"},
		{"SELECT", "1"},
		{"HELLO", "3", "SETNAME", "x"},
		{"SETCONTEXT"},
		{"CLOSE"},
	} {
		if got := exec(cmds, ks, args...); got == "" || got[0] == '-' {
			t.Errorf("%q: %q", args, got)
		}
		if got := exec(cmds, ks, "STATE"); got != fresh {
			t.Errorf("after %q: got %q, want %q", args, got, fresh)
		}
	}
}

// TestExecConcurrent runs INCR on the same keys with Exec and on
// connections at once: no increment is lost. Run it with -race.
func TestExecConcurrent(t *testing.T) {
	cmds := kvCommands(t)
	ks := keyspace.New()
	const each, incrs = 4, 1000
	var wg sync.WaitGroup
	for range each {
		wg.Go(func() {
			for i := range incrs {
				exec(cmds, ks, "INCR", "k"+strconv.Itoa(i%4))
			}
		})
		wg.Go(func() {
			c := &Conn{ks: ks}
			for i := range incrs {
				callOn(cmds, c, "INCR", "k"+strconv.Itoa(i%4))
			}
		})
	}
	wg.Wait()
	for i := range 4 {
		if got, want := exec(cmds, ks, "GET", "k"+strconv.Itoa(i)), bulk(strconv.Itoa(2*each*incrs/4)); got != want {
			t.Errorf("k%d: %q, want %q", i, got, want)
		}
	}
}

// TestExecPanicUnlocks checks that a handler's panic reaches the caller of
// Exec and leaves the command's key unlocked.
func TestExecPanicUnlocks(t *testing.T) {
	cmds := kvCommands(t)
	err := cmds.Add(Command{
		Name: "boom", Arity: 2, FirstKey: 1, LastKey: 1, KeyStep: 1,
		Handler: func(*Conn, [][]byte) { panic("boom") },
	})
	if err != nil {
		t.Fatal(err)
	}
	ks := keyspace.New()
	func() {
		defer func() {
			if r := recover(); r != "boom" {
				t.Errorf("BOOM: recovered %v", r)
			}
		}()
		exec(cmds, ks, "BOOM", "k")
	}()
	done := make(chan string, 1)
	go func() { done <- exec(cmds, ks, "SET", "k", "v") }()
	select {
	case got := <-done:
		if got != "+OK\r\n" {
			t.Fatalf("SET after the panic: %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SET after the panic is still waiting for the key's lock")
	}
}

// TestExecNoAllocs checks that Exec doesn't allocate once its pool holds a
// connection and dst has room.
func TestExecNoAllocs(t *testing.T) {
	cmds := kvCommands(t)
	ks := keyspace.New()
	exec(cmds, ks, "SET", "counter", "1")
	var dst []byte
	for _, args := range [][][]byte{
		{[]byte("GET"), []byte("counter")},
		{[]byte("INCR"), []byte("counter")},
		{[]byte("MGETN"), []byte("1"), []byte("counter")},
		{[]byte("DBSIZE")},
	} {
		zeroAllocs(t, func() { dst = cmds.Exec(ks, args, dst[:0]) })
	}
}

// BenchmarkExec measures a command that locks its key, as
// BenchmarkCommandsKeyspace does, with Exec.
func BenchmarkExec(b *testing.B) {
	cmds := kvCommands(b)
	ks := keyspace.New()
	exec(cmds, ks, "SET", "counter", "1")
	args := [][]byte{[]byte("GET"), []byte("counter")}
	var dst []byte
	b.ReportAllocs()
	for b.Loop() {
		dst = cmds.Exec(ks, args, dst[:0])
	}
}
