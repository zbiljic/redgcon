package redgcon

import (
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/zbiljic/redgcon/keyspace"
	"github.com/zbiljic/redgcon/resp"
)

// kvCommands returns a table of commands on a keyspace:
//
//	GET key, SET key value, INCR key
//	MGETN numkeys key... (keys found by Keys)
//	DBSIZE (every key)
//	SELECT index, INDEX (the selected database's index; declares no keys)
//	PEEK key (declares no keys, so using one panics)
func kvCommands(t testing.TB) *Commands {
	t.Helper()
	oneKey := func(c Command) Command {
		c.FirstKey, c.LastKey, c.KeyStep = 1, 1, 1
		return c
	}
	cmds := NewCommands()
	err := cmds.Add(
		oneKey(Command{Name: "get", Arity: 2, Handler: func(conn *Conn, args [][]byte) {
			v, found, err := conn.DB().String(args[1])
			switch {
			case err != nil:
				conn.WriteError(err.Error())
			case !found:
				conn.WriteNull()
			default:
				conn.WriteBulk(v)
			}
		}}),
		oneKey(Command{Name: "set", Arity: 3, Handler: func(conn *Conn, args [][]byte) {
			conn.DB().SetString(args[1], args[2])
			conn.WriteString("OK")
		}}),
		oneKey(Command{Name: "incr", Arity: 2, Handler: incr}),
		Command{
			Name: "mgetn", Arity: -3,
			Keys: func(args [][]byte, pos []int) []int {
				n, _ := strconv.Atoi(string(args[1]))
				for i := range n {
					pos = append(pos, 2+i)
				}
				return pos
			},
			Handler: func(conn *Conn, args [][]byte) {
				conn.WriteArray(len(args) - 2)
				for _, k := range args[2:] {
					v, _, _ := conn.DB().String(k)
					conn.WriteBulk(v)
				}
			},
		},
		Command{Name: "dbsize", Arity: 1, AllKeys: true, Handler: func(conn *Conn, _ [][]byte) {
			conn.WriteInt(conn.DB().Len())
		}},
		Command{Name: "select", Arity: 2, Handler: func(conn *Conn, args [][]byte) {
			n, _ := strconv.Atoi(string(args[1]))
			if err := conn.Select(n); err != nil {
				conn.WriteError(err.Error())
				return
			}
			conn.WriteString("OK")
		}},
		Command{Name: "index", Arity: 1, Handler: func(conn *Conn, _ [][]byte) {
			conn.WriteInt(conn.DB().Index())
		}},
		Command{Name: "peek", Arity: 2, Handler: func(conn *Conn, args [][]byte) {
			conn.DB().Exists(args[1])
		}},
	)
	if err != nil {
		t.Fatal(err)
	}
	return cmds
}

// incr adds one to the integer at args[1], without allocating once the
// value has room.
func incr(conn *Conn, args [][]byte) {
	db := conn.DB()
	v, _, err := db.String(args[1])
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	n, _ := strconv.ParseInt(string(v), 10, 64)
	n++
	var buf [20]byte
	db.SetString(args[1], strconv.AppendInt(buf[:0], n, 10))
	conn.WriteInt64(n)
}

func TestCommandsKeyspace(t *testing.T) {
	cmds := kvCommands(t)
	c := &Conn{ks: keyspace.New()}
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"GET", "a"}, "$-1\r\n"},
		{[]string{"SET", "a", "1"}, "+OK\r\n"},
		{[]string{"INCR", "a"}, ":2\r\n"},
		{[]string{"GET", "a"}, "$1\r\n2\r\n"},
		{[]string{"SET", "b", "x"}, "+OK\r\n"},
		{[]string{"MGETN", "2", "a", "b"}, "*2\r\n$1\r\n2\r\n$1\r\nx\r\n"},
		{[]string{"DBSIZE"}, ":2\r\n"},
		{[]string{"SELECT", "1"}, "+OK\r\n"},
		{[]string{"INDEX"}, ":1\r\n"},
		{[]string{"GET", "a"}, "$-1\r\n"},
		{[]string{"DBSIZE"}, ":0\r\n"},
		{[]string{"SELECT", "16"}, "-ERR DB index is out of range\r\n"},
		{[]string{"SELECT", "-1"}, "-ERR DB index is out of range\r\n"},
		{[]string{"DBSIZE"}, ":0\r\n"},
		{[]string{"SELECT", "0"}, "+OK\r\n"},
		{[]string{"INDEX"}, ":0\r\n"},
		{[]string{"DBSIZE"}, ":2\r\n"},
		{[]string{"COMMAND", "GETKEYS", "MGETN", "2", "a", "b"}, "*2\r\n$1\r\na\r\n$1\r\nb\r\n"},
		{[]string{"COMMAND", "GETKEYS", "MGETN", "0", "a"}, "-ERR The command has no key arguments\r\n"},
		{[]string{"COMMAND", "GETKEYS", "MGETN", "9", "a"}, "*1\r\n$1\r\na\r\n"},
	}
	for _, tt := range tests {
		if got := callOn(cmds, c, tt.args...); got != tt.want {
			t.Errorf("%q: got %q, want %q", tt.args, got, tt.want)
		}
	}
	info := call(cmds, resp.RESP2, "COMMAND", "INFO", "mgetn")
	if !strings.Contains(info, "*1\r\n+movablekeys\r\n") {
		t.Errorf("COMMAND INFO MGETN: %q", info)
	}
}

// TestCommandsUndeclaredKey checks that a command using a key it didn't
// declare panics, and leaves no lock held.
func TestCommandsUndeclaredKey(t *testing.T) {
	cmds := kvCommands(t)
	c := &Conn{ks: keyspace.New()}
	func() {
		defer func() {
			if r := recover(); r == nil || !strings.Contains(r.(string), "not declared") {
				t.Errorf("PEEK: recovered %v", r)
			}
		}()
		callOn(cmds, c, "PEEK", "a")
	}()
	callOn(cmds, c, "SET", "a", "1")
	func() {
		defer func() {
			if r := recover(); r == nil || !strings.Contains(r.(string), "not declared") {
				t.Errorf("PEEK after SET: recovered %v", r)
			}
		}()
		callOn(cmds, c, "PEEK", "a")
	}()
}

// TestCommandsPanicUnlocks checks that a command whose handler panics
// while it holds its key's lock releases the lock: another connection can
// then use the key.
func TestCommandsPanicUnlocks(t *testing.T) {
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
		callOn(cmds, &Conn{ks: ks}, "BOOM", "k")
	}()
	done := make(chan string, 1)
	go func() { done <- callOn(cmds, &Conn{ks: ks}, "SET", "k", "v") }()
	select {
	case got := <-done:
		if got != "+OK\r\n" {
			t.Fatalf("SET after the panic: %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SET after the panic is still waiting for the key's lock")
	}
}

// TestCommandsLocks runs INCR on the same keys from many connections at
// once: the table's locks keep every increment. Run it with -race.
func TestCommandsLocks(t *testing.T) {
	cmds := kvCommands(t)
	ks := keyspace.New()
	const conns, incrs = 8, 1000
	var wg sync.WaitGroup
	for range conns {
		wg.Go(func() {
			c := &Conn{ks: ks}
			for i := range incrs {
				callOn(cmds, c, "INCR", "k"+strconv.Itoa(i%4))
			}
		})
	}
	wg.Wait()
	c := &Conn{ks: ks}
	for i := range 4 {
		if got, want := callOn(cmds, c, "GET", "k"+strconv.Itoa(i)), bulk(strconv.Itoa(conns*incrs/4)); got != want {
			t.Errorf("k%d: %q, want %q", i, got, want)
		}
	}
}

// TestCommandsKeyspaceNoAllocs checks that running a command on a key,
// locks included, doesn't allocate.
func TestCommandsKeyspaceNoAllocs(t *testing.T) {
	cmds := kvCommands(t)
	c := &Conn{ks: keyspace.New()}
	callOn(cmds, c, "SET", "counter", "1")
	callOn(cmds, c, "MGETN", "1", "counter") // grows the key positions
	for _, args := range [][][]byte{
		{[]byte("GET"), []byte("counter")},
		{[]byte("INCR"), []byte("counter")},
		{[]byte("MGETN"), []byte("1"), []byte("counter")},
		{[]byte("DBSIZE")},
	} {
		zeroAllocs(t, func() {
			c.w.Reset(c.w.Bytes()[:0])
			cmds.Serve(c, args)
		})
	}
}

// BenchmarkCommandsKeyspace measures a command that locks its key.
func BenchmarkCommandsKeyspace(b *testing.B) {
	cmds := kvCommands(b)
	c := &Conn{ks: keyspace.New()}
	callOn(cmds, c, "SET", "counter", "1")
	args := [][]byte{[]byte("GET"), []byte("counter")}
	b.ReportAllocs()
	for b.Loop() {
		c.w.Reset(c.w.Bytes()[:0])
		cmds.Serve(c, args)
	}
}

func TestOnTickExpires(t *testing.T) {
	ks := keyspace.New()
	now := time.Unix(1000, 0)
	ks.Now = func() time.Time { return now }
	cmds := kvCommands(t)
	c := &Conn{ks: ks}
	callOn(cmds, c, "SET", "k", "v")
	db := c.DB()
	db.Begin(ks, 0)
	db.Declare([]byte("k"))
	db.Lock()
	db.Expire([]byte("k"), now.Add(time.Second))
	db.Unlock()
	now = now.Add(time.Second)

	e := &events{srv: &Server{}, ks: ks}
	if d, _ := e.OnTick(); d != expireInterval {
		t.Errorf("delay %v with few expired keys", d)
	}
	if got := callOn(cmds, c, "DBSIZE"); got != ":0\r\n" {
		t.Errorf("DBSIZE after OnTick: %q", got)
	}

	for i := range expireBatch {
		k := "k" + strconv.Itoa(i)
		callOn(cmds, c, "SET", k, "v")
		db.Begin(ks, 0)
		db.Declare([]byte(k))
		db.Lock()
		db.Expire([]byte(k), now.Add(time.Second))
		db.Unlock()
	}
	now = now.Add(time.Second)
	if d, _ := e.OnTick(); d != expireBusyInterval {
		t.Errorf("delay %v with many expired keys", d)
	}
}
