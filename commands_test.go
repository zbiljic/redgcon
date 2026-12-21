package redgcon

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/zbiljic/redgcon/resp"
)

// call runs args, given as strings, on t with a new connection in protocol
// p and returns the reply.
func call(t *Commands, p resp.Protocol, args ...string) string {
	var c Conn
	c.SetProtocol(p)
	return callOn(t, &c, args...)
}

// callOn runs args on t with the connection c and returns the reply.
func callOn(t *Commands, c *Conn, args ...string) string {
	c.w.Reset(nil)
	b := make([][]byte, len(args))
	for i, a := range args {
		b[i] = []byte(a)
	}
	t.Serve(c, b)
	return string(c.w.Bytes())
}

// reply is a Handler that replies with its arguments after the name, joined
// by spaces.
func reply(conn *Conn, args [][]byte) {
	conn.WriteString(string(bytes.Join(args[1:], []byte(" "))))
}

func noop(*Conn, [][]byte) {}

// testCommands returns a table with GET (exactly 2 arguments, one key),
// MSET (an odd number of at least 3, keys at every other one) and SUM (at
// least 1, no keys).
func testCommands(t testing.TB) *Commands {
	t.Helper()
	cmds := NewCommands()
	err := cmds.Add(
		Command{
			Name: "GET", Arity: 2, Flags: FlagReadOnly | FlagFast,
			FirstKey: 1, LastKey: 1, KeyStep: 1,
			Summary: "Returns the string value of a key.", Since: "1.0.0",
			Group: "string", Complexity: "O(1)", Handler: reply,
		},
		Command{
			Name: "mset", Arity: -3, Flags: FlagWrite | FlagDenyOOM,
			FirstKey: 1, LastKey: -1, KeyStep: 2, Handler: reply,
		},
		Command{Name: "Sum", Arity: -1, Handler: reply},
	)
	if err != nil {
		t.Fatal(err)
	}
	return cmds
}

func TestCommandsServe(t *testing.T) {
	cmds := testCommands(t)
	long := strings.Repeat("a", 200)
	tests := []struct {
		args []string
		want string
	}{
		{[]string{"GET", "k"}, "+k\r\n"},
		{[]string{"get", "k"}, "+k\r\n"},
		{[]string{"gEt", "k"}, "+k\r\n"},
		{[]string{"SUM"}, "+\r\n"},
		{[]string{"sum", "1", "2"}, "+1 2\r\n"},
		{[]string{"GET"}, "-ERR wrong number of arguments for 'get' command\r\n"},
		{[]string{"GET", "a", "b"}, "-ERR wrong number of arguments for 'get' command\r\n"},
		{[]string{"MSET", "a"}, "-ERR wrong number of arguments for 'mset' command\r\n"},
		{[]string{"MSET", "a", "1", "b", "2"}, "+a 1 b 2\r\n"},
		{[]string{"NOPE"}, "-ERR unknown command 'NOPE', with args beginning with: \r\n"},
		{
			[]string{"nope", "a", "b c"},
			"-ERR unknown command 'nope', with args beginning with: 'a' 'b c' \r\n",
		},
		{
			// Like GET, but longer than any name in the table.
			[]string{"GETTER", "k"},
			"-ERR unknown command 'GETTER', with args beginning with: 'k' \r\n",
		},
		{
			// The name and the arguments are each cut to 128 bytes.
			[]string{long, long, "x"},
			"-ERR unknown command '" + long[:128] + "', with args beginning with: '" + long[:128] + "' \r\n",
		},
		{
			[]string{"nope", strings.Repeat("b", 100), long},
			"-ERR unknown command 'nope', with args beginning with: '" + strings.Repeat("b", 100) + "' '" +
				long[:25] + "' \r\n",
		},
	}
	for _, tt := range tests {
		if got := call(cmds, resp.RESP2, tt.args...); got != tt.want {
			t.Errorf("%q: got %q, want %q", tt.args, got, tt.want)
		}
	}

	var c Conn
	cmds.Serve(&c, nil)
	if got := string(c.w.Bytes()); got != "-ERR empty command\r\n" {
		t.Errorf("no arguments: got %q", got)
	}
}

func TestCommandsAdd(t *testing.T) {
	ok := Command{Name: "x", Arity: 1, Handler: noop}
	with := func(f func(c *Command)) Command {
		c := ok
		f(&c)
		return c
	}
	bad := []Command{
		with(func(c *Command) { c.Name = "" }),
		with(func(c *Command) { c.Name = strings.Repeat("a", maxNameLen+1) }),
		with(func(c *Command) { c.Name = "a b" }),
		with(func(c *Command) { c.Name = "a\x7f" }),
		with(func(c *Command) { c.Name = "é" }),
		with(func(c *Command) { c.Arity = 0 }),
		with(func(c *Command) { c.Handler = nil }),
		with(func(c *Command) { c.FirstKey = -1 }),
		with(func(c *Command) { c.LastKey = 1 }),
		with(func(c *Command) { c.KeyStep = 1 }),
		with(func(c *Command) { c.Arity, c.FirstKey, c.LastKey = 3, 1, 1 }),
		with(func(c *Command) { c.Arity, c.FirstKey, c.KeyStep = 3, 1, 1 }),
		with(func(c *Command) { c.Arity, c.FirstKey, c.LastKey, c.KeyStep = 3, 2, 1, 1 }),
		with(func(c *Command) { c.Arity, c.FirstKey, c.LastKey, c.KeyStep = 3, 1, 3, 1 }),
		with(func(c *Command) { c.Arity, c.FirstKey, c.LastKey, c.KeyStep = 3, 3, -1, 1 }),
		with(func(c *Command) { c.Flags = 1 << len(flagNames) }),
		with(func(c *Command) { c.Name = "COMMAND" }), // a built-in
	}
	for _, cmd := range bad {
		cmds := NewCommands()
		// A valid command in the same call isn't added either.
		if err := cmds.Add(Command{Name: "fine", Arity: 1, Handler: noop}, cmd); err == nil {
			t.Errorf("%+v: added", cmd)
		} else if !strings.HasPrefix(err.Error(), "redgcon: command ") {
			t.Errorf("%+v: error %q", cmd, err)
		}
		if got := call(cmds, resp.RESP2, "COMMAND", "COUNT"); got != ":2\r\n" {
			t.Errorf("%+v: COMMAND COUNT %q after a failed Add", cmd, got)
		}
	}

	good := []Command{
		ok,
		with(func(c *Command) { c.Name = strings.Repeat("a", maxNameLen) }),
		with(func(c *Command) { c.Name = "json.get|x!~" }),
		with(func(c *Command) { c.Arity = -1 }),
		with(func(c *Command) { c.Arity, c.FirstKey, c.LastKey, c.KeyStep = 2, 1, 1, 1 }),
		with(func(c *Command) { c.Arity, c.FirstKey, c.LastKey, c.KeyStep = -2, 1, -1, 1 }),
		with(func(c *Command) { c.Arity, c.FirstKey, c.LastKey, c.KeyStep = -2, 5, 9, 2 }),
	}
	for _, cmd := range good {
		if err := NewCommands().Add(cmd); err != nil {
			t.Errorf("%+v: %v", cmd, err)
		}
	}

	cmds := NewCommands()
	if err := cmds.Add(ok, with(func(c *Command) { c.Name = "X" })); err == nil {
		t.Error("two commands of the same name added in one call")
	}
	if err := cmds.Add(ok); err != nil {
		t.Fatal(err)
	}
	if err := cmds.Add(with(func(c *Command) { c.Name = "X" })); err == nil {
		t.Error("a command added twice")
	}
}

// TestCommandsZero checks that Add makes a zero table ready, with the
// built-in commands.
func TestCommandsZero(t *testing.T) {
	var cmds Commands
	if err := cmds.Add(Command{Name: "x", Arity: 1, Handler: noop}); err != nil {
		t.Fatal(err)
	}
	if got := call(&cmds, resp.RESP2, "COMMAND", "LIST"); got != "*3\r\n"+bulk("command")+bulk("hello")+bulk("x") {
		t.Fatalf("COMMAND LIST: %q", got)
	}
}

func TestRegister(t *testing.T) {
	cmds := NewCommands()
	mustAdd(cmds, []Command{{Name: "x", Arity: 1, Handler: noop}})
	defer func() {
		if recover() == nil {
			t.Fatal("adding a command twice didn't panic")
		}
	}()
	mustAdd(cmds, []Command{{Name: "x", Arity: 1, Handler: noop}})
}

// TestCommandsNoAllocs checks that looking up a command, in any case,
// replying to a wrong number of arguments and the built-in commands don't
// allocate. An unknown command does: its error quotes the request.
func TestCommandsNoAllocs(t *testing.T) {
	cmds := NewCommands()
	if err := cmds.Add(Command{Name: "nop", Arity: 2, FirstKey: 1, LastKey: 1, KeyStep: 1, Handler: noop}); err != nil {
		t.Fatal(err)
	}
	var c Conn
	for _, args := range [][][]byte{
		{[]byte("NoP"), []byte("key")},
		{[]byte("nop")},
		{[]byte("HELLO"), []byte("3"), []byte("AUTH"), []byte("default"), []byte("pw")},
		{[]byte("COMMAND")},
		{[]byte("COMMAND"), []byte("DOCS"), []byte("hello"), []byte("x")},
		{[]byte("COMMAND"), []byte("GETKEYS"), []byte("nop"), []byte("key")},
	} {
		zeroAllocs(t, func() {
			c.w.Reset(c.w.Bytes()[:0])
			cmds.Serve(&c, args)
		})
	}
}

func BenchmarkCommands(b *testing.B) {
	cmds := testCommands(b)
	if err := cmds.Add(Command{Name: "nop", Arity: 2, Handler: noop}); err != nil {
		b.Fatal(err)
	}
	args := [][]byte{[]byte("NoP"), []byte("key")}
	var c Conn
	b.ReportAllocs()
	for b.Loop() {
		c.w.Reset(c.w.Bytes()[:0])
		cmds.Serve(&c, args)
	}
}

// TestCommandsHugeKeyStep checks that a key step past the arguments takes
// only the first key, rather than overflowing the position.
func TestCommandsHugeKeyStep(t *testing.T) {
	cmds := NewCommands()
	err := cmds.Add(Command{
		Name: "x", Arity: -2, FirstKey: 1, LastKey: -1, KeyStep: math.MaxInt, Handler: reply,
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := call(cmds, resp.RESP2, "COMMAND", "GETKEYS", "x", "a", "b"), "*1\r\n"+bulk("a"); got != want {
		t.Fatalf("GETKEYS: %q, want %q", got, want)
	}
}
