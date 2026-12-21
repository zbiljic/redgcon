package redgcon

import (
	"bytes"
	"math"
	"math/bits"
	"strings"

	"github.com/zbiljic/redgcon/resp"
)

// builtins returns the commands every table has: COMMAND and HELLO. They
// answer from t, so they are made for each table.
func (t *Commands) builtins() []Command {
	return []Command{
		{
			Name:       "command",
			Arity:      -1,
			Flags:      FlagLoading | FlagStale,
			Summary:    "Returns detailed information about all commands.",
			Since:      "2.8.13",
			Group:      "server",
			Complexity: "O(N) where N is the total number of commands",
			Handler:    t.command,
		},
		{
			Name:       "hello",
			Arity:      -1,
			Flags:      FlagNoScript | FlagLoading | FlagStale | FlagFast | FlagNoAuth,
			Summary:    "Handshakes with the server.",
			Since:      "6.0.0",
			Group:      "connection",
			Complexity: "O(1)",
			Handler:    t.hello,
		},
	}
}

// is reports whether arg is name, ignoring case. name is in upper case.
func is(arg []byte, name string) bool {
	return len(arg) == len(name) && bytes.EqualFold(arg, []byte(name))
}

var commandHelp = []string{
	"COMMAND <subcommand> [<arg> [value] [opt] ...]. Subcommands are:",
	"(no subcommand)",
	"    Return details about all commands.",
	"COUNT",
	"    Return the total number of commands.",
	"DOCS [<command-name> ...]",
	"    Return documentation about the given commands, or all of them.",
	"GETKEYS <full-command>",
	"    Return the keys from a full command.",
	"INFO [<command-name> ...]",
	"    Return details about the given commands, or all of them.",
	"LIST",
	"    Return a list of all command names.",
	"HELP",
	"    Print this help.",
}

// command answers COMMAND and its subcommands.
func (t *Commands) command(conn *Conn, args [][]byte) {
	if len(args) == 1 {
		conn.WriteArray(len(t.sorted))
		for _, e := range t.sorted {
			writeInfo(conn, e)
		}
		return
	}
	sub := args[1]
	switch {
	case is(sub, "COUNT") && len(args) == 2:
		conn.WriteInt(len(t.sorted))
	case is(sub, "LIST") && len(args) == 2:
		conn.WriteArray(len(t.sorted))
		for _, e := range t.sorted {
			conn.WriteBulkString(e.Name)
		}
	case is(sub, "INFO"):
		t.commandInfo(conn, args[2:])
	case is(sub, "DOCS"):
		t.commandDocs(conn, args[2:])
	case is(sub, "GETKEYS") && len(args) >= 3:
		t.commandGetKeys(conn, args[2:])
	case is(sub, "HELP") && len(args) == 2:
		conn.WriteArray(len(commandHelp))
		for _, line := range commandHelp {
			conn.WriteString(line)
		}
	case is(sub, "COUNT"), is(sub, "LIST"), is(sub, "GETKEYS"), is(sub, "HELP"):
		//noalloc:exempt cold: a client error
		conn.WriteError("ERR wrong number of arguments for 'command|" + strings.ToLower(string(sub)) + "' command")
	default:
		conn.WriteError("ERR unknown subcommand '" + string(sub) + "'. Try COMMAND HELP.") //noalloc:exempt cold: a client error
	}
}

// commandInfo answers COMMAND INFO with the named commands, or all of
// them, and a null for each name the table doesn't have.
func (t *Commands) commandInfo(conn *Conn, names [][]byte) {
	if len(names) == 0 {
		conn.WriteArray(len(t.sorted))
		for _, e := range t.sorted {
			writeInfo(conn, e)
		}
		return
	}
	conn.WriteArray(len(names))
	for _, name := range names {
		if e := t.lookup(name); e != nil {
			writeInfo(conn, e)
		} else {
			conn.WriteNull()
		}
	}
}

// writeInfo writes a command's entry in COMMAND INFO: its name, arity,
// flags and key positions, then empty ACL categories, tips, key
// specifications and subcommands, which the table doesn't track.
func writeInfo(conn *Conn, e *entry) {
	conn.WriteArray(10)
	conn.WriteBulkString(e.Name)
	conn.WriteInt(e.Arity)
	n := bits.OnesCount32(uint32(e.Flags))
	if e.Keys != nil {
		n++
	}
	conn.WriteSet(n)
	for i, name := range flagNames {
		if e.Flags&(1<<i) != 0 {
			conn.WriteString(name)
		}
	}
	if e.Keys != nil {
		conn.WriteString("movablekeys")
	}
	conn.WriteInt(e.FirstKey)
	conn.WriteInt(e.LastKey)
	conn.WriteInt(e.KeyStep)
	conn.WriteSet(0)   // ACL categories
	conn.WriteSet(0)   // tips
	conn.WriteArray(0) // key specifications
	conn.WriteArray(0) // subcommands
}

// commandDocs answers COMMAND DOCS with a map from each named command, or
// every command, to its documentation. It leaves out names the table
// doesn't have.
func (t *Commands) commandDocs(conn *Conn, names [][]byte) {
	if len(names) == 0 {
		conn.WriteMap(len(t.sorted))
		for _, e := range t.sorted {
			writeDocs(conn, e)
		}
		return
	}
	n := 0
	for _, name := range names {
		if t.lookup(name) != nil {
			n++
		}
	}
	conn.WriteMap(n)
	for _, name := range names {
		if e := t.lookup(name); e != nil {
			writeDocs(conn, e)
		}
	}
}

// writeDocs writes a command's name and its documentation, as a map from
// each field that is set to its text.
func writeDocs(conn *Conn, e *entry) {
	conn.WriteBulkString(e.Name)
	docs := [...][2]string{
		{"summary", e.Summary},
		{"since", e.Since},
		{"group", e.Group},
		{"complexity", e.Complexity},
	}
	n := 0
	for _, d := range docs {
		if d[1] != "" {
			n++
		}
	}
	conn.WriteMap(n)
	for _, d := range docs {
		if d[1] != "" {
			conn.WriteBulkString(d[0])
			conn.WriteBulkString(d[1])
		}
	}
}

// commandGetKeys answers COMMAND GETKEYS with the keys in the command call
// that args holds.
func (t *Commands) commandGetKeys(conn *Conn, args [][]byte) {
	e := t.lookup(args[0])
	switch {
	case e == nil:
		conn.WriteError("ERR Invalid command specified")
		return
	case !e.arityOK(len(args)):
		conn.WriteError("ERR Invalid number of arguments specified for command")
		return
	}
	if e.Keys != nil {
		pos := e.Keys(args, conn.keyPos[:0]) //noalloc:exempt growth: the positions are kept for the next command
		conn.keyPos = pos
		n := 0
		for _, i := range pos {
			if 0 < i && i < len(args) {
				n++
			}
		}
		if n == 0 {
			conn.WriteError("ERR The command has no key arguments")
			return
		}
		conn.WriteArray(n)
		for _, i := range pos {
			if 0 < i && i < len(args) {
				conn.WriteBulk(args[i])
			}
		}
		return
	}
	first, last, step := e.keys(len(args))
	if first > last {
		conn.WriteError("ERR The command has no key arguments")
		return
	}
	conn.WriteArray((last-first)/step + 1)
	for i := first; i <= last; i += step {
		conn.WriteBulk(args[i])
	}
}

// hello answers HELLO [protover [AUTH username password] [SETNAME name]]:
// it switches the connection's protocol, sets its name and replies with
// what it knows about the server and the connection, in the new protocol.
//
// The table has no users, so it accepts AUTH as Redis does with no
// password set: for the user "default", with any password.
func (t *Commands) hello(conn *Conn, args [][]byte) {
	proto := conn.Protocol()
	i := 1
	if len(args) > 1 {
		switch v := args[1]; {
		case string(v) == "2":
			proto = resp.RESP2
		case string(v) == "3":
			proto = resp.RESP3
		case !isInteger(args[1]):
			conn.WriteError("ERR Protocol version is not an integer or out of range")
			return
		default:
			conn.WriteError("NOPROTO unsupported protocol version")
			return
		}
		i = 2
	}
	var name []byte
	for ; i < len(args); i++ {
		more := len(args) - i - 1
		switch opt := args[i]; {
		case is(opt, "AUTH") && more >= 2:
			if string(args[i+1]) != "default" {
				conn.WriteError("WRONGPASS invalid username-password pair or user is disabled.")
				return
			}
			i += 2
		case is(opt, "SETNAME") && more >= 1:
			name = args[i+1]
			if !validClientName(name) {
				conn.WriteError("ERR Client names cannot contain spaces, newlines or special characters.")
				return
			}
			i++
		default:
			conn.WriteError("ERR Syntax error in HELLO option '" + string(opt) + "'") //noalloc:exempt cold: a client error
			return
		}
	}

	conn.SetProtocol(proto)
	if name != nil {
		conn.SetName(string(name)) //noalloc:exempt cold: the connection keeps its name, set once
	}
	conn.WriteMap(7)
	conn.WriteBulkString("server")
	conn.WriteBulkString(t.Server)
	conn.WriteBulkString("version")
	conn.WriteBulkString(t.Version)
	conn.WriteBulkString("proto")
	conn.WriteInt(int(proto))
	conn.WriteBulkString("id")
	conn.WriteUint64(conn.ID())
	conn.WriteBulkString("mode")
	conn.WriteBulkString("standalone")
	conn.WriteBulkString("role")
	conn.WriteBulkString("master")
	conn.WriteBulkString("modules")
	conn.WriteArray(0)
}

// isInteger reports whether b is a decimal integer that fits in an int64,
// as Redis reads a protocol version: no "+" and no leading zeros.
func isInteger(b []byte) bool {
	if string(b) == "0" {
		return true
	}
	limit := uint64(math.MaxInt64)
	if len(b) > 0 && b[0] == '-' {
		b, limit = b[1:], limit+1
	}
	if len(b) == 0 || b[0] == '0' {
		return false
	}
	var n uint64
	for _, c := range b {
		if c < '0' || c > '9' || n > (limit-uint64(c-'0'))/10 {
			return false
		}
		n = n*10 + uint64(c-'0')
	}
	return true
}

// validClientName reports whether name may name a client: Redis allows
// printable ASCII without spaces.
func validClientName(name []byte) bool {
	for _, c := range name {
		if c <= ' ' || c > '~' {
			return false
		}
	}
	return true
}
