// Package kv is an example of a package of commands: string keys with
// expiry, and the connection and keyspace commands a client expects. It
// adds them to redgcon.DefaultCommands when imported:
//
//	import _ "github.com/zbiljic/redgcon/examples/commands/kv"
//
// Each command says which of its arguments are keys, so the command table
// locks those keys while it runs and the handlers take no locks of their
// own. Handlers read and write the keys through conn.DB().
package kv

import (
	"strconv"
	"strings"
	"time"

	"github.com/zbiljic/redgcon"
)

// Commands are the commands this package adds.
var Commands = []redgcon.Command{
	{
		Name: "ping", Arity: -1, Flags: redgcon.FlagFast,
		Summary: "Returns the server's liveliness response.", Group: "connection",
		Handler: ping,
	},
	{
		Name: "echo", Arity: 2, Flags: redgcon.FlagFast,
		Summary: "Returns the given string.", Group: "connection",
		Handler: func(conn *redgcon.Conn, args [][]byte) { conn.WriteBulk(args[1]) },
	},
	{
		Name: "quit", Arity: -1, Flags: redgcon.FlagFast | redgcon.FlagNoAuth,
		Summary: "Closes the connection.", Group: "connection",
		Handler: func(conn *redgcon.Conn, _ [][]byte) {
			conn.WriteString("OK")
			_ = conn.Close()
		},
	},
	{
		Name: "select", Arity: 2, Flags: redgcon.FlagFast,
		Summary: "Changes the selected database.", Group: "connection",
		Handler: selectDB,
	},
	{
		Name: "get", Arity: 2, Flags: redgcon.FlagReadOnly | redgcon.FlagFast,
		FirstKey: 1, LastKey: 1, KeyStep: 1,
		Summary: "Returns the string value of a key.", Group: "string",
		Handler: get,
	},
	{
		Name: "set", Arity: -3, Flags: redgcon.FlagWrite | redgcon.FlagDenyOOM,
		FirstKey: 1, LastKey: 1, KeyStep: 1,
		Summary: "Sets the string value of a key, with an optional expiry.", Group: "string",
		Handler: set,
	},
	{
		Name: "incr", Arity: 2, Flags: redgcon.FlagWrite | redgcon.FlagDenyOOM | redgcon.FlagFast,
		FirstKey: 1, LastKey: 1, KeyStep: 1,
		Summary: "Increments the integer value of a key by one.", Group: "string",
		Handler: incr,
	},
	{
		Name: "del", Arity: -2, Flags: redgcon.FlagWrite,
		FirstKey: 1, LastKey: -1, KeyStep: 1,
		Summary: "Deletes one or more keys.", Group: "generic",
		Handler: del,
	},
	{
		Name: "exists", Arity: -2, Flags: redgcon.FlagReadOnly | redgcon.FlagFast,
		FirstKey: 1, LastKey: -1, KeyStep: 1,
		Summary: "Counts how many of the keys exist.", Group: "generic",
		Handler: exists,
	},
	{
		Name: "type", Arity: 2, Flags: redgcon.FlagReadOnly | redgcon.FlagFast,
		FirstKey: 1, LastKey: 1, KeyStep: 1,
		Summary: "Returns the type of a key's value.", Group: "generic",
		Handler: func(conn *redgcon.Conn, args [][]byte) { conn.WriteString(conn.DB().Type(args[1])) },
	},
	{
		Name: "expire", Arity: 3, Flags: redgcon.FlagWrite | redgcon.FlagFast,
		FirstKey: 1, LastKey: 1, KeyStep: 1,
		Summary: "Sets a key's time to live in seconds.", Group: "generic",
		Handler: expire,
	},
	{
		Name: "ttl", Arity: 2, Flags: redgcon.FlagReadOnly | redgcon.FlagFast,
		FirstKey: 1, LastKey: 1, KeyStep: 1,
		Summary: "Returns a key's time to live in seconds.", Group: "generic",
		Handler: ttl,
	},
	{
		Name: "dbsize", Arity: 1, Flags: redgcon.FlagReadOnly | redgcon.FlagFast, AllKeys: true,
		Summary: "Returns the number of keys in the database.", Group: "server",
		Handler: func(conn *redgcon.Conn, _ [][]byte) { conn.WriteInt(conn.DB().Len()) },
	},
	{
		Name: "flushdb", Arity: -1, Flags: redgcon.FlagWrite, AllKeys: true,
		Summary: "Removes all keys from the database.", Group: "server",
		Handler: func(conn *redgcon.Conn, args [][]byte) {
			// ASYNC and SYNC both flush at once here.
			if len(args) == 2 {
				switch strings.ToLower(string(args[1])) {
				case "async", "sync":
				default:
					conn.WriteError(errSyntax)
					return
				}
			} else if len(args) > 2 {
				conn.WriteError(errSyntax)
				return
			}
			conn.DB().Flush()
			conn.WriteString("OK")
		},
	},
}

func init() {
	redgcon.Register(Commands...)
}

const (
	errNotInteger = "ERR value is not an integer or out of range"
	errSyntax     = "ERR syntax error"
	errExpire     = "ERR invalid expire time in 'set' command"
)

func ping(conn *redgcon.Conn, args [][]byte) {
	switch len(args) {
	case 1:
		conn.WriteString("PONG")
	case 2:
		conn.WriteBulk(args[1])
	default:
		conn.WriteError("ERR wrong number of arguments for 'ping' command")
	}
}

func selectDB(conn *redgcon.Conn, args [][]byte) {
	n, err := strconv.Atoi(string(args[1]))
	if err != nil {
		conn.WriteError(errNotInteger)
		return
	}
	if err := conn.Select(n); err != nil {
		conn.WriteError(err.Error())
		return
	}
	conn.WriteString("OK")
}

func get(conn *redgcon.Conn, args [][]byte) {
	v, found, err := conn.DB().String(args[1])
	switch {
	case err != nil:
		conn.WriteError(err.Error())
	case !found:
		conn.WriteNull()
	default:
		conn.WriteBulk(v)
	}
}

// set answers SET key value [EX seconds | PX milliseconds].
func set(conn *redgcon.Conn, args [][]byte) {
	var ttl time.Duration
	switch len(args) {
	case 3:
	case 5:
		n, err := strconv.ParseInt(string(args[4]), 10, 64)
		if err != nil {
			conn.WriteError(errNotInteger)
			return
		}
		unit := time.Second
		switch string(args[3]) {
		case "EX", "ex":
		case "PX", "px":
			unit = time.Millisecond
		default:
			conn.WriteError(errSyntax)
			return
		}
		if n <= 0 || n > int64(1<<62)/int64(unit) {
			conn.WriteError(errExpire)
			return
		}
		ttl = time.Duration(n) * unit
	default:
		conn.WriteError(errSyntax)
		return
	}
	db := conn.DB()
	db.SetString(args[1], args[2])
	if ttl > 0 {
		db.Expire(args[1], time.Now().Add(ttl))
	}
	conn.WriteString("OK")
}

func incr(conn *redgcon.Conn, args [][]byte) {
	db := conn.DB()
	v, found, err := db.String(args[1])
	if err != nil {
		conn.WriteError(err.Error())
		return
	}
	var n int64
	if found {
		if n, err = strconv.ParseInt(string(v), 10, 64); err != nil || n == 1<<63-1 {
			conn.WriteError(errNotInteger)
			return
		}
	}
	n++
	// SET would remove the key's expiry; INCR keeps it.
	at, _ := db.ExpireTime(args[1])
	var buf [20]byte
	db.SetString(args[1], strconv.AppendInt(buf[:0], n, 10))
	if !at.IsZero() {
		db.Expire(args[1], at)
	}
	conn.WriteInt64(n)
}

func del(conn *redgcon.Conn, args [][]byte) {
	db, n := conn.DB(), 0
	for _, k := range args[1:] {
		if db.Delete(k) {
			n++
		}
	}
	conn.WriteInt(n)
}

func exists(conn *redgcon.Conn, args [][]byte) {
	db, n := conn.DB(), 0
	for _, k := range args[1:] {
		if db.Exists(k) {
			n++
		}
	}
	conn.WriteInt(n)
}

func expire(conn *redgcon.Conn, args [][]byte) {
	secs, err := strconv.ParseInt(string(args[2]), 10, 64)
	if err != nil || secs > int64(1<<62)/int64(time.Second) || secs < -int64(1<<62)/int64(time.Second) {
		conn.WriteError(errNotInteger)
		return
	}
	if conn.DB().Expire(args[1], time.Now().Add(time.Duration(secs)*time.Second)) {
		conn.WriteInt(1)
	} else {
		conn.WriteInt(0)
	}
}

// ttl answers TTL as Redis does: -2 for a missing key, -1 for a key
// without an expiry, else the seconds left, rounded.
func ttl(conn *redgcon.Conn, args [][]byte) {
	at, found := conn.DB().ExpireTime(args[1])
	switch {
	case !found:
		conn.WriteInt(-2)
	case at.IsZero():
		conn.WriteInt(-1)
	default:
		conn.WriteInt64(int64((time.Until(at) + 500*time.Millisecond) / time.Second))
	}
}
