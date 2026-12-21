package redgcon

import (
	"errors"
	"net"

	"github.com/panjf2000/gnet/v2"

	"github.com/zbiljic/redgcon/keyspace"
	"github.com/zbiljic/redgcon/resp"
)

// Handler handles one command: args holds the command name and its
// arguments as the client sent them, and the handler writes the reply on
// conn. args[0] is the name, in whatever case the client used. Every
// command needs exactly one reply, which may be an error or an aggregate
// made of several Write calls.
//
// The slices in args point into the connection's read buffer and are valid
// only until the handler returns, so copy any that you keep.
//
// A handler runs on the event loop that serves the connection, so it must
// not block: while it runs, no other connection on that loop is served.
// Handlers run on several loops at once when [Server.Multicore] or
// [Server.NumEventLoop] asks for more than one.
type Handler func(conn *Conn, args [][]byte)

// Conn is a client connection. Its reply methods add to a buffer that the
// server sends after the handler returns, together with the replies to any
// other commands the client pipelined.
//
// A Conn may be used only from the handler, [Server.Accept] or
// [Server.Closed] while they run for it, and not from other goroutines.
type Conn struct {
	gc     gnet.Conn
	w      resp.Writer
	parser resp.Parser
	ctx    any
	id     uint64
	name   string

	// ks is the server's keyspace, and db the view of database dbIndex
	// that the command table locks for each command. keyPos holds the key
	// positions a Command's Keys returns.
	ks      *keyspace.Keyspace
	dbIndex int
	db      keyspace.DB
	keyPos  []int

	// in holds the bytes of a request that is still arriving, and need,
	// if above zero, its size from resp.Parser.Need: the server waits
	// until in holds that many bytes before parsing it again.
	in   []byte
	need int

	// err is the protocol error or ErrOutputLimit that closes the
	// connection, reported to Server.Closed.
	err error

	// maxOutput is Server.MaxOutputBuffer: above zero, flush closes the
	// connection once more than this many bytes wait to be sent.
	maxOutput int

	// closing is set by Close: the server sends the replies written so far
	// and then closes the connection.
	closing bool

	// accepted is set once Server.Accept has let the connection in, so that
	// Server.Closed is called only for connections it saw open.
	accepted bool
}

// Context returns the value set with [Conn.SetContext], or nil.
func (c *Conn) Context() any { return c.ctx }

// SetContext stores a value with the connection, such as the client's
// selected database or authentication state.
func (c *Conn) SetContext(v any) { c.ctx = v }

// ID returns the connection's ID, unique among the connections the
// server has opened, starting at 1.
func (c *Conn) ID() uint64 { return c.id }

// Name returns the name the client gave the connection, as with
// HELLO's SETNAME option, or "".
func (c *Conn) Name() string { return c.name }

// SetName sets the connection's name, as CLIENT SETNAME does.
func (c *Conn) SetName(name string) { c.name = name }

// DB returns the connection's selected database, as the running command
// sees it: with the keys it declares locked. A command may use only those
// keys; see [keyspace.DB]. Only a [Commands] table locks keys, so a plain
// [Handler] can't use it.
func (c *Conn) DB() *keyspace.DB { return &c.db }

// errDBIndex is Redis's reply to SELECT with a database that doesn't exist.
var errDBIndex = errors.New("ERR DB index is out of range")

// Select selects the database that the connection's next commands use, as
// SELECT does. It returns an error, which is Redis's reply, if index isn't
// from 0 to [keyspace.Databases]-1.
func (c *Conn) Select(index int) error {
	if index < 0 || index >= keyspace.Databases {
		return errDBIndex
	}
	c.dbIndex = index
	return nil
}

// RemoteAddr returns the client's address.
func (c *Conn) RemoteAddr() net.Addr { return c.gc.RemoteAddr() }

// Protocol returns the protocol replies are encoded in: [resp.RESP2] until
// [Conn.SetProtocol] changes it.
func (c *Conn) Protocol() resp.Protocol { return c.w.Protocol() }

// SetProtocol sets the protocol for the replies written next, as HELLO does.
func (c *Conn) SetProtocol(p resp.Protocol) { c.w.SetProtocol(p) }

// Close closes the connection once the replies written so far are sent.
// Commands the client pipelined after the current one are dropped. It
// always returns nil.
func (c *Conn) Close() error {
	c.closing = true
	return nil
}

// WriteRaw writes b unchanged. b must be one or more whole RESP values.
//
//noalloc:root
func (c *Conn) WriteRaw(b []byte) { c.w.WriteRaw(b) }

// WriteString writes a simple string, such as "OK". "\r" and "\n" in s are
// written as spaces.
//
//noalloc:root
func (c *Conn) WriteString(s string) { c.w.WriteString(s) }

// WriteError writes an error. msg starts with an error code, as in
// "ERR unknown command". "\r" and "\n" in it are written as spaces.
//
//noalloc:root
func (c *Conn) WriteError(msg string) { c.w.WriteError(msg) }

// WriteInt writes an integer.
//
//noalloc:root
func (c *Conn) WriteInt(n int) { c.w.WriteInt(n) }

// WriteInt64 writes an integer.
//
//noalloc:root
func (c *Conn) WriteInt64(n int64) { c.w.WriteInt64(n) }

// WriteUint64 writes an unsigned integer. One above the int64 range is
// a big number in RESP3 and a bulk string in RESP2.
//
//noalloc:root
func (c *Conn) WriteUint64(n uint64) { c.w.WriteUint64(n) }

// WriteBulk writes a bulk string.
//
//noalloc:root
func (c *Conn) WriteBulk(b []byte) { c.w.WriteBulk(b) }

// WriteBulkString writes a bulk string.
//
//noalloc:root
func (c *Conn) WriteBulkString(s string) { c.w.WriteBulkString(s) }

// WriteNull writes a null: "_" in RESP3 and a null bulk string in RESP2.
//
//noalloc:root
func (c *Conn) WriteNull() { c.w.WriteNull() }

// WriteNullArray writes a null: "_" in RESP3 and a null array in RESP2.
//
//noalloc:root
func (c *Conn) WriteNullArray() { c.w.WriteNullArray() }

// WriteArray writes the header of an array of n values; the caller writes
// the values next. A negative n writes a null array.
//
//noalloc:root
func (c *Conn) WriteArray(n int) { c.w.WriteArray(n) }

// WriteMap writes the header of a map of n pairs; the caller writes each
// key and its value next. In RESP2 it is an array of 2n values.
//
//noalloc:root
func (c *Conn) WriteMap(n int) { c.w.WriteMap(n) }

// WriteSet writes the header of a set of n values; the caller writes the
// values next. In RESP2 it is an array.
//
//noalloc:root
func (c *Conn) WriteSet(n int) { c.w.WriteSet(n) }

// WritePush writes the header of a push message of n values, such as
// a pub/sub message; the caller writes the values next. In RESP2 it is an
// array.
//
//noalloc:root
func (c *Conn) WritePush(n int) { c.w.WritePush(n) }

// WriteDouble writes a floating-point number: a double in RESP3 and a bulk
// string in RESP2.
//
//noalloc:root
func (c *Conn) WriteDouble(f float64) { c.w.WriteDouble(f) }

// WriteBool writes a boolean: a boolean in RESP3 and the integer 1 or 0 in
// RESP2.
//
//noalloc:root
func (c *Conn) WriteBool(v bool) { c.w.WriteBool(v) }

// WriteBigNumber writes an integer given in decimal that is too large for
// 64 bits: a big number in RESP3 and a bulk string in RESP2.
//
//noalloc:root
func (c *Conn) WriteBigNumber(s string) { c.w.WriteBigNumber(s) }

// WriteVerbatim writes text with its three-byte format, "txt" or "mkd":
// a verbatim string in RESP3 and a bulk string of text in RESP2.
//
//noalloc:root
func (c *Conn) WriteVerbatim(format string, text []byte) { c.w.WriteVerbatim(format, text) }
