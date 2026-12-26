package redgcon

import (
	"sync"

	"github.com/zbiljic/redgcon/keyspace"
)

// execConns holds the Conns that Exec runs commands on.
var execConns = sync.Pool{New: func() any { return new(Conn) }}

// Exec runs one command without a client connection, as [Commands.Serve]
// runs it for one, appends its reply to dst and returns the extended slice.
// args holds the command name and its arguments. With Exec, a transport
// other than a [Server], such as an HTTP handler, can run the same commands.
//
// The command runs on database 0 of ks, with the keys it declares locked. To
// share keys with a [Server], set its [Server.Keyspace] before it starts and
// pass the same one here: a Server doesn't set the field when it makes its
// own. If ks is nil, handlers run with no database, so commands that use
// [Conn.DB] need one. Only a running Server removes expired keys that no
// command looks up. For a keyspace without one, call
// [keyspace.Keyspace.RemoveExpired] from time to time.
//
// Every call starts with a new connection state, and nothing a command
// changes there, such as the selected database, is kept for the next call.
// The reply is in RESP2, unless the handler changes the protocol, as HELLO 3
// does. In the handler, [Conn.ID] is 0, [Conn.RemoteAddr] is nil and
// [Conn.Close] has no effect. Handlers that check a client's authentication
// in [Conn.Context] find nil there, so check that the caller may run the
// command before calling Exec.
//
// Exec is safe for concurrent use, but not at the same time as
// [Commands.Add]. Don't call it from a handler on the same keyspace: the
// running command holds locks that the inner one may wait for forever. Exec
// uses args only until it returns, and they must not overlap dst or its
// spare capacity. Like a Server, it doesn't recover panics: a handler's
// panic reaches the caller, with the command's keys unlocked.
//
//noalloc:root
func (t *Commands) Exec(ks *keyspace.Keyspace, args [][]byte, dst []byte) []byte {
	c := execConns.Get().(*Conn) //noalloc:exempt growth: a pooled connection is reused by later calls
	c.ks = ks
	c.w.Reset(dst)
	t.Serve(c, args)
	dst = c.w.Bytes()
	// Clear the connection before it is pooled, so that the pool holds on to
	// neither dst nor ks. A handler's panic skips this and drops it.
	*c = Conn{keyPos: c.keyPos[:0]}
	execConns.Put(c) //noalloc:exempt measured: the pool keeps the connection (TestExecNoAllocs)
	return dst
}
