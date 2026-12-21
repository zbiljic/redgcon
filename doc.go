// Package redgcon implements servers that speak the Redis protocol (RESP2 and
// RESP3), running on gnet event loops instead of a goroutine per connection.
//
// A [Server] parses each request and calls its [Handler] with the
// arguments, and the handler writes the reply on the [Conn]:
//
//	srv := &redgcon.Server{
//		Addr: ":6380",
//		Handler: func(conn *redgcon.Conn, args [][]byte) {
//			if bytes.EqualFold(args[0], []byte("PING")) {
//				conn.WriteString("PONG")
//				return
//			}
//			conn.WriteError("ERR unknown command")
//		},
//	}
//	err := srv.ListenAndServe()
//
// The server handles every command that arrives in one read before it sends
// their replies, in one write unless they are large. A request split across
// reads waits for the rest. Neither parsing a request, calling the handler
// nor encoding its reply allocates; the [resp] package has the parser and
// the reply writer.
//
// Handlers run on the event loop that serves the connection, so they must
// not block. Their arguments point into the read buffer and are valid
// only until the handler returns.
package redgcon
