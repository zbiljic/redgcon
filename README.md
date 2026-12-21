# redgcon

A Go library for writing servers that speak the Redis protocol (RESP2 and
RESP3). It runs on [gnet](https://github.com/panjf2000/gnet) event loops
instead of a goroutine per connection.

```go
srv := &redgcon.Server{
	Addr: ":6380",
	Handler: func(conn *redgcon.Conn, args [][]byte) {
		if bytes.EqualFold(args[0], []byte("PING")) {
			conn.WriteString("PONG")
			return
		}
		conn.WriteError("ERR unknown command")
	},
}
err := srv.ListenAndServe()
```

Parsing a request, calling the handler and encoding its reply don't
allocate. [examples/server](examples/server) is a small in-memory server to
try with `redis-cli` and `redis-benchmark`.

The library is at an early stage and its API may change.
