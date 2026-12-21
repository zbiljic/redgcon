# redgcon

A Go library for writing servers that speak the Redis protocol (RESP2 and
RESP3). It runs on [gnet](https://github.com/panjf2000/gnet) event loops
instead of a goroutine per connection.

```go
redgcon.Register(redgcon.Command{
	Name:    "ping",
	Arity:   1,
	Flags:   redgcon.FlagFast,
	Summary: "Returns PONG.",
	Handler: func(conn *redgcon.Conn, args [][]byte) {
		conn.WriteString("PONG")
	},
})
srv := &redgcon.Server{Addr: ":6380"} // serves redgcon.DefaultCommands
err := srv.ListenAndServe()
```

A table of commands checks each command's number of arguments and answers
`COMMAND` and `HELLO` from their metadata. Parsing a request, finding its
command and encoding the reply don't allocate.
[examples/server](examples/server) is a small in-memory server to try with
`redis-cli` and `redis-benchmark`.

The library is at an early stage and its API may change.
