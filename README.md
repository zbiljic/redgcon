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
`redis-cli` and `redis-benchmark`, and [examples/goredis](examples/goredis)
is a [go-redis](https://github.com/redis/go-redis) client for it.

The library is at an early stage and its API may change.

## Commands over HTTP

Package `rest` runs the same commands on the same keys for clients that can't
open a TCP connection. A client posts a command as a JSON array, such as
`["SET", "k", "v"]`, or several to `/pipeline`:

```go
ks := keyspace.New()
// This port asks for no token, so keep it private.
srv := &redgcon.Server{Addr: "127.0.0.1:6380", Keyspace: ks}
h, err := rest.New(rest.Config{Keyspace: ks, Auth: rest.Token(token)})
// h is an http.Handler. Other HTTP servers can call h.Serve instead.
```

`rest.Token` allows every command. An `AuthFunc` of your own can return a
`Policy` that allows only some.

A command can be in the path too, as in `GET /get/k`, or `POST /set/k` with the
value as the body.

Replies are JSON, with strings in base64 if the client asks for it. There are
no transactions, and commands that need a connection, such as `SELECT` and
`BLPOP`, are refused.
[examples/rest](examples/rest) serves both protocols.

## Compatibility

`mise run compat` checks the example servers in Docker with `redis-cli`,
`redis-benchmark` and [@upstash/redis](https://github.com/upstash/redis-js).
