// Package rest serves redgcon commands over HTTP, as JSON, so that clients
// can run an application's commands from places that can't open a TCP
// connection.
//
// The format is a subset of the [Upstash REST API], so its client,
// @upstash/redis, works with a Handler.
//
// A [Handler] runs the commands of a [redgcon.Commands] table on a
// [keyspace.Keyspace]. It is an [http.Handler], and its [Handler.Serve] method
// lets any other HTTP server call it.
//
// # Requests
//
// All requests are POSTs with the header "Authorization: Bearer <token>",
// which the application's [AuthFunc] checks. The body is JSON:
//
//	POST /          ["SET", "k", "v", "EX", 100]
//	POST /pipeline  [["SET", "k", "v"], ["GET", "k"]]
//
// The first replies {"result":"OK"}, or {"error":"ERR …"} with status 400. The
// second replies 200 with an array of such objects, one for each command. A
// pipeline isn't atomic: commands of other clients may run between its own.
//
// Arguments are strings, numbers or booleans. Numbers keep the digits the
// client wrote. No command runs unless the whole body is valid.
//
// JSON strings can't hold arbitrary bytes. In a reply, invalid UTF-8 becomes
// U+FFFD, unless the request has the header "Upstash-Encoding: base64", with
// which every string but the status OK is in base64. Integers are JSON
// numbers, which JavaScript rounds past 2^53.
//
// # What is left out
//
// Each command runs on database 0 with nothing kept from the one before.
// Commands that set up or depend on a connection, block it or stream on it are
// refused, among them HELLO, AUTH, SELECT, MULTI, SUBSCRIBE and BLPOP. An
// application refuses more with a [Policy].
//
// There are no transactions, commands in the path (/set/k/v), replies in RESP
// or streams of messages, and a token in the URL isn't accepted, because URLs
// end up in logs. CORS, TLS, rate limits and logging are left to the
// application.
//
// # Keys
//
// To serve the same keys as a [redgcon.Server], give both the same keyspace.
// A running Server also removes expired keys that no command looks up. Without
// one, call [keyspace.Keyspace.RemoveExpired] from time to time.
//
// # Mounting
//
// To serve below a path such as /r, register both /r and /r/ with
// [http.StripPrefix]. With /r/ alone, [http.ServeMux] redirects the POST to /r
// that clients send for a single command. See the example for [Handler].
//
// # Retries
//
// Many HTTP clients retry a request when they lose its reply. The commands may
// have run by then, so an INCR can count twice. The Handler itself never
// retries.
//
// # Panics
//
// A Handler doesn't recover a panic in a command, but [net/http] recovers it
// and keeps serving, unlike a redgcon Server, where it ends the process. The
// command's keys are unlocked either way, but what it was changing may be left
// half done.
//
// [Upstash REST API]: https://upstash.com/docs/redis/features/restapi
package rest
