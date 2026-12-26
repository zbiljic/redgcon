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
// All requests need the header "Authorization: Bearer <token>", which the
// application's [AuthFunc] checks. A POST holds commands as JSON:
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
// # Commands in the path
//
// A command can also be in the URL, with each argument a segment of the path:
//
//	GET  /set/k/v/EX/100    SET k v EX 100
//	POST /set/k?EX=100&NX   SET k <body> EX 100 NX
//
// The body of a POST is one argument, whatever bytes it holds, so this form can
// store what JSON can't. The query's names and values follow it. An empty body
// is no argument, and is refused if the URL has a query.
//
// Escape a slash in an argument as %2F. An empty segment of the path is
// refused, so send a command with an empty argument as JSON. [http.ServeMux]
// goes further: it redirects to a path without the empty, "." and ".."
// segments, which leaves the command with other arguments. Below one, make sure
// that no segment is empty, escape the other two as %2E and %2E%2E, and escape
// all characters outside ASCII, without which it takes %2F for a plain slash.
//
// URLs end up in logs, so send keys and values that must stay out of them as
// JSON. Use POST for a command that changes data: clients and proxies may
// repeat a GET whose reply they lost.
//
// # What is left out
//
// Each command runs on database 0 with nothing kept from the one before.
// Commands that set up or depend on a connection, block it or stream on it are
// refused, among them HELLO, AUTH, SELECT, MULTI, SUBSCRIBE and BLPOP. An
// application refuses more with a [Policy].
//
// There are no transactions, replies in RESP or streams of messages, and
// a token in the URL isn't accepted, because URLs end up in logs. CORS, TLS,
// rate limits and logging are left to the application.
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
// A middleware that changes the URL's Path must change its RawPath too, as
// StripPrefix does. Otherwise /del/a%2Fb deletes a and b instead of a/b.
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
