// Command goredis is a go-redis client for the example server in
// examples/server. It sets, reads and increments a key, sets one with an
// expiry and prints its time to live, and runs a pipeline. Start the server
// from the repository's root, then run the client from this directory:
//
//	go run ./examples/server -addr :6380
//	cd examples/goredis && go run . -addr localhost:6380
//
// It is a module of its own, so the redgcon library doesn't depend on
// go-redis. Its tests run the same client against the server in-process.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
)

func main() {
	addr := flag.String("addr", "localhost:6380", "address of the server")
	flag.Parse()
	if err := run(context.Background(), *addr, os.Stdout); err != nil {
		log.Fatal(err)
	}
}

// run connects to the server at addr, a host and port or the path of a
// Unix socket, runs the tour and writes what each step returns to out.
func run(ctx context.Context, addr string, out io.Writer) error {
	c := redis.NewClient(&redis.Options{Addr: addr})
	defer func() { _ = c.Close() }()

	// say writes a line to out and keeps the first error, returned at the
	// end.
	var werr error
	say := func(format string, args ...any) {
		if werr == nil {
			_, werr = fmt.Fprintf(out, format, args...)
		}
	}

	if err := c.Set(ctx, "greeting", "hello", 0).Err(); err != nil {
		return fmt.Errorf("set greeting: %w", err)
	}
	v, err := c.Get(ctx, "greeting").Result()
	if err != nil {
		return fmt.Errorf("get greeting: %w", err)
	}
	say("greeting = %s\n", v)

	n, err := c.Incr(ctx, "counter").Result()
	if err != nil {
		return fmt.Errorf("incr counter: %w", err)
	}
	say("counter = %d\n", n)

	if err := c.Set(ctx, "session", "abc", time.Minute).Err(); err != nil {
		return fmt.Errorf("set session: %w", err)
	}
	ttl, err := c.TTL(ctx, "session").Result()
	if err != nil {
		return fmt.Errorf("ttl session: %w", err)
	}
	say("session expires in %s\n", ttl)

	cmds, err := c.Pipelined(ctx, func(p redis.Pipeliner) error {
		for range 10 {
			p.Incr(ctx, "pipelined")
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("pipeline: %w", err)
	}
	results := make([]int64, len(cmds))
	for i, cmd := range cmds {
		results[i] = cmd.(*redis.IntCmd).Val()
	}
	say("pipeline = %v\n", results)
	if werr != nil {
		return fmt.Errorf("write: %w", werr)
	}
	return nil
}
