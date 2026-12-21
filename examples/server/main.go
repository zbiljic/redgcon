// Command server is a small Redis-compatible server built on redgcon. It
// serves the commands of the example package kv, which keeps string keys
// with expiry in memory, and the built-in COMMAND and HELLO. Try it with
// redis-cli or redis-benchmark:
//
//	go run ./examples/server -addr :6380
//	redis-cli -p 6380 set hello world
//	redis-benchmark -p 6380 -t ping,set,get -P 16 -q
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"os/signal"
	"syscall"

	"github.com/zbiljic/redgcon"
	_ "github.com/zbiljic/redgcon/examples/commands/kv"
)

func main() {
	addr := flag.String("addr", ":6380", "address to listen on")
	multicore := flag.Bool("multicore", true, "run an event loop per CPU")
	flag.Parse()
	if err := run(*addr, *multicore); err != nil {
		log.Fatal(err)
	}
}

// run serves on addr until SIGINT or SIGTERM.
func run(addr string, multicore bool) error {
	// With no Handler, the server serves redgcon.DefaultCommands, which
	// the kv package filled when it was imported.
	srv := &redgcon.Server{Addr: addr, Multicore: multicore}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()

	log.Printf("listening on %s", addr)
	if err := srv.ListenAndServe(); !errors.Is(err, redgcon.ErrServerClosed) {
		return err
	}
	return nil
}
