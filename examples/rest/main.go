// Command rest serves the commands of the example package kv twice, on the
// same keys: with the Redis protocol, and over HTTP as JSON. Try it with
// redis-cli and curl:
//
//	REDGCON_REST_TOKEN=secret go run ./examples/rest -addr 127.0.0.1:6380 -http 127.0.0.1:8080
//	redis-cli -p 6380 set hello world
//	curl http://127.0.0.1:8080 -H 'Authorization: Bearer secret' -d '["GET", "hello"]'
//	curl http://127.0.0.1:8080/get/hello -H 'Authorization: Bearer secret'
//
// The token in REDGCON_REST_TOKEN allows every command over HTTP. The Redis
// port asks for none, so by default both listen only on this machine.
package main

import (
	"context"
	"errors"
	"flag"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/zbiljic/redgcon"
	_ "github.com/zbiljic/redgcon/examples/commands/kv"
	"github.com/zbiljic/redgcon/keyspace"
	"github.com/zbiljic/redgcon/rest"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "address to serve the Redis protocol on")
	httpAddr := flag.String("http", "127.0.0.1:8080", "address to serve HTTP on")
	flag.Parse()

	token := os.Getenv("REDGCON_REST_TOKEN")
	if token == "" {
		log.Fatal("set REDGCON_REST_TOKEN to the token that HTTP clients must send")
	}
	ln, err := net.Listen("tcp", *httpAddr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("serving the Redis protocol on %s and HTTP on %s", *addr, ln.Addr())
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err = run(ctx, *addr, ln, token)
	stop()
	if err != nil {
		log.Fatal(err)
	}
}

// run serves the Redis protocol on addr and HTTP on ln, until ctx is done or
// one of the servers fails.
func run(ctx context.Context, addr string, ln net.Listener, token string) error {
	ks := keyspace.New()
	// Both servers run redgcon.DefaultCommands, which the kv package filled
	// when it was imported.
	h, err := rest.New(rest.Config{Keyspace: ks, Auth: rest.Token(token)})
	if err != nil {
		return err
	}
	// While it runs, this server also removes the keyspace's expired keys.
	srv := &redgcon.Server{Addr: addr, Multicore: true, Keyspace: ks}
	web := &http.Server{
		Handler:           h,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}

	errc := make(chan error, 2)
	go func() { errc <- srv.ListenAndServe() }()
	go func() { errc <- web.Serve(ln) }()

	running := 2
	select {
	case <-ctx.Done():
	case err = <-errc:
		running--
	}
	stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = web.Shutdown(stopCtx)
	_ = srv.Shutdown(stopCtx)
	for range running {
		if e := <-errc; !errors.Is(e, redgcon.ErrServerClosed) && !errors.Is(e, http.ErrServerClosed) {
			err = errors.Join(err, e)
		}
	}
	return err
}
