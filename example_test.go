package redgcon_test

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os/signal"
	"syscall"

	"github.com/zbiljic/redgcon"
)

func ExampleServer() {
	srv := &redgcon.Server{
		Addr: ":6380",
		Handler: func(conn *redgcon.Conn, args [][]byte) {
			switch {
			case bytes.EqualFold(args[0], []byte("PING")):
				conn.WriteString("PONG")
			case bytes.EqualFold(args[0], []byte("QUIT")):
				conn.WriteString("OK")
				_ = conn.Close()
			default:
				conn.WriteError("ERR unknown command")
			}
		},
		Multicore: true,
	}

	// Shut down on Ctrl-C.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT)
	defer stop()
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()

	if err := srv.ListenAndServe(); !errors.Is(err, redgcon.ErrServerClosed) {
		log.Print(err)
	}
}
