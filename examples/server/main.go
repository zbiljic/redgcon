// Command server is a small Redis-compatible server built on redgcon. It
// keeps keys in memory and answers PING, ECHO, SET, GET, DEL and QUIT.
// Try it with redis-cli or redis-benchmark:
//
//	go run ./examples/server -addr :6380
//	redis-cli -p 6380 set hello world
//	redis-benchmark -p 6380 -t ping,set,get -P 16 -q
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"log"
	"os/signal"
	"sync"
	"syscall"

	"github.com/zbiljic/redgcon"
)

// store holds the keys. Handlers run on several event loops at once, so
// it takes a lock.
type store struct {
	mu   sync.RWMutex
	keys map[string][]byte
}

func (s *store) handle(conn *redgcon.Conn, args [][]byte) {
	switch name := args[0]; {
	case is(name, "PING") && len(args) == 1:
		conn.WriteString("PONG")
	case is(name, "PING") && len(args) == 2, is(name, "ECHO") && len(args) == 2:
		conn.WriteBulk(args[1])
	case is(name, "SET") && len(args) == 3:
		// The arguments point into the read buffer: keep copies.
		v := bytes.Clone(args[2])
		s.mu.Lock()
		s.keys[string(args[1])] = v
		s.mu.Unlock()
		conn.WriteString("OK")
	case is(name, "GET") && len(args) == 2:
		s.mu.RLock()
		v, ok := s.keys[string(args[1])]
		s.mu.RUnlock()
		if !ok {
			conn.WriteNull()
			return
		}
		conn.WriteBulk(v)
	case is(name, "DEL") && len(args) >= 2:
		n := 0
		s.mu.Lock()
		for _, k := range args[1:] {
			if _, ok := s.keys[string(k)]; ok {
				delete(s.keys, string(k))
				n++
			}
		}
		s.mu.Unlock()
		conn.WriteInt(n)
	case is(name, "QUIT"):
		conn.WriteString("OK")
		_ = conn.Close()
	default:
		conn.WriteError("ERR unknown command or wrong number of arguments for '" + string(name) + "'")
	}
}

// is reports whether the command name is cmd, ignoring case.
func is(name []byte, cmd string) bool {
	return bytes.EqualFold(name, []byte(cmd))
}

func main() {
	addr := flag.String("addr", ":6380", "address to listen on")
	flag.Parse()
	if err := run(*addr); err != nil {
		log.Fatal(err)
	}
}

// run serves on addr until SIGINT or SIGTERM.
func run(addr string) error {
	s := &store{keys: make(map[string][]byte)}
	srv := &redgcon.Server{
		Addr:      addr,
		Handler:   s.handle,
		Multicore: true,
	}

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
