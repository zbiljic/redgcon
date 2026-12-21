// Command server is a small Redis-compatible server built on redgcon. It
// keeps keys in memory and answers PING, ECHO, SET, GET, DEL and QUIT, and
// COMMAND and HELLO from its table of commands.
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

// commands returns the table of commands the server answers, besides the
// built-in COMMAND and HELLO.
func (s *store) commands() (*redgcon.Commands, error) {
	cmds := redgcon.NewCommands()
	err := cmds.Add(
		redgcon.Command{
			Name: "ping", Arity: -1, Flags: redgcon.FlagFast,
			Summary: "Returns the server's liveliness response.", Group: "connection",
			Handler: ping,
		},
		redgcon.Command{
			Name: "echo", Arity: 2, Flags: redgcon.FlagFast,
			Summary: "Returns the given string.", Group: "connection",
			Handler: func(conn *redgcon.Conn, args [][]byte) { conn.WriteBulk(args[1]) },
		},
		redgcon.Command{
			Name: "quit", Arity: -1, Flags: redgcon.FlagFast | redgcon.FlagNoAuth,
			Summary: "Closes the connection.", Group: "connection",
			Handler: func(conn *redgcon.Conn, _ [][]byte) {
				conn.WriteString("OK")
				_ = conn.Close()
			},
		},
		redgcon.Command{
			Name: "set", Arity: 3, Flags: redgcon.FlagWrite | redgcon.FlagDenyOOM,
			FirstKey: 1, LastKey: 1, KeyStep: 1,
			Summary: "Sets the string value of a key.", Group: "string",
			Handler: s.set,
		},
		redgcon.Command{
			Name: "get", Arity: 2, Flags: redgcon.FlagReadOnly | redgcon.FlagFast,
			FirstKey: 1, LastKey: 1, KeyStep: 1,
			Summary: "Returns the string value of a key.", Group: "string",
			Handler: s.get,
		},
		redgcon.Command{
			Name: "del", Arity: -2, Flags: redgcon.FlagWrite,
			FirstKey: 1, LastKey: -1, KeyStep: 1,
			Summary: "Deletes one or more keys.", Group: "generic",
			Handler: s.del,
		},
	)
	return cmds, err
}

func ping(conn *redgcon.Conn, args [][]byte) {
	switch len(args) {
	case 1:
		conn.WriteString("PONG")
	case 2:
		conn.WriteBulk(args[1])
	default:
		conn.WriteError("ERR wrong number of arguments for 'ping' command")
	}
}

func (s *store) set(conn *redgcon.Conn, args [][]byte) {
	// The arguments point into the read buffer: keep copies.
	v := bytes.Clone(args[2])
	s.mu.Lock()
	s.keys[string(args[1])] = v
	s.mu.Unlock()
	conn.WriteString("OK")
}

func (s *store) get(conn *redgcon.Conn, args [][]byte) {
	s.mu.RLock()
	v, ok := s.keys[string(args[1])]
	s.mu.RUnlock()
	if !ok {
		conn.WriteNull()
		return
	}
	conn.WriteBulk(v)
}

func (s *store) del(conn *redgcon.Conn, args [][]byte) {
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
	cmds, err := s.commands()
	if err != nil {
		return err
	}
	srv := &redgcon.Server{
		Addr:      addr,
		Handler:   cmds.Serve,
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
