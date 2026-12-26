package rest_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"

	_ "github.com/zbiljic/redgcon/examples/commands/kv"
	"github.com/zbiljic/redgcon/keyspace"
	"github.com/zbiljic/redgcon/rest"
)

// Mount a Handler at /r, and let its token run only GET and SET.
func ExampleHandler() {
	token := rest.Token("secret")
	h, err := rest.New(rest.Config{
		Keyspace: keyspace.New(),
		Auth: func(ctx context.Context, t string) (rest.Policy, error) {
			if _, err := token(ctx, t); err != nil {
				return nil, err
			}
			return func(args [][]byte) error {
				switch strings.ToLower(string(args[0])) {
				case "get", "set":
					return nil
				}
				return errors.New("only GET and SET are allowed")
			}, nil
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	mux := http.NewServeMux()
	// Both patterns are needed: with /r/ alone, the mux redirects a POST
	// to /r.
	mux.Handle("/r", http.StripPrefix("/r", h))
	mux.Handle("/r/", http.StripPrefix("/r", h))
	srv := httptest.NewServer(mux)
	defer srv.Close()

	post := func(path, body string) {
		req, err := http.NewRequest(http.MethodPost, srv.URL+path, strings.NewReader(body))
		if err != nil {
			log.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer secret")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			log.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		reply, err := io.ReadAll(resp.Body)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(resp.StatusCode, string(reply))
	}
	post("/r", `["SET", "greeting", "hello", "EX", 100]`)
	post("/r/pipeline", `[["GET", "greeting"], ["FLUSHDB"]]`)

	// Output:
	// 200 {"result":"OK"}
	// 200 [{"result":"hello"},{"error":"NOPERM this token has no permissions to run the 'FLUSHDB' command"}]
}
