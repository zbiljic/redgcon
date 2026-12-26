package rest

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"strings"
)

// ErrUnauthorized is the error an [AuthFunc] returns for a token it rejects.
var ErrUnauthorized = errors.New("rest: unauthorized")

// AuthFunc checks a request's bearer token, which is never empty, and returns
// the policy for the request's commands. A nil [Policy] allows all of them.
//
// An error that is [ErrUnauthorized] means that the token was rejected, and
// the client gets a 401. Any other error means that the token couldn't be
// checked, and the client gets a 500. Neither reply holds the error's text, so
// an AuthFunc that wants its errors logged logs them itself.
//
// It runs on the goroutine that serves the request, before the body is read,
// and may be called from several at once. On a server that runs handlers on an
// event loop it must not block.
type AuthFunc func(ctx context.Context, token string) (Policy, error)

// Policy reports whether a command may run. args holds the command's name, in
// the case the client wrote it, and its arguments. A non-nil error refuses the
// command: the client gets a NOPERM error, without the error's text, and the
// request's other commands still run.
//
// A policy that restricts keys must check every key of a command that takes
// several, such as DEL. It must not change args or keep them after it returns.
// It runs where the [AuthFunc] does, so the same limits on blocking apply.
type Policy func(args [][]byte) error

// Token returns an [AuthFunc] that accepts one token and allows every command.
// The time it takes doesn't depend on how much of a wrong token is right. If
// token is empty, no request is accepted.
func Token(token string) AuthFunc {
	want := sha256.Sum256([]byte(token))
	return func(_ context.Context, got string) (Policy, error) {
		// Comparing sums hides the token's length too. The buffer keeps a
		// token of up to its size off the heap.
		var buf [128]byte
		sum := sha256.Sum256(append(buf[:0], got...))
		if subtle.ConstantTimeCompare(sum[:], want[:]) != 1 || token == "" {
			return nil, ErrUnauthorized
		}
		return nil, nil
	}
}

// bearerToken returns the token in an Authorization header, or "" if the
// header doesn't hold one.
func bearerToken(header string) string {
	scheme, token, _ := strings.Cut(header, " ")
	if !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return strings.Trim(token, " ")
}
