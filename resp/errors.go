package resp

// ProtocolError is a malformed request. The connection that sent it is out of
// step with the protocol, so a server replies with "-ERR " and the message,
// as Redis does, and closes the connection.
type ProtocolError struct {
	msg string
}

// Error returns the message, which starts with "Protocol error: " as in Redis.
func (e *ProtocolError) Error() string {
	return e.msg
}

// The protocol errors [Parser.Next] returns. Compare with [errors.Is], or use
// [errors.As] with a *[ProtocolError] to catch every kind, including the error
// for an unexpected byte where a bulk string should start.
var (
	// ErrInvalidMultibulkLength is an array header that isn't a number, or
	// a count above [Parser.MaxArgs].
	ErrInvalidMultibulkLength = &ProtocolError{"Protocol error: invalid multibulk length"}

	// ErrInvalidBulkLength is a bulk string header that isn't a number, or
	// a length above [Parser.MaxBulkLen].
	ErrInvalidBulkLength = &ProtocolError{"Protocol error: invalid bulk length"}

	// ErrInvalidBulkEnd is a bulk string that isn't followed by "\r\n".
	ErrInvalidBulkEnd = &ProtocolError{"Protocol error: invalid bulk terminator"}

	// ErrInlineTooBig is an inline command longer than
	// [Parser.MaxInlineLen].
	ErrInlineTooBig = &ProtocolError{"Protocol error: too big inline request"}

	// ErrUnbalancedQuotes is an inline command with a quote that isn't
	// closed, or a closing quote followed by something other than a space.
	ErrUnbalancedQuotes = &ProtocolError{"Protocol error: unbalanced quotes in request"}
)

// expectedBulkErrors holds the error for each byte that can appear where
// a bulk string's '$' should be, so returning one doesn't allocate. "\r" and
// "\n" are named as a space, as Redis does, so the message fits on one line.
var expectedBulkErrors = func() (errs [256]*ProtocolError) {
	for c := range errs {
		got := byte(c)
		if got == '\r' || got == '\n' {
			got = ' '
		}
		errs[c] = &ProtocolError{"Protocol error: expected '$', got '" + string([]byte{got}) + "'"}
	}
	return errs
}()
