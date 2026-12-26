package rest

import (
	"bytes"
	"encoding/base64"
	"encoding/json/jsontext"
	"math"
	"strconv"
)

// maxDepth is how many arrays may be nested in a reply.
const maxDepth = 32

// appendReply appends the JSON object for reply, which holds what a command
// wrote: {"error":…} for an error, else {"result":…}, with strings in base64
// if b64 is set. It reports whether the reply was an error, and whether it
// was exactly one valid RESP2 value. If it wasn't, dst is returned as it was.
func appendReply(dst, reply []byte, b64 bool) (out []byte, isErr, ok bool) {
	if len(reply) > 0 && reply[0] == '-' {
		msg, rest, ok := cutLine(reply[1:])
		if !ok || len(rest) > 0 {
			return dst, false, false
		}
		return appendError(dst, msg), true, true
	}
	start := len(dst)
	dst = append(dst, `{"result":`...) //noalloc:exempt growth: the caller reuses its buffer
	if string(reply) == "+OK\r\n" {
		dst = append(dst, `"OK"`...) //noalloc:exempt growth: the caller reuses its buffer
	} else {
		var rest []byte
		dst, rest, ok = appendValue(dst, reply, b64, 0)
		if !ok || len(rest) > 0 {
			return dst[:start], false, false
		}
	}
	return append(dst, '}'), false, true //noalloc:exempt growth: the caller reuses its buffer
}

// appendError appends the JSON object for an error.
func appendError[T string | []byte](dst []byte, msg T) []byte {
	dst = append(dst, `{"error":`...) //noalloc:exempt growth: the caller reuses its buffer
	dst = appendQuoted(dst, msg)
	return append(dst, '}') //noalloc:exempt growth: the caller reuses its buffer
}

// appendValue appends the RESP2 value at the start of b as JSON and returns
// what follows it in b. The value is inside depth arrays. If it isn't valid,
// ok is false and out may end in a part of it.
func appendValue(dst, b []byte, b64 bool, depth int) (out, rest []byte, ok bool) {
	if len(b) == 0 {
		return dst, nil, false
	}
	line, rest, ok := cutLine(b[1:])
	if !ok {
		return dst, nil, false
	}
	switch b[0] {
	case '+', '-':
		// The caller handles an error that is the whole reply. One inside an
		// array has no other place in JSON than its text.
		return appendString(dst, line, b64), rest, true
	case ':':
		n, ok := parseInt(line)
		if !ok {
			return dst, nil, false
		}
		return strconv.AppendInt(dst, n, 10), rest, true //noalloc:exempt growth: the caller reuses its buffer
	case '$':
		n, ok := parseInt(line)
		if ok && n == -1 {
			return append(dst, "null"...), rest, true //noalloc:exempt growth: the caller reuses its buffer
		}
		// n is compared with what is left before it is used in a sum, which
		// could overflow.
		if !ok || n < 0 || n > int64(len(rest))-2 || rest[n] != '\r' || rest[n+1] != '\n' {
			return dst, nil, false
		}
		return appendString(dst, rest[:n], b64), rest[n+2:], true
	case '*':
		n, ok := parseInt(line)
		if ok && n == -1 {
			return append(dst, "null"...), rest, true //noalloc:exempt growth: the caller reuses its buffer
		}
		if !ok || n < 0 || n > int64(len(rest)) || depth == maxDepth {
			return dst, nil, false
		}
		dst = append(dst, '[') //noalloc:exempt growth: the caller reuses its buffer
		for i := range n {
			if i > 0 {
				dst = append(dst, ',') //noalloc:exempt growth: the caller reuses its buffer
			}
			if dst, rest, ok = appendValue(dst, rest, b64, depth+1); !ok {
				return dst, nil, false
			}
		}
		return append(dst, ']'), rest, true //noalloc:exempt growth: the caller reuses its buffer
	}
	return dst, nil, false
}

func appendString(dst, s []byte, b64 bool) []byte {
	if !b64 {
		return appendQuoted(dst, s)
	}
	dst = append(dst, '"')                        //noalloc:exempt growth: the caller reuses its buffer
	dst = base64.StdEncoding.AppendEncode(dst, s) //noalloc:exempt growth: the caller reuses its buffer
	return append(dst, '"')                       //noalloc:exempt growth: the caller reuses its buffer
}

// appendQuoted appends s as a JSON string, with U+FFFD in place of invalid
// UTF-8.
func appendQuoted[T string | []byte](dst []byte, s T) []byte {
	// The error only says that s had invalid UTF-8.
	dst, _ = jsontext.AppendQuote(dst, s) //noalloc:exempt growth: the caller reuses its buffer; only invalid UTF-8 allocates an error
	return dst
}

// cutLine returns the line at the start of b, without its "\r\n", and what
// follows it. A line can't hold a "\r" or "\n" of its own.
func cutLine(b []byte) (line, rest []byte, ok bool) {
	i := bytes.IndexByte(b, '\r')
	if i < 0 || i+1 == len(b) || b[i+1] != '\n' || bytes.IndexByte(b[:i], '\n') >= 0 {
		return nil, nil, false
	}
	return b[:i], b[i+2:], true
}

// parseInt parses a RESP integer: decimal digits after an optional sign.
func parseInt(b []byte) (int64, bool) {
	neg := false
	if len(b) > 0 && (b[0] == '-' || b[0] == '+') {
		neg = b[0] == '-'
		b = b[1:]
	}
	if len(b) == 0 {
		return 0, false
	}
	// The magnitude of the smallest int64 is one more than the largest's.
	limit := uint64(math.MaxInt64)
	if neg {
		limit++
	}
	var n uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if n > (limit-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	if neg {
		return int64(-n), true
	}
	return int64(n), true
}
