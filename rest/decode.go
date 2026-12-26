package rest

import (
	"bytes"
	"encoding/json/jsontext"
	"errors"
	"io"
	"net/url"
	"slices"
	"strings"
)

// The errors for a body or a URL that can't be run. Their texts are sent to
// clients.
var (
	errInvalidBody     = errors.New("ERR invalid request body")
	errEmptyCommand    = errors.New("ERR empty command")
	errEmptyPipeline   = errors.New("ERR empty pipeline")
	errTooManyCommands = errors.New("ERR too many commands")
	errEmptySegment    = errors.New("ERR empty argument in the path")
	errInvalidEscape   = errors.New("ERR invalid escape in the URL")
	errQueryNoBody     = errors.New("ERR arguments in the query of a POST without a body")
)

// Buffers that grew larger than this are dropped instead of being kept for
// later requests, so that one large request doesn't hold its memory forever.
const (
	maxKeptBytes = 64 << 10
	maxKeptItems = 4 << 10 // of args and ends
)

// commands holds the commands decoded from a request's body, in buffers that
// later requests reuse.
type commands struct {
	dec  *jsontext.Decoder
	src  bytes.Buffer // what dec reads: the body, not a copy of it
	buf  []byte       // the bytes of all arguments
	args [][]byte     // the arguments of all commands, each a part of buf
	ends []int        // for each command, the end of its arguments in args
}

// len returns the number of commands.
func (c *commands) len() int {
	return len(c.ends)
}

// at returns the arguments of command i.
func (c *commands) at(i int) [][]byte {
	start, end := 0, c.ends[i]
	if i > 0 {
		start = c.ends[i-1]
	}
	return c.args[start:end:end]
}

// decode reads body as one command, or as an array of at most limit commands
// if pipeline is set. Nothing in c refers to body when it returns. An error
// is one of those above.
//
// All of the request's JSON is decoded here, so that another decoder can take
// jsontext's place.
func (c *commands) decode(body []byte, pipeline bool, limit int) error {
	c.args, c.ends = c.args[:0], c.ends[:0]
	// An argument is never longer than its JSON, so this is all buf grows.
	c.buf = slices.Grow(c.buf[:0], len(body)) //noalloc:exempt growth: the buffer is reused by later requests

	// The decoder parses the bytes of a bytes.Buffer in place and doesn't
	// change them.
	c.src = *bytes.NewBuffer(body)
	if c.dec == nil {
		c.dec = jsontext.NewDecoder(&c.src)
	} else {
		c.dec.Reset(&c.src)
	}
	err := c.decodeBody(pipeline, limit)
	// Let go of the body, which the caller may reuse.
	c.src = bytes.Buffer{}
	c.dec.Reset(&c.src)
	return err
}

func (c *commands) decodeBody(pipeline bool, limit int) error {
	if !c.open() {
		return errInvalidBody
	}
	if !pipeline {
		if err := c.decodeCommand(); err != nil {
			return err
		}
		return c.end()
	}
	for c.dec.PeekKind() != jsontext.KindEndArray { //noalloc:exempt measured: valid JSON allocates nothing (TestServeNoAllocs)
		if !c.open() {
			return errInvalidBody
		}
		if len(c.ends) == limit {
			return errTooManyCommands
		}
		if err := c.decodeCommand(); err != nil {
			return err
		}
	}
	if _, err := c.dec.ReadToken(); err != nil { //noalloc:exempt measured: valid JSON allocates nothing (TestServeNoAllocs)
		return errInvalidBody
	}
	if len(c.ends) == 0 {
		return errEmptyPipeline
	}
	return c.end()
}

// open reads the start of an array and reports whether it was there.
func (c *commands) open() bool {
	if c.dec.PeekKind() != jsontext.KindBeginArray { //noalloc:exempt measured: valid JSON allocates nothing (TestServeNoAllocs)
		return false
	}
	_, err := c.dec.ReadToken() //noalloc:exempt measured: valid JSON allocates nothing (TestServeNoAllocs)
	return err == nil
}

// end checks that nothing follows the value that was read.
func (c *commands) end() error {
	if _, err := c.dec.ReadToken(); err != io.EOF { //noalloc:exempt measured: valid JSON allocates nothing (TestServeNoAllocs)
		return errInvalidBody
	}
	return nil
}

// decodeCommand reads the arguments of a command, whose array is open, and
// the end of the array.
func (c *commands) decodeCommand() error {
	first := len(c.args)
	for {
		// Look at the kind first: reading a nested value would parse all of
		// it, however deep.
		kind := c.dec.PeekKind() //noalloc:exempt measured: valid JSON allocates nothing (TestServeNoAllocs)
		switch kind {
		case jsontext.KindEndArray:
			if _, err := c.dec.ReadToken(); err != nil { //noalloc:exempt measured: valid JSON allocates nothing (TestServeNoAllocs)
				return errInvalidBody
			}
			if len(c.args) == first {
				return errEmptyCommand
			}
			c.ends = append(c.ends, len(c.args)) //noalloc:exempt growth: the slice is reused by later requests
			return nil
		case jsontext.KindString, jsontext.KindNumber, jsontext.KindTrue, jsontext.KindFalse:
		default:
			// A null, an object, an array or invalid JSON.
			return errInvalidBody
		}
		v, err := c.dec.ReadValue() //noalloc:exempt measured: valid JSON allocates nothing (TestServeNoAllocs)
		if err != nil {
			return errInvalidBody
		}
		start := len(c.buf)
		if kind == jsontext.KindString {
			if c.buf, err = jsontext.AppendUnquote(c.buf, v); err != nil { //noalloc:exempt measured: buf has room for every argument (TestServeNoAllocs)
				return errInvalidBody
			}
		} else {
			c.buf = append(c.buf, v...) //noalloc:exempt growth: buf has room for every argument
		}
		end := len(c.buf)
		c.args = append(c.args, c.buf[start:end:end]) //noalloc:exempt growth: the slice is reused by later requests
	}
}

// decodeURL reads the command whose arguments are the segments of path, then
// body unless it is empty, then the names and values in query. path and query
// are as they were in the URL, with their escapes. Nothing in c refers to body
// when it returns. An error is one of those above.
func (c *commands) decodeURL(path, query string, body []byte) error {
	c.args, c.ends = c.args[:0], c.ends[:0]
	// An argument is never longer than its escaped form, so this is all buf
	// grows.
	c.buf = slices.Grow(c.buf[:0], len(path)+len(query)+len(body)) //noalloc:exempt growth: the buffer is reused by later requests
	for more := true; more; {
		// Split before decoding, so that %2F is a slash in an argument.
		var segment string
		segment, path, more = strings.Cut(path, "/")
		if segment == "" {
			return errEmptySegment
		}
		arg, err := url.PathUnescape(segment) //noalloc:exempt measured: only an escape allocates (TestServeNoAllocs)
		if err != nil {
			return errInvalidEscape
		}
		addArg(c, arg)
	}
	if len(body) > 0 {
		addArg(c, body)
	}
	for query != "" {
		var param string
		param, query, _ = strings.Cut(query, "&")
		if param == "" {
			continue
		}
		name, value, hasValue := strings.Cut(param, "=")
		name, err := url.QueryUnescape(name) //noalloc:exempt measured: only an escape allocates (TestServeNoAllocs)
		if err != nil {
			return errInvalidEscape
		}
		addArg(c, name)
		if !hasValue {
			continue // a flag, such as NX
		}
		if value, err = url.QueryUnescape(value); err != nil { //noalloc:exempt measured: only an escape allocates (TestServeNoAllocs)
			return errInvalidEscape
		}
		addArg(c, value)
	}
	c.ends = append(c.ends, len(c.args)) //noalloc:exempt growth: the slice is reused by later requests
	return nil
}

// addArg adds a copy of arg to the arguments of the command being read.
func addArg[T string | []byte](c *commands, arg T) {
	start := len(c.buf)
	c.buf = append(c.buf, arg...) //noalloc:exempt growth: buf has room for every argument
	end := len(c.buf)
	c.args = append(c.args, c.buf[start:end:end]) //noalloc:exempt growth: the slice is reused by later requests
}

// release drops the arguments, and the buffers that are too large to keep.
func (c *commands) release() {
	clear(c.args)
	if cap(c.buf) > maxKeptBytes {
		c.buf = nil
	}
	if cap(c.args) > maxKeptItems {
		c.args = nil
	}
	if cap(c.ends) > maxKeptItems {
		c.ends = nil
	}
}
