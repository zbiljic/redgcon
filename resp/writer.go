package resp

import (
	"math"
	"strconv"
)

// Protocol is a RESP version. A connection starts in [RESP2] and switches to
// [RESP3] when the client sends HELLO 3.
type Protocol uint8

// The protocol versions.
const (
	RESP2 Protocol = 2
	RESP3 Protocol = 3
)

// Writer encodes replies by appending them to a byte slice the caller owns.
// Its protocol picks the encoding: in RESP2 the RESP3 types fall back to the
// RESP2 type Redis sends in their place, so a command writes a reply the same
// way for either.
//
// The zero value is ready to use, writes RESP2 and starts with no buffer.
// A Writer allocates only to grow its buffer. Call [Writer.Bytes] to get the
// encoded replies and [Writer.Reset] to reuse the buffer once they are sent.
//
// The Write methods that write a count, such as [Writer.WriteArray], write
// only the header: the caller writes that many values (twice that many for a
// map) after it.
type Writer struct {
	b     []byte
	proto Protocol
}

// NewWriter returns a Writer that appends to buf and encodes replies in
// protocol p.
func NewWriter(buf []byte, p Protocol) *Writer {
	return &Writer{b: buf, proto: p}
}

// Bytes returns the replies written so far: the buffer given to
// [NewWriter] or [Writer.Reset], with the replies appended.
func (w *Writer) Bytes() []byte {
	return w.b
}

// Reset makes the Writer append to buf, which is usually the previous
// buffer's buf[:0]. It keeps the protocol.
func (w *Writer) Reset(buf []byte) {
	w.b = buf
}

// Protocol returns the protocol replies are encoded in.
func (w *Writer) Protocol() Protocol {
	if w.proto == RESP3 {
		return RESP3
	}
	return RESP2
}

// SetProtocol sets the protocol for the replies written next. Any value other
// than [RESP3] means [RESP2].
func (w *Writer) SetProtocol(p Protocol) {
	w.proto = p
}

// WriteRaw appends b unchanged. b must be one or more whole RESP values.
//
//noalloc:root
func (w *Writer) WriteRaw(b []byte) {
	w.b = append(w.b, b...)
}

// WriteString writes a simple string, such as "+OK\r\n". A simple string
// can't hold "\r" or "\n", so they are written as spaces. Use
// [Writer.WriteBulkString] for text that may contain them.
//
//noalloc:root
func (w *Writer) WriteString(s string) {
	w.b = appendSimple(w.b, '+', s)
}

// WriteError writes an error. msg starts with an error code, as in
// "ERR unknown command" or "WRONGTYPE Operation against a key holding the
// wrong kind of value". "\r" and "\n" in it are written as spaces.
//
//noalloc:root
func (w *Writer) WriteError(msg string) {
	w.b = appendSimple(w.b, '-', msg)
}

// WriteInt writes an integer.
//
//noalloc:root
func (w *Writer) WriteInt(n int) {
	w.WriteInt64(int64(n))
}

// WriteInt64 writes an integer.
//
//noalloc:root
func (w *Writer) WriteInt64(n int64) {
	w.b = appendInt(w.b, n)
}

// WriteUint64 writes an integer. A value above [math.MaxInt64] is out of
// range for RESP integers, which are signed 64-bit: in RESP3 it is written
// as a big number and in RESP2 as a bulk string.
//
//noalloc:root
func (w *Writer) WriteUint64(n uint64) {
	if n <= math.MaxInt64 {
		w.WriteInt64(int64(n))
		return
	}
	var tmp [20]byte
	digits := strconv.AppendUint(tmp[:0], n, 10)
	if w.proto == RESP3 {
		w.b = appendLine(w.b, '(', digits)
		return
	}
	w.b = appendBulk(w.b, digits)
}

// WriteBulk writes a bulk string.
//
//noalloc:root
func (w *Writer) WriteBulk(v []byte) {
	w.b = appendBulk(w.b, v)
}

// WriteBulkString writes a bulk string.
//
//noalloc:root
func (w *Writer) WriteBulkString(s string) {
	w.b = appendBulkString(w.b, s)
}

// WriteNull writes the null that stands for a missing value, such as GET on
// a key that doesn't exist: "_" in RESP3 and the null bulk string "$-1" in
// RESP2.
//
//noalloc:root
func (w *Writer) WriteNull() {
	if w.proto == RESP3 {
		w.b = append(w.b, "_\r\n"...)
		return
	}
	w.b = append(w.b, "$-1\r\n"...)
}

// WriteNullArray writes the null that stands for a missing array, such as
// BLPOP when it times out: "_" in RESP3 and the null array "*-1" in RESP2.
//
//noalloc:root
func (w *Writer) WriteNullArray() {
	if w.proto == RESP3 {
		w.b = append(w.b, "_\r\n"...)
		return
	}
	w.b = append(w.b, "*-1\r\n"...)
}

// WriteArray writes the header of an array of n values. A negative n writes
// a null array, as [Writer.WriteNullArray] does.
//
//noalloc:root
func (w *Writer) WriteArray(n int) {
	if n < 0 {
		w.WriteNullArray()
		return
	}
	w.b = appendHeader(w.b, '*', n)
}

// WriteMap writes the header of a map of n key-value pairs, followed by n
// keys each followed by its value. In RESP2 it is an array of 2n values.
// A negative n writes a null array.
//
//noalloc:root
func (w *Writer) WriteMap(n int) {
	switch {
	case n < 0:
		w.WriteNullArray()
	case w.proto == RESP3:
		w.b = appendHeader(w.b, '%', n)
	default:
		w.b = appendHeader(w.b, '*', 2*n)
	}
}

// WriteSet writes the header of a set of n values. In RESP2 it is an array.
// A negative n writes a null array.
//
//noalloc:root
func (w *Writer) WriteSet(n int) {
	w.writeAggregate('~', n)
}

// WritePush writes the header of a push message of n values, the first of
// which is its kind, such as "message" for Pub/Sub. In RESP2 it is an array.
// A negative n writes a null array.
//
//noalloc:root
func (w *Writer) WritePush(n int) {
	w.writeAggregate('>', n)
}

// writeAggregate writes the header of a RESP3 aggregate of type c, which is
// an array in RESP2.
func (w *Writer) writeAggregate(c byte, n int) {
	switch {
	case n < 0:
		w.WriteNullArray()
	case w.proto == RESP3:
		w.b = appendHeader(w.b, c, n)
	default:
		w.b = appendHeader(w.b, '*', n)
	}
}

// WriteDouble writes a floating point number: a double in RESP3 and a bulk
// string in RESP2. It is written in the fewest digits that read back as f,
// without an exponent unless f is below 1e-6 or at least 1e21. An exponent
// has a sign and at least two digits, as in 1.5e-07 and 1e+21. Infinities
// are "inf" and "-inf", and NaN is "nan".
//
//noalloc:root
func (w *Writer) WriteDouble(f float64) {
	var tmp [32]byte
	digits := appendDouble(tmp[:0], f)
	if w.proto == RESP3 {
		w.b = appendLine(w.b, ',', digits)
		return
	}
	w.b = appendBulk(w.b, digits)
}

// appendDouble appends f the way [Writer.WriteDouble] writes it.
func appendDouble(b []byte, f float64) []byte {
	switch abs := math.Abs(f); {
	case math.IsNaN(f):
		return append(b, "nan"...)
	case math.IsInf(f, 1):
		return append(b, "inf"...)
	case math.IsInf(f, -1):
		return append(b, "-inf"...)
	case abs == 0 || abs >= 1e-6 && abs < 1e21:
		return strconv.AppendFloat(b, f, 'f', -1, 64)
	}
	return strconv.AppendFloat(b, f, 'e', -1, 64)
}

// WriteBool writes a boolean: "#t" or "#f" in RESP3, and the integer 1 or 0
// in RESP2.
//
//noalloc:root
func (w *Writer) WriteBool(v bool) {
	switch {
	case w.proto == RESP3 && v:
		w.b = append(w.b, "#t\r\n"...)
	case w.proto == RESP3:
		w.b = append(w.b, "#f\r\n"...)
	case v:
		w.b = append(w.b, ":1\r\n"...)
	default:
		w.b = append(w.b, ":0\r\n"...)
	}
}

// WriteBigNumber writes an integer too large for a 64-bit integer, given in
// decimal, such as "3492890328409238509324850943850943825024385": a big
// number in RESP3 and a bulk string in RESP2. The caller makes sure s is
// a number; "\r" and "\n" in it are written as spaces.
//
//noalloc:root
func (w *Writer) WriteBigNumber(s string) {
	if w.proto == RESP3 {
		w.b = appendSimple(w.b, '(', s)
		return
	}
	w.b = appendBulkString(w.b, s)
}

// WriteVerbatim writes text with its format, such as the output of INFO: a
// verbatim string in RESP3 and a bulk string of text alone in RESP2. format
// is three bytes: "txt" for plain text or "mkd" for Markdown. Any other
// length is written as "txt".
//
//noalloc:root
func (w *Writer) WriteVerbatim(format string, text []byte) {
	if w.proto != RESP3 {
		w.b = appendBulk(w.b, text)
		return
	}
	if len(format) != 3 {
		format = "txt"
	}
	w.b = appendVerbatim(w.b, format, text)
}

// appendHeader appends the type byte c, the count n and "\r\n".
func appendHeader(b []byte, c byte, n int) []byte {
	b = append(b, c)
	b = strconv.AppendInt(b, int64(n), 10)
	return append(b, '\r', '\n')
}

// appendInt appends n as an integer.
func appendInt(b []byte, n int64) []byte {
	b = append(b, ':')
	b = strconv.AppendInt(b, n, 10)
	return append(b, '\r', '\n')
}

// appendLine appends the type byte c, v and "\r\n". v must not hold "\r" or
// "\n".
func appendLine(b []byte, c byte, v []byte) []byte {
	b = append(b, c)
	b = append(b, v...)
	return append(b, '\r', '\n')
}

// appendVerbatim appends text as a verbatim string of the three-byte format.
func appendVerbatim(b []byte, format string, text []byte) []byte {
	b = appendHeader(b, '=', len(text)+4)
	b = append(b, format...)
	b = append(b, ':')
	b = append(b, text...)
	return append(b, '\r', '\n')
}

// appendBulk appends v as a bulk string.
func appendBulk(b, v []byte) []byte {
	b = appendHeader(b, '$', len(v))
	b = append(b, v...)
	return append(b, '\r', '\n')
}

// appendBulkString appends s as a bulk string.
func appendBulkString(b []byte, s string) []byte {
	b = appendHeader(b, '$', len(s))
	b = append(b, s...)
	return append(b, '\r', '\n')
}

// appendSimple appends the type byte c and s as a line, with any "\r" or
// "\n" in s written as a space.
func appendSimple(b []byte, c byte, s string) []byte {
	b = append(b, c)
	start := len(b)
	b = append(b, s...)
	for i := start; i < len(b); i++ {
		if b[i] == '\r' || b[i] == '\n' {
			b[i] = ' '
		}
	}
	return append(b, '\r', '\n')
}
