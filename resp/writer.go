package resp

import (
	"math"
	"math/bits"
	"slices"
	"strconv"
	"strings"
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

// reserve extends the buffer by n bytes and returns them for the caller to
// fill. It is the only place a Writer allocates.
func (w *Writer) reserve(n int) []byte {
	l := len(w.b)
	if cap(w.b)-l < n {
		w.b = slices.Grow(w.b, n) //noalloc:exempt growth: the buffer grows to fit the largest batch of replies, then is reused
	}
	w.b = w.b[:l+n]
	return w.b[l:]
}

// WriteRaw appends b unchanged. b must be one or more whole RESP values.
//
//noalloc:root
func (w *Writer) WriteRaw(b []byte) {
	copy(w.reserve(len(b)), b)
}

// WriteString writes a simple string, such as "+OK\r\n". A simple string
// can't hold "\r" or "\n", so they are written as spaces. Use
// [Writer.WriteBulkString] for text that may contain them.
//
//noalloc:root
func (w *Writer) WriteString(s string) {
	w.writeSimple('+', s)
}

// WriteError writes an error. msg starts with an error code, as in
// "ERR unknown command" or "WRONGTYPE Operation against a key holding the
// wrong kind of value". "\r" and "\n" in it are written as spaces.
//
//noalloc:root
func (w *Writer) WriteError(msg string) {
	w.writeSimple('-', msg)
}

// writeSimple writes the type byte c and s as a line, with any "\r" or "\n"
// in s written as a space.
func (w *Writer) writeSimple(c byte, s string) {
	b := w.reserve(len(s) + 3)
	b[0] = c
	line := b[1 : len(b)-2]
	if len(s) <= 16 {
		// Copying byte by byte beats calling memmove for short strings,
		// such as "OK".
		for i := range line {
			c := s[i]
			if c == '\r' || c == '\n' {
				c = ' '
			}
			line[i] = c
		}
	} else {
		copy(line, s)
		if strings.IndexByte(s, '\r') >= 0 || strings.IndexByte(s, '\n') >= 0 {
			for i, c := range line {
				if c == '\r' || c == '\n' {
					line[i] = ' '
				}
			}
		}
	}
	b[len(b)-2] = '\r'
	b[len(b)-1] = '\n'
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
	// As uint64, a negative n is huge, so this takes only 0 to 9.
	if uint64(n) < 10 {
		b := w.reserve(4)
		b[0], b[1], b[2], b[3] = ':', byte('0'+n), '\r', '\n'
		return
	}
	if n < 0 {
		// Negating as uint64 also works for math.MinInt64, whose magnitude
		// doesn't fit in an int64.
		w.writeDecimal(':', true, -uint64(n))
		return
	}
	w.writeDecimal(':', false, uint64(n))
}

// writeDecimal writes the type byte c, a minus sign if neg, u in decimal and
// "\r\n".
func (w *Writer) writeDecimal(c byte, neg bool, u uint64) {
	sign := 0
	if neg {
		sign = 1
	}
	d := decimalLen(u)
	b := w.reserve(1 + sign + d + 2)
	b[0] = c
	if sign == 1 {
		b[1] = '-'
	}
	putDecimal(b[1+sign:1+sign+d], u)
	b[len(b)-2] = '\r'
	b[len(b)-1] = '\n'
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
	d := decimalLen(n)
	if w.proto == RESP3 {
		b := w.reserve(1 + d + 2)
		b[0] = '('
		putDecimal(b[1:1+d], n)
		b[len(b)-2] = '\r'
		b[len(b)-1] = '\n'
		return
	}
	var tmp [20]byte
	putDecimal(tmp[:d], n)
	w.WriteBulk(tmp[:d])
}

// writeHeader writes the type byte c, the count n and "\r\n". n is unsigned
// so that a RESP2 map can double any int count.
func (w *Writer) writeHeader(c byte, n uint64) {
	if n < 10 {
		b := w.reserve(4)
		b[0], b[1], b[2], b[3] = c, byte('0'+n), '\r', '\n'
		return
	}
	w.writeDecimal(c, false, n)
}

// WriteBulk writes a bulk string. v may lie in the spare capacity of the
// buffer the Writer appends to.
//
//noalloc:root
func (w *Writer) WriteBulk(v []byte) {
	n := len(v)
	d := decimalLen(uint64(n))
	b := w.reserve(1 + d + 2 + n + 2)
	// Copy v before writing the header: v may lie in the spare capacity
	// the header now covers.
	copy(b[3+d:], v)
	b[0] = '$'
	putDecimal(b[1:1+d], uint64(n))
	b[1+d], b[2+d] = '\r', '\n'
	b[len(b)-2], b[len(b)-1] = '\r', '\n'
}

// WriteBulkString writes a bulk string.
//
//noalloc:root
func (w *Writer) WriteBulkString(s string) {
	n := len(s)
	d := decimalLen(uint64(n))
	b := w.reserve(1 + d + 2 + n + 2)
	b[0] = '$'
	putDecimal(b[1:1+d], uint64(n))
	b[1+d], b[2+d] = '\r', '\n'
	copy(b[3+d:], s)
	b[len(b)-2], b[len(b)-1] = '\r', '\n'
}

// WriteNull writes the null that stands for a missing value, such as GET on
// a key that doesn't exist: "_" in RESP3 and the null bulk string "$-1" in
// RESP2.
//
//noalloc:root
func (w *Writer) WriteNull() {
	if w.proto == RESP3 {
		copy(w.reserve(3), "_\r\n")
		return
	}
	copy(w.reserve(5), "$-1\r\n")
}

// WriteNullArray writes the null that stands for a missing array, such as
// BLPOP when it times out: "_" in RESP3 and the null array "*-1" in RESP2.
//
//noalloc:root
func (w *Writer) WriteNullArray() {
	if w.proto == RESP3 {
		copy(w.reserve(3), "_\r\n")
		return
	}
	copy(w.reserve(5), "*-1\r\n")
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
	w.writeHeader('*', uint64(n))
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
		w.writeHeader('%', uint64(n))
	default:
		w.writeHeader('*', 2*uint64(n))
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
		w.writeHeader(c, uint64(n))
	default:
		w.writeHeader('*', uint64(n))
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
	digits := formatDouble(&tmp, f)
	if w.proto == RESP3 {
		b := w.reserve(1 + len(digits) + 2)
		b[0] = ','
		copy(b[1:], digits)
		b[len(b)-2] = '\r'
		b[len(b)-1] = '\n'
		return
	}
	w.WriteBulk(digits)
}

// formatDouble formats f the way [Writer.WriteDouble] writes it, in tmp.
func formatDouble(tmp *[32]byte, f float64) []byte {
	abs := math.Abs(f)
	switch {
	case math.IsNaN(f):
		return append(tmp[:0], "nan"...)
	// Only the infinities exceed MaxFloat64; NaN is handled above.
	case abs > math.MaxFloat64 && f > 0:
		return append(tmp[:0], "inf"...)
	case abs > math.MaxFloat64:
		return append(tmp[:0], "-inf"...)
	case abs < 1<<53 && f == math.Trunc(f):
		// An integer: what strconv writes for it, without its work. Below
		// 2^53 every integer is exact and fits in an int64, and strconv
		// writes it with no decimal point.
		i := int64(f)
		u, sign := uint64(i), 0
		// -0 converts to i == 0: check the sign bit to write "-0", as
		// strconv does.
		if f < 0 || f == 0 && math.Signbit(f) {
			u, sign = uint64(-i), 1
			tmp[0] = '-'
		}
		d := decimalLen(u)
		putDecimal(tmp[sign:sign+d], u)
		return tmp[:sign+d]
	case abs >= 1e-6 && abs < 1e21:
		return strconv.AppendFloat(tmp[:0], f, 'f', -1, 64) //noalloc:exempt measured: 32 bytes hold any float64, which TestWriterNoAllocs checks
	}
	return strconv.AppendFloat(tmp[:0], f, 'e', -1, 64) //noalloc:exempt measured: 32 bytes hold any float64, which TestWriterNoAllocs checks
}

// WriteBool writes a boolean: "#t" or "#f" in RESP3, and the integer 1 or 0
// in RESP2.
//
//noalloc:root
func (w *Writer) WriteBool(v bool) {
	b := w.reserve(4)
	b[2], b[3] = '\r', '\n'
	switch {
	case w.proto == RESP3 && v:
		b[0], b[1] = '#', 't'
	case w.proto == RESP3:
		b[0], b[1] = '#', 'f'
	case v:
		b[0], b[1] = ':', '1'
	default:
		b[0], b[1] = ':', '0'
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
		w.writeSimple('(', s)
		return
	}
	w.WriteBulkString(s)
}

// WriteVerbatim writes text with its format, such as the output of INFO: a
// verbatim string in RESP3 and a bulk string of text alone in RESP2. format
// is three bytes: "txt" for plain text or "mkd" for Markdown. Any other
// length is written as "txt". text may lie in the spare capacity of the
// buffer the Writer appends to.
//
//noalloc:root
func (w *Writer) WriteVerbatim(format string, text []byte) {
	if w.proto != RESP3 {
		w.WriteBulk(text)
		return
	}
	if len(format) != 3 {
		format = "txt"
	}
	// The layout is "=<n>\r\n<format>:<text>\r\n", where n counts the
	// three bytes of format, the colon and text. text starts 1+d+6 bytes in.
	n := len(text) + 4
	d := decimalLen(uint64(n))
	b := w.reserve(1 + d + 2 + n + 2)
	// Copy text first: it may lie in the spare capacity the framing covers,
	// as in WriteBulk.
	copy(b[1+d+6:], text)
	b[0] = '='
	putDecimal(b[1:1+d], uint64(n))
	b = b[1+d:]
	b[0], b[1] = '\r', '\n'
	copy(b[2:], format)
	b[5] = ':'
	b[len(b)-2] = '\r'
	b[len(b)-1] = '\n'
}

// decimalLen returns the number of decimal digits in u.
func decimalLen(u uint64) int {
	if u < 10 {
		return 1
	}
	// bits.Len64(u) * log10(2), which is at most one short: 1233/4096
	// approximates log10(2) = 0.30103. Comparing u with pow10[d] adds the
	// digit it misses.
	d := (bits.Len64(u) * 1233) >> 12
	if u >= pow10[d] {
		d++
	}
	return d
}

// pow10[i] is 10^i. decimalLen indexes it with up to 64*1233>>12 = 19, so
// it must reach 1e19, the largest power of ten in a uint64.
var pow10 = [...]uint64{
	1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
}

// putDecimal writes u in decimal to b, which is exactly decimalLen(u) long.
func putDecimal(b []byte, u uint64) {
	i := len(b)
	for u >= 100 {
		q := u / 100
		// u - q*100 is u % 100 without a second division. Doubled, it is
		// the index of its pair in digitPairs.
		r := (u - q*100) * 2
		u = q
		i -= 2
		b[i], b[i+1] = digitPairs[r], digitPairs[r+1]
	}
	if u >= 10 {
		b[i-2], b[i-1] = digitPairs[u*2], digitPairs[u*2+1]
		return
	}
	b[i-1] = byte('0' + u)
}

// digitPairs holds the two ASCII digits of every number from 00 to 99: those
// of n are digitPairs[2*n] and digitPairs[2*n+1]. With it, putDecimal writes
// two digits per division.
const digitPairs = "00010203040506070809" +
	"10111213141516171819" +
	"20212223242526272829" +
	"30313233343536373839" +
	"40414243444546474849" +
	"50515253545556575859" +
	"60616263646566676869" +
	"70717273747576777879" +
	"80818283848586878889" +
	"90919293949596979899"
