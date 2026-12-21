package resp

import (
	"bytes"
	"math"
	"slices"
)

// The limits a zero [Parser] field stands for. They are Redis's defaults.
const (
	// DefaultMaxArgs is the default for [Parser.MaxArgs].
	DefaultMaxArgs = 1024 * 1024

	// DefaultMaxBulkLen is the default for [Parser.MaxBulkLen], Redis's
	// proto-max-bulk-len.
	DefaultMaxBulkLen = 512 << 20

	// DefaultMaxInlineLen is the default for [Parser.MaxInlineLen], Redis's
	// PROTO_INLINE_MAX_SIZE.
	DefaultMaxInlineLen = 64 << 10
)

// Parser splits client requests into their arguments. It reads two forms of
// request: an array of bulk strings ("*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n"), which
// clients send, and an inline command ("ECHO hi\r\n"), which people type into
// telnet or redis-cli.
//
// The zero value is ready to use with the default limits. A Parser keeps the
// argument slice it returns and reuses it, so it allocates only when a request
// has more arguments than it has room for. When the slice has room for more
// than 1024 arguments and 64 requests in a row have each used less than half
// of it, the Parser drops it. A connection that goes idle after a large
// request keeps the slice until [Parser.Reset]. Between calls a Parser refers
// only to the input of the last request it parsed, whole or in part. A Parser
// is not safe for concurrent use: give each connection its own.
type Parser struct {
	// MaxArgs is the most arguments an array request may have. Zero means
	// [DefaultMaxArgs]. Inline commands are bounded by MaxInlineLen instead.
	MaxArgs int

	// MaxBulkLen is the longest bulk string an array request may have, in
	// bytes. Zero means [DefaultMaxBulkLen].
	MaxBulkLen int

	// MaxInlineLen is the longest inline command, in bytes, line ending
	// included. Zero means [DefaultMaxInlineLen].
	MaxInlineLen int

	// args holds the arguments of the last request parsed, whole or in
	// part, with the capacity grown so far.
	args [][]byte

	// filled is how many slots of args, from the start, may point into
	// input.
	filled int

	// underused counts the requests in a row that have used less than half
	// of an args larger than keptArgs.
	underused int

	// need is what Need returns.
	need int

	// checked, when above zero, is how far the last call to Next checked
	// a request it found incomplete, counted from the request's first
	// byte: for an array, where the first bulk string it hasn't seen whole
	// starts, and for an inline command, how many bytes it searched for
	// the line's end. left is how many bulk strings of the array are still
	// to check, and count is the array's count, or 0 for an inline command.
	// The next call continues from there, so a request that arrives over
	// many reads is checked once, not again from its first byte at every
	// read.
	checked, left, count int
}

// A Parser keeps an argument slice with room for up to keptArgs arguments.
// It drops a larger one after shrinkAfter requests in a row have each used
// less than half of it. Requiring a run of them means a workload that mixes
// large and small requests keeps its slice instead of growing it again
// every time.
const (
	keptArgs    = 1024
	shrinkAfter = 64
)

// Next parses the first request in b and returns its arguments and the
// number of bytes it consumed.
//
// The arguments are sub-slices of b, capped at their length, so appending to
// one copies it rather than overwriting b. The slice that holds them is
// capped too, so appending to it copies it rather than writing into the
// Parser. They stay valid until the next call to Next and while b is
// unchanged.
//
// When b doesn't hold a whole request, Next returns no arguments. It may still
// consume bytes: like Redis, it skips empty lines and arrays with a count of 0
// or less. The caller drops the n bytes and calls Next again with more data,
// so a server's read loop is:
//
//	for {
//		args, n, err := p.Next(buf)
//		buf = buf[n:]
//		if err != nil || len(args) == 0 {
//			break // on err: w.WriteError("ERR " + err.Error()), then close
//		}
//		// handle args
//	}
//
// Next remembers how far it checked an incomplete request and continues
// from there, so a request that arrives over many reads costs time linear
// in its size. After a call that returns no arguments, the next call must
// pass the same bytes that call didn't consume, possibly copied elsewhere,
// followed by any that have arrived since. To pass other input, call
// [Parser.Reset] first. Lowering MaxBulkLen with part of a request still to
// come applies to the bulk strings already checked only once the request is
// whole; call Reset to apply it at once.
//
// A quoted argument in an inline command, such as "a\tb", is decoded in place:
// Next rewrites the bytes of b that the line spans. It does so only when the
// whole line has arrived.
//
// A malformed request returns a *[ProtocolError]. The connection can't
// recover from one: the server should send the error and close it.
//
//noalloc:root
func (p *Parser) Next(b []byte) (args [][]byte, n int, err error) {
	p.need = 0
	if p.checked > 0 && p.resume(b) {
		return nil, 0, nil
	}
	for n < len(b) {
		var used int
		if b[n] == '*' {
			args, used, err = p.parseArray(b[n:])
		} else {
			args, used, err = p.parseInline(b[n:])
		}
		if err != nil {
			p.args, p.filled = nil, 0
			return nil, n, err
		}
		if used == 0 {
			break
		}
		n += used
		if len(args) > 0 {
			break
		}
	}
	// Drop the arguments of an earlier request that this one didn't
	// overwrite, so they don't keep the input they point into alive. A call
	// that parses nothing, such as the last one on a buffer, leaves the
	// arguments of the request before it.
	if len(p.args) < p.filled {
		clear(p.args[len(p.args):p.filled])
	}
	p.filled = len(p.args)
	if len(args) == 0 {
		// Not args, which may be the parser's empty slice after a blank
		// line: a caller appending to it would write into the parser.
		return nil, n, nil
	}
	if cap(p.args) > keptArgs {
		p.shrink(len(args))
	}
	return slices.Clip(args), n, nil
}

// Need returns the size in bytes of the request that the last call to
// [Parser.Next] found incomplete, counted from the first byte Next didn't
// consume, when Next got far enough to know it. It knows it once it has read
// the length of the bulk string that the request ends in partway. Otherwise
// Need returns 0: for a whole request, an error, and a request that
// stopped elsewhere, such as in a header.
//
// The value is a lower bound when the request has more bulk strings after
// that one. A server reading a large value can wait until it has buffered
// this many bytes before it calls Next again, rather than parsing the
// request from the start at every read.
func (p *Parser) Need() int {
	return p.need
}

// Reset drops the argument slice and the references it holds into earlier
// input, forgets how far [Parser.Next] checked an incomplete request, and
// keeps the limits. Call it between calls to Next, for example when the
// connection goes idle, to free the memory of a large request, or before
// passing Next input that doesn't continue an incomplete request. With part
// of a request still to come, the next call checks it again from its first
// byte, and the next request allocates a new slice. Like Next, it must not
// run at the same time as another call on the Parser: an idle sweep that
// runs on its own goroutine, such as a timer's, must hand the call to the
// goroutine that calls Next.
func (p *Parser) Reset() {
	p.args, p.filled, p.underused = nil, 0, 0
	p.checked, p.left, p.count = 0, 0, 0
}

// resume continues checking the request that the last call to Next found
// incomplete, if b starts with it, and forgets how far it got. It returns
// true when the request is still incomplete, having saved how far it got
// this time. Otherwise Next parses b from its first byte, which builds the
// arguments, reports any error and is the authority on whether the request
// is whole.
//
// The saved position is only trusted when b looks like the request it was
// saved for: the same kind, the same count, and at least as long. Input
// that doesn't look like it is checked from its first byte.
func (p *Parser) resume(b []byte) bool {
	if len(b) == 0 {
		// Nothing to check yet: keep the position for the next call.
		return false
	}
	checked, left, count := p.checked, p.left, p.count
	p.checked, p.left, p.count = 0, 0, 0
	if len(b) < checked || (b[0] == '*') != (count > 0) {
		return false
	}
	if count == 0 {
		// An inline command: look for its line end in the bytes that
		// arrived since. Past MaxInlineLen, parseInline reports the error.
		maxLen := p.MaxInlineLen
		if maxLen <= 0 {
			maxLen = DefaultMaxInlineLen
		}
		if len(b) >= maxLen || bytes.IndexByte(b[checked:], '\n') >= 0 {
			return false
		}
		p.checked = len(b)
		return true
	}
	// The count is checked against MaxArgs again, in case it has changed.
	maxArgs := p.MaxArgs
	if maxArgs <= 0 {
		maxArgs = DefaultMaxArgs
	}
	if n, _, ok := parseUint(b, 1, maxArgs); !ok || n != count {
		return false
	}
	return p.checkArray(b, checked, left, count)
}

// checkArray checks the last left bulk strings of an array of count that
// starts at b[0], the first of them at b[i], without building arguments.
// It returns true when one of them hasn't arrived whole, having saved
// where it starts and set need as parseArray does. Otherwise the array is
// whole or malformed, and parseArray, run next, says which.
func (p *Parser) checkArray(b []byte, i, left, count int) bool {
	maxBulk := p.MaxBulkLen
	if maxBulk <= 0 {
		maxBulk = DefaultMaxBulkLen
	}
	for ; left > 0; left-- {
		if i >= len(b) {
			p.checked, p.left, p.count = i, left, count
			return true
		}
		if b[i] != '$' {
			return false
		}
		size, j, ok := parseUint(b, i+1, maxBulk)
		if !ok {
			return false
		}
		if j == 0 || size > len(b)-j-2 {
			p.checked, p.left, p.count = i, left, count
			if j != 0 && size <= math.MaxInt-2-j {
				p.need = j + 2 + size
			}
			return true
		}
		end := j + size
		if b[end] != '\r' || b[end+1] != '\n' {
			return false
		}
		i = end + 2
	}
	return false
}

// shrink drops args once shrinkAfter requests in a row, the last of them
// with n arguments, have used less than half of it.
func (p *Parser) shrink(n int) {
	if 2*n >= cap(p.args) {
		p.underused = 0
		return
	}
	p.underused++
	if p.underused >= shrinkAfter {
		p.args, p.filled, p.underused = nil, 0, 0
	}
}

// parseArray parses an array of bulk strings that starts at b[0], which is
// '*'. It returns n == 0 when b holds only part of the array.
func (p *Parser) parseArray(b []byte) (args [][]byte, n int, err error) {
	maxArgs := p.MaxArgs
	if maxArgs <= 0 {
		maxArgs = DefaultMaxArgs
	}
	var count, i int
	switch {
	// Most requests have fewer than ten arguments: read a one-digit count
	// before calling parseUint.
	case len(b) >= 4 && isDigit(b[1]) && b[2] == '\r' && b[3] == '\n':
		count, i = int(b[1]-'0'), 4
	case len(b) >= 2 && b[1] == '-':
		// A negative count, such as "*-1", is a null array, which Redis
		// skips.
		// "*-0" is invalid: after the sign, the number must not be zero.
		count, i, ok := parseUint(b, 2, maxArgs)
		if !ok || i > 0 && count == 0 {
			return nil, 0, ErrInvalidMultibulkLength
		}
		return nil, i, nil
	default:
		var ok bool
		count, i, ok = parseUint(b, 1, maxArgs)
		if !ok {
			return nil, 0, ErrInvalidMultibulkLength
		}
		if i == 0 {
			return nil, 0, nil
		}
	}
	// The one-digit case above skips the limit that parseUint checks.
	if count > maxArgs {
		return nil, 0, ErrInvalidMultibulkLength
	}
	if count == 0 {
		return nil, i, nil
	}
	maxBulk := p.MaxBulkLen
	if maxBulk <= 0 {
		maxBulk = DefaultMaxBulkLen
	}
	args = p.args[:0]
	for range count {
		// Most bulk strings in requests are shorter than 100 bytes, so
		// read a length of one or two digits here before calling parseUint.
		// Like parseUint, these reject a leading zero: b[i+1]-'1' < 9 holds
		// for '1' to '9' only, since bytes below '1' wrap around. Each case
		// tests the '\r' first, which tells a one-digit length from a
		// longer one in one compare. Slicing b[i:] to drop the bounds
		// checks measured slower.
		var size, j int
		switch {
		case len(b)-i > 3 && b[i+2] == '\r' && b[i] == '$' && isDigit(b[i+1]) && b[i+3] == '\n':
			size, j = int(b[i+1]-'0'), i+4
		case len(b)-i > 4 && b[i+3] == '\r' && b[i] == '$' && b[i+1]-'1' < 9 && isDigit(b[i+2]) && b[i+4] == '\n':
			size, j = int(b[i+1]-'0')*10+int(b[i+2]-'0'), i+5
		case i >= len(b):
			// Keep the slice push may have grown, even for a partial
			// request.
			p.args = args
			p.checked, p.left, p.count = i, count-len(args), count
			return nil, 0, nil
		case b[i] != '$':
			return nil, 0, expectedBulkErrors[b[i]]
		default:
			var ok bool
			size, j, ok = parseUint(b, i+1, maxBulk)
			if !ok {
				return nil, 0, ErrInvalidBulkLength
			}
		}
		// The one- and two-digit cases skip the limit that parseUint checks.
		if size > maxBulk {
			return nil, 0, ErrInvalidBulkLength
		}
		if j == 0 || size > len(b)-j-2 {
			p.args = args
			p.checked, p.left, p.count = i, count-len(args), count
			// j+2+size can overflow only with MaxBulkLen near
			// math.MaxInt; Need is 0 then.
			if j != 0 && size <= math.MaxInt-2-j {
				p.need = j + 2 + size
			}
			return nil, 0, nil
		}
		end := j + size
		if b[end] != '\r' || b[end+1] != '\n' {
			return nil, 0, ErrInvalidBulkEnd
		}
		args = push(args, b[j:end:end])
		i = end + 2
	}
	p.args = args
	return args, i, nil
}

// parseUint parses the decimal number that starts at b[i] and ends with
// "\r\n", as in an array or bulk string header. It returns the number and
// the index after the "\r\n", or next == 0 when b ends first. It returns
// ok == false for no digits, a leading zero, a number above limit, or any
// other byte. So a header that hasn't ended yet holds at most as many digits
// as limit has: a client can't make the caller buffer one without end.
func parseUint(b []byte, i, limit int) (n, next int, ok bool) {
	start := i
	// Indexes are compared as remaining lengths, len(b)-i, because i+1
	// could overflow when b is math.MaxInt bytes long, on 32-bit systems.
	if len(b)-i > 1 && b[i] == '0' && b[i+1] != '\r' {
		return 0, 0, false
	}
	// n*10+d > limit, checked without computing it, which could overflow:
	// n > limit10, or n == limit10 and d > limitLast.
	limit10, limitLast := limit/10, limit%10
	for ; i < len(b); i++ {
		c := b[i]
		if c == '\r' {
			break
		}
		if !isDigit(c) {
			return 0, 0, false
		}
		d := int(c - '0')
		if n >= limit10 && (n > limit10 || d > limitLast) {
			return 0, 0, false
		}
		n = n*10 + d
	}
	switch {
	case len(b)-i <= 1:
		return 0, 0, true
	case i == start || b[i+1] != '\n':
		return 0, 0, false
	}
	return n, i + 2, true
}

// parseInline parses an inline command: one line of arguments separated by
// spaces. It returns n == 0 when b holds no "\n".
func (p *Parser) parseInline(b []byte) (args [][]byte, n int, err error) {
	maxLen := p.MaxInlineLen
	if maxLen <= 0 {
		maxLen = DefaultMaxInlineLen
	}
	nl := bytes.IndexByte(b, '\n')
	if nl < 0 {
		if len(b) >= maxLen {
			return nil, 0, ErrInlineTooBig
		}
		p.checked, p.left, p.count = len(b), 0, 0
		return nil, 0, nil
	}
	if nl >= maxLen {
		return nil, 0, ErrInlineTooBig
	}
	line := b[:nl]
	if len(line) > 0 && line[len(line)-1] == '\r' {
		line = line[:len(line)-1]
	}
	args, err = p.splitInline(line)
	if err != nil {
		return nil, 0, err
	}
	return args, nl + 1, nil
}

// splitInline splits line into arguments the way Redis's sdssplitargs does.
// Arguments are separated by whitespace. An unquoted argument ends at a space,
// "\t", "\r" or "\n", so "\v" and "\f" inside one are data. A quote starts
// a quoted part of the argument, which runs to its closing quote and ends the
// argument there: whitespace or the end of the line must follow. Double quotes
// allow the escapes \n, \r, \t, \b, \a and \xHH, and a backslash before any
// other byte stands for that byte. Single quotes allow only \'. Redis ends the
// line at a NUL byte, as C strings do; here NUL is data.
func (p *Parser) splitInline(line []byte) ([][]byte, error) {
	args := p.args[:0]
	i := 0
	for {
		for i < len(line) && isSpace(line[i]) {
			i++
		}
		if i == len(line) {
			break
		}
		start := i
		for i < len(line) && !stopsUnquoted[line[i]] {
			i++
		}
		end := i
		if i < len(line) && (line[i] == '"' || line[i] == '\'') {
			var ok bool
			end, i, ok = unquoteSpan(line, i, i+1, line[i])
			if !ok {
				p.args = args
				return nil, ErrUnbalancedQuotes
			}
		}
		args = push(args, line[start:end:end])
	}
	p.args = args
	return args, nil
}

// unquoteSpan decodes a quoted span whose opening quote q is just before
// line[r], writing the bytes from line[w], which is at most r. It returns
// where the decoded argument ends, where reading stopped, and false for an
// unbalanced quote. The closing quote must be followed by whitespace or the
// end of the line.
func unquoteSpan(line []byte, w, r int, q byte) (end, next int, ok bool) {
	for r < len(line) {
		c := line[r]
		switch {
		case c == q:
			r++
			if r < len(line) && !isSpace(line[r]) {
				return 0, 0, false
			}
			return w, r, true
		case c == '\\' && q == '"' && len(line)-r > 3 && line[r+1] == 'x' &&
			isHex(line[r+2]) && isHex(line[r+3]):
			c = unhex(line[r+2])<<4 | unhex(line[r+3])
			r += 4
		case c == '\\' && q == '"' && r+1 < len(line):
			c = unescape(line[r+1])
			r += 2
		case c == '\\' && q == '\'' && r+1 < len(line) && line[r+1] == '\'':
			r += 2
			c = '\''
		default:
			r++
		}
		line[w] = c
		w++
	}
	return 0, 0, false
}

// isDigit reports whether c is an ASCII decimal digit.
func isDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

// isSpace reports whether c is ASCII whitespace, as C's isspace does.
func isSpace(c byte) bool {
	return c == ' ' || c >= '\t' && c <= '\r'
}

// stopsUnquoted marks the bytes that end an unquoted inline argument, as in
// sdssplitargs (a narrower set than isSpace), and the quotes that start
// a quoted part of one.
var stopsUnquoted = [256]bool{' ': true, '\t': true, '\r': true, '\n': true, '"': true, '\'': true}

func isHex(c byte) bool {
	return c >= '0' && c <= '9' || c|0x20 >= 'a' && c|0x20 <= 'f'
}

func unhex(c byte) byte {
	if c <= '9' {
		return c - '0'
	}
	return (c | 0x20) - 'a' + 10
}

// unescape returns the byte a backslash followed by c stands for inside
// double quotes.
func unescape(c byte) byte {
	switch c {
	case 'n':
		return '\n'
	case 'r':
		return '\r'
	case 't':
		return '\t'
	case 'b':
		return '\b'
	case 'a':
		return '\a'
	}
	return c
}

// push appends arg to args, growing args only when it is full. The parser
// keeps the grown slice, so it stops growing once it has held the most
// arguments a request has had.
func push(args [][]byte, arg []byte) [][]byte {
	n := len(args)
	if n == cap(args) {
		args = slices.Grow(args, 1) //noalloc:exempt growth: the argument slice grows to the largest request, then is reused
	}
	args = args[:n+1]
	args[n] = arg
	return args
}
