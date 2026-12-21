package resp

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// equalCmds reports whether two lists of commands are the same, argument
// by argument.
func equalCmds(a, b [][]string) bool {
	return slices.EqualFunc(a, b, slices.Equal[[]string])
}

// parseAll parses every whole request in b and returns their arguments as
// strings, the bytes left over, and the first error.
func parseAll(p *Parser, b []byte) (cmds [][]string, rest []byte, err error) {
	for {
		args, n, err := p.Next(b)
		if n < 0 || n > len(b) {
			panic(fmt.Sprintf("Next consumed %d of %d bytes", n, len(b)))
		}
		b = b[n:]
		if err != nil || len(args) == 0 {
			return cmds, b, err
		}
		cmd := make([]string, len(args))
		for i, a := range args {
			cmd[i] = string(a)
		}
		cmds = append(cmds, cmd)
	}
}

func TestParserNext(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want [][]string
		rest string
	}{
		{"empty", "", nil, ""},
		{"array", "*1\r\n$4\r\nPING\r\n", [][]string{{"PING"}}, ""},
		{"array args", "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$5\r\nhello\r\n", [][]string{{"SET", "k", "hello"}}, ""},
		{"empty bulk", "*2\r\n$4\r\nECHO\r\n$0\r\n\r\n", [][]string{{"ECHO", ""}}, ""},
		{"binary bulk", "*2\r\n$4\r\nECHO\r\n$4\r\na\r\nb\r\n", [][]string{{"ECHO", "a\r\nb"}}, ""},
		{"pipeline", "*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nPING\r\nPING\r\n", [][]string{{"PING"}, {"PING"}, {"PING"}}, ""},
		{"zero count skipped", "*0\r\n*1\r\n$4\r\nPING\r\n", [][]string{{"PING"}}, ""},
		{"negative count skipped", "*-1\r\n*1\r\n$4\r\nPING\r\n", [][]string{{"PING"}}, ""},
		{"partial header", "*1\r", nil, "*1\r"},
		{"partial count", "*12", nil, "*12"},
		{"partial bulk", "*1\r\n$4\r\nPI", nil, "*1\r\n$4\r\nPI"},
		{"partial bulk end", "*1\r\n$4\r\nPING\r", nil, "*1\r\n$4\r\nPING\r"},
		{"partial second arg", "*2\r\n$4\r\nECHO\r\n", nil, "*2\r\n$4\r\nECHO\r\n"},
		{"whole then partial", "*1\r\n$4\r\nPING\r\n*1\r\n$4", [][]string{{"PING"}}, "*1\r\n$4"},
		{"inline", "PING\r\n", [][]string{{"PING"}}, ""},
		{"inline lf", "PING\n", [][]string{{"PING"}}, ""},
		{"inline args", "SET  k\tv \r\n", [][]string{{"SET", "k", "v"}}, ""},
		{"inline partial", "PIN", nil, "PIN"},
		{"inline blank lines", "\r\n\n  \r\nPING\r\n", [][]string{{"PING"}}, ""},
		{"blank lines only", "\r\n\r\n", nil, ""},
		{"inline double quotes", `SET "a b" "\x41\n\"\\\q"` + "\r\n", [][]string{{"SET", "a b", "A\n\"\\q"}}, ""},
		{"inline single quotes", `SET 'a "b' 'it\'s\n'` + "\r\n", [][]string{{"SET", `a "b`, `it's\n`}}, ""},
		{"inline quote inside argument", `SET a"b c" d` + "\n", [][]string{{"SET", "ab c", "d"}}, ""},
		{"inline empty quotes", `ECHO ""` + "\n", [][]string{{"ECHO", ""}}, ""},
		{"inline bad hex", `ECHO "\xZZ"` + "\n", [][]string{{"ECHO", "xZZ"}}, ""},
		{"inline then array", "PING\r\n*1\r\n$4\r\nPING\r\n", [][]string{{"PING"}, {"PING"}}, ""},
		{"inline vertical tab is data", "ECHO a\vb\fc\r\n", [][]string{{"ECHO", "a\vb\fc"}}, ""},
		{"inline leading vertical tab", "\v\fPING\n", [][]string{{"PING"}}, ""},
		{"inline vertical tab after quote", "ECHO \"a\"\vb\n", [][]string{{"ECHO", "a", "b"}}, ""},
		{"inline nul is data", "ECHO a\x00b\n", [][]string{{"ECHO", "a\x00b"}}, ""},
		{"two digit length", "*1\r\n$10\r\n0123456789\r\n", [][]string{{"0123456789"}}, ""},
		{
			"two digit lengths", "*2\r\n$12\r\n0123456789ab\r\n$21\r\n0123456789abcdefghijk\r\n",
			[][]string{{"0123456789ab", "0123456789abcdefghijk"}},
			"",
		},
		{"partial negative count", "*-", nil, "*-"},
		{
			"inline hex digits", `ECHO "\x4a\x4F\xA0\xff\x0a\x39\xaf\x2B"` + "\n",
			[][]string{{"ECHO", "JO\xa0\xff\n9\xaf+"}},
			"",
		},
		{
			"inline not hex digits", `ECHO "\x/0\x:0\x` + "`" + `0\xg0\x@0\xG0\x4g\xg4"` + "\n",
			[][]string{{"ECHO", "x/0x:0x`0xg0x@0xG0x4gxg4"}},
			"",
		},
		{"inline escapes", `ECHO "\n\r\t\b\a\q"` + "\n", [][]string{{"ECHO", "\n\r\t\b\aq"}}, ""},
		{
			"inline hex needs backslash x", `ECHO "ax41Ax41" 'a\x41' "\a41\y41"` + "\n",
			[][]string{{"ECHO", "ax41Ax41", `a\x41`, "\a41y41"}},
			"",
		},
		{"inline single quotes keep backslash", `ECHO 'A' 'z' 'a\"b'` + "\n", [][]string{{"ECHO", "A", "z", `a\"b`}}, ""},
		{"inline cr separates", "ECHO a\rb\n", [][]string{{"ECHO", "a", "b"}}, ""},
		{"inline control byte is data", "\x01a\n", [][]string{{"\x01a"}}, ""},
		{"inline high byte is data", "\xff\n", [][]string{{"\xff"}}, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var p Parser
			got, rest, err := parseAll(&p, []byte(tt.in))
			if err != nil {
				t.Fatalf("error: %v", err)
			}
			if !equalCmds(got, tt.want) || string(rest) != tt.rest {
				t.Fatalf("got %q rest %q, want %q rest %q", got, rest, tt.want, tt.rest)
			}
		})
	}
}

func TestParserErrors(t *testing.T) {
	tests := []struct {
		name string
		p    Parser
		in   string
		want string
	}{
		{"count not a number", Parser{}, "*x\r\n", ErrInvalidMultibulkLength.Error()},
		{"count empty", Parser{}, "*\r\n", ErrInvalidMultibulkLength.Error()},
		{"count without lf", Parser{}, "*1\rx", ErrInvalidMultibulkLength.Error()},
		{"count too big", Parser{}, "*99999999999999999999999\r\n", ErrInvalidMultibulkLength.Error()},
		{"count over limit", Parser{MaxArgs: 2}, "*3\r\n", ErrInvalidMultibulkLength.Error()},
		{"count at limit", Parser{MaxArgs: 2}, "*2\r\n$1\r\na\r\n$1\r\nb\r\n", ""},
		{"expected dollar", Parser{}, "*1\r\n+PING\r\n", "Protocol error: expected '$', got '+'"},
		{"bulk length not a number", Parser{}, "*1\r\n$x\r\n", ErrInvalidBulkLength.Error()},
		{"bulk length negative", Parser{}, "*1\r\n$-1\r\n", ErrInvalidBulkLength.Error()},
		{"bulk length empty", Parser{}, "*1\r\n$\r\n", ErrInvalidBulkLength.Error()},
		{"bulk over limit", Parser{MaxBulkLen: 3}, "*1\r\n$4\r\nPING\r\n", ErrInvalidBulkLength.Error()},
		{"bulk at limit", Parser{MaxBulkLen: 4}, "*1\r\n$4\r\nPING\r\n", ""},
		{"bulk without crlf", Parser{}, "*1\r\n$4\r\nPINGxx", ErrInvalidBulkEnd.Error()},
		{"inline over limit", Parser{MaxInlineLen: 8}, "ECHO 1234\r\n", ErrInlineTooBig.Error()},
		{"inline no newline over limit", Parser{MaxInlineLen: 8}, "ECHO 123", ErrInlineTooBig.Error()},
		{"inline at limit", Parser{MaxInlineLen: 8}, "ECHO 12\n", ""},
		{"unclosed double quote", Parser{}, `ECHO "abc` + "\r\n", ErrUnbalancedQuotes.Error()},
		{"unclosed single quote", Parser{}, `ECHO 'abc` + "\r\n", ErrUnbalancedQuotes.Error()},
		{"trailing backslash", Parser{}, `ECHO "abc\` + "\r\n", ErrUnbalancedQuotes.Error()},
		{"text after quote", Parser{}, `ECHO "a"b` + "\r\n", ErrUnbalancedQuotes.Error()},
		{"expected dollar got newline", Parser{}, "*1\r\n\n", "Protocol error: expected '$', got ' '"},
		{"count leading zero", Parser{}, "*01\r\n$4\r\nPING\r\n", ErrInvalidMultibulkLength.Error()},
		{"count negative zero", Parser{}, "*-0\r\n", ErrInvalidMultibulkLength.Error()},
		{"count negative leading zero", Parser{}, "*-01\r\n", ErrInvalidMultibulkLength.Error()},
		{"count zeros", Parser{}, "*" + strings.Repeat("0", 1<<16), ErrInvalidMultibulkLength.Error()},
		{"negative count zeros", Parser{}, "*-" + strings.Repeat("0", 1<<16), ErrInvalidMultibulkLength.Error()},
		{"count overflow", Parser{MaxArgs: math.MaxInt}, "*" + overMaxInt + "\r\n", ErrInvalidMultibulkLength.Error()},
		{"bulk leading zero", Parser{}, "*1\r\n$04\r\nPING\r\n", ErrInvalidBulkLength.Error()},
		{"bulk long leading zero", Parser{}, "*1\r\n$0004\r\nPING\r\n", ErrInvalidBulkLength.Error()},
		{"bulk zeros", Parser{}, "*1\r\n$" + strings.Repeat("0", 1<<16), ErrInvalidBulkLength.Error()},
		{"bulk length max int", Parser{MaxBulkLen: math.MaxInt}, "*1\r\n$" + strconv.Itoa(math.MaxInt) + "\r\n", ""},
		{"bulk length overflow", Parser{MaxBulkLen: math.MaxInt}, "*1\r\n$" + overMaxInt + "\r\n", ErrInvalidBulkLength.Error()},
		{"bulk length wraps", Parser{MaxBulkLen: math.MaxInt}, "*1\r\n$18446744073709551617\r\na\r\n", ErrInvalidBulkLength.Error()},

		// Bytes near the expected ones, where a one- or two-digit shortcut
		// could let them through.
		{"count byte before cr", Parser{}, "*1x\n", ErrInvalidMultibulkLength.Error()},
		{"count nul before lf", Parser{}, "*1\x00\n", ErrInvalidMultibulkLength.Error()},
		{"count cr then nul", Parser{}, "*1\r\x00", ErrInvalidMultibulkLength.Error()},
		{"count two digits nul", Parser{}, "*12\x00\n", ErrInvalidMultibulkLength.Error()},
		{"count two digits cr then nul", Parser{}, "*12\r\x00", ErrInvalidMultibulkLength.Error()},
		{"count plus sign", Parser{}, "*+1\r\n", ErrInvalidMultibulkLength.Error()},
		{"count partial leading zero", Parser{}, "*01", ErrInvalidMultibulkLength.Error()},
		{"expected dollar got colon", Parser{}, "*1\r\n:1\r\na\r\n", "Protocol error: expected '$', got ':'"},
		{"expected dollar got hash", Parser{}, "*1\r\n#1\r\na\r\n", "Protocol error: expected '$', got '#'"},
		{"expected dollar two digits", Parser{}, "*1\r\n:10\r\n0123456789\r\n", "Protocol error: expected '$', got ':'"},
		{"expected dollar two digits hash", Parser{}, "*1\r\n#10\r\n0123456789\r\n", "Protocol error: expected '$', got '#'"},
		{"expected dollar got tab", Parser{}, "*1\r\n\t", "Protocol error: expected '$', got '\t'"},
		{"expected dollar got nul", Parser{}, "*1\r\n\x00", "Protocol error: expected '$', got '\x00'"},
		{"expected dollar got 0xff", Parser{}, "*1\r\n\xff", "Protocol error: expected '$', got '\xff'"},
		{"bulk byte before cr", Parser{}, "*1\r\n$1x\na\r\n", ErrInvalidBulkLength.Error()},
		{"bulk nul before lf", Parser{}, "*1\r\n$1\x00\na\r\n", ErrInvalidBulkLength.Error()},
		{"bulk cr then byte", Parser{}, "*1\r\n$1\rxa\r\n", ErrInvalidBulkLength.Error()},
		{"bulk cr then nul", Parser{}, "*1\r\n$1\r\x00a\r\n", ErrInvalidBulkLength.Error()},
		{"bulk lf without cr", Parser{}, "*1\r\n$12\nx\r\n", ErrInvalidBulkLength.Error()},
		{"bulk two digits byte before cr", Parser{}, "*1\r\n$10x\n0123456789\r\n", ErrInvalidBulkLength.Error()},
		{"bulk two digits nul before lf", Parser{}, "*1\r\n$10\x00\n0123456789\r\n", ErrInvalidBulkLength.Error()},
		{"bulk two digits cr then byte", Parser{}, "*1\r\n$10\rx0123456789\r\n", ErrInvalidBulkLength.Error()},
		{"bulk two digits cr then nul", Parser{}, "*1\r\n$10\r\x000123456789\r\n", ErrInvalidBulkLength.Error()},
		{"bulk two digits colon", Parser{}, "*1\r\n$:0\r\n", ErrInvalidBulkLength.Error()},
		{"bulk two digits high byte", Parser{}, "*1\r\n$\xcf0\r\n", ErrInvalidBulkLength.Error()},
		{"bulk two digits second not digit", Parser{}, "*1\r\n$1x\r\n", ErrInvalidBulkLength.Error()},
		{
			"bulk two digits after cr data",
			Parser{},
			"*2\r\n$1\r\n\r\r\n$10x\n0123456789\r\n",
			ErrInvalidBulkLength.Error(),
		},
		{"bulk cr then wrong byte", Parser{}, "*1\r\n$1\r\na\rx", ErrInvalidBulkEnd.Error()},
		{"bulk cr then nul end", Parser{}, "*1\r\n$1\r\na\r\x00", ErrInvalidBulkEnd.Error()},
		{"bulk wrong byte then lf", Parser{}, "*1\r\n$1\r\nax\n", ErrInvalidBulkEnd.Error()},
		{"bulk nul then lf", Parser{}, "*1\r\n$1\r\na\x00\n", ErrInvalidBulkEnd.Error()},

		// Limits of more than one digit, and at and below the limit.
		{"count below two digit limit", Parser{MaxArgs: 12}, arrayOf(10), ""},
		{"count at two digit limit", Parser{MaxArgs: 12}, arrayOf(12), ""},
		{"count over two digit limit", Parser{MaxArgs: 12}, arrayOf(13), ErrInvalidMultibulkLength.Error()},
		{"partial count over limit", Parser{MaxArgs: 12}, "*13", ErrInvalidMultibulkLength.Error()},
		{"inline partial over limit", Parser{MaxInlineLen: 8}, "ECHO 1234", ErrInlineTooBig.Error()},
		{"inline newline at limit", Parser{MaxInlineLen: 8}, "ECHO 123\n", ErrInlineTooBig.Error()},

		// Limits below 1 mean the default, and 1 is a limit.
		{"max args negative", Parser{MaxArgs: -1}, arrayOf(3), ""},
		{"max args one", Parser{MaxArgs: 1}, "*2\r\n", ErrInvalidMultibulkLength.Error()},
		{"max bulk negative", Parser{MaxBulkLen: -1}, "*1\r\n$4\r\nPING\r\n", ""},
		{"max bulk one", Parser{MaxBulkLen: 1}, "*1\r\n$2\r\nab\r\n", ErrInvalidBulkLength.Error()},
		{"max inline negative", Parser{MaxInlineLen: -1}, "PING\n", ""},
		{"max inline one", Parser{MaxInlineLen: 1}, "a\n", ErrInlineTooBig.Error()},

		// The defaults are Redis's.
		{"default max args", Parser{}, "*1048576\r\n", ""},
		{"over default max args", Parser{}, "*1048577\r\n", ErrInvalidMultibulkLength.Error()},
		{"default max bulk", Parser{}, "*1\r\n$536870912\r\n", ""},
		{"over default max bulk", Parser{}, "*1\r\n$536870913\r\n", ErrInvalidBulkLength.Error()},
		{"default max inline", Parser{}, strings.Repeat("a", 65535) + "\n", ""},
		{"over default max inline", Parser{}, strings.Repeat("a", 65536) + "\n", ErrInlineTooBig.Error()},

		{"unclosed escaped double quote", Parser{}, `ECHO "a\"` + "\n", ErrUnbalancedQuotes.Error()},
		{"unclosed short hex escape", Parser{}, `ECHO "\x4` + "\n", ErrUnbalancedQuotes.Error()},
		{"single quote trailing backslash", Parser{}, `ECHO 'abc\` + "\r\n", ErrUnbalancedQuotes.Error()},
		{"unclosed escaped single quote", Parser{}, `ECHO 'a\'` + "\n", ErrUnbalancedQuotes.Error()},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := parseAll(&tt.p, []byte(tt.in))
			if tt.want == "" {
				if err != nil {
					t.Fatalf("error: %v", err)
				}
				return
			}
			if _, ok := errors.AsType[*ProtocolError](err); !ok || err.Error() != tt.want {
				t.Fatalf("error %v, want %s", err, tt.want)
			}
		})
	}
}

// arrayOf returns an array request of n one-byte arguments.
func arrayOf(n int) string {
	args := make([][]byte, n)
	for i := range args {
		args[i] = []byte("a")
	}
	return string(appendArray(nil, args))
}

// overMaxInt is math.MaxInt+1 in decimal.
var overMaxInt = strconv.FormatUint(uint64(math.MaxInt)+1, 10)

func TestParserErrorIs(t *testing.T) {
	var p Parser
	if _, _, err := p.Next([]byte("*1\r\n$x\r\n")); !errors.Is(err, ErrInvalidBulkLength) {
		t.Fatalf("error %v, want ErrInvalidBulkLength", err)
	}
}

// pipeline holds requests of every shape: arrays, inline commands with and
// without quotes, empty lines and skipped empty arrays.
const pipeline = "*1\r\n$4\r\nPING\r\n" +
	"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$10\r\nva\r\nl\x00ue!!\r\n" +
	"\r\n" +
	"*0\r\n" +
	"ECHO   hello\r\n" +
	`SET "a b" '\'c\'' "\x41\t"` + "\n" +
	"*2\r\n$3\r\nGET\r\n$0\r\n\r\n"

var pipelineWant = [][]string{
	{"PING"},
	{"SET", "key", "va\r\nl\x00ue!!"},
	{"ECHO", "hello"},
	{"SET", "a b", "'c'", "A\t"},
	{"GET", ""},
}

// TestParserSplit cuts the pipeline at every byte and feeds it in two
// reads, as a connection would.
func TestParserSplit(t *testing.T) {
	in := []byte(pipeline)
	for cut := 0; cut <= len(in); cut++ {
		var p Parser
		var pending []byte
		var got [][]string
		for _, part := range [][]byte{in[:cut], in[cut:]} {
			pending = append(pending, part...)
			cmds, rest, err := parseAll(&p, pending)
			if err != nil {
				t.Fatalf("cut %d: %v", cut, err)
			}
			got = append(got, cmds...)
			pending = append(pending[:0], rest...)
		}
		if !equalCmds(got, pipelineWant) || len(pending) != 0 {
			t.Fatalf("cut %d: got %q pending %q", cut, got, pending)
		}
	}
}

func TestParserNeed(t *testing.T) {
	get := "*2\r\n$3\r\nGET\r\n$5\r\nhello\r\n"
	tests := []struct {
		name string
		in   string
		want int
	}{
		{"in the last bulk", get[:len(get)-4], len(get)},
		{"before the last bulk's end", get[:len(get)-1], len(get)},
		{"in the first bulk", "*2\r\n$3\r\nGE", 13},
		{"in a bulk header", "*2\r\n$3", 0},
		{"after the array header", "*2\r\n", 0},
		{"in the array header", "*2", 0},
		{"inline", "GET hel", 0},
		{"after a blank line", "\r\n*1\r\n$4\r\nPI", 14},
		{"long bulk", "*1\r\n$100000\r\nabc", 4 + 9 + 100000 + 2},
		{"whole", get, 0},
		{"whole and part", get + get[:len(get)-1], 0},
		{"error", "*1\r\n$x\r\n", 0},
		{"empty", "", 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var p Parser
			// A stale value from an earlier call must not survive.
			_, _, _ = p.Next([]byte("*1\r\n$3\r\nab"))
			_, _, _ = p.Next([]byte(tt.in))
			if got := p.Need(); got != tt.want {
				t.Fatalf("Need() = %d, want %d", got, tt.want)
			}
		})
	}
}

// TestParserNeedPipeline cuts the pipeline at every byte and checks Need
// against the bytes that follow: it is more than what has arrived, and
// once that many have, the parser gets past the bulk string it stopped in.
// Then the request is whole, or Need grows, or it is 0 because the parser
// stopped in the next bulk string's header.
func TestParserNeedPipeline(t *testing.T) {
	for k := range len(pipeline) + 1 {
		var p Parser
		_, rest, err := parseAll(&p, []byte(pipeline[:k]))
		if err != nil {
			t.Fatalf("cut %d: %v", k, err)
		}
		need := p.Need()
		if need == 0 {
			continue
		}
		start := k - len(rest)
		if need <= len(rest) || start+need > len(pipeline) {
			t.Fatalf("cut %d: Need() = %d with %d bytes of the request here and %d in all",
				k, need, len(rest), len(pipeline)-start)
		}
		var q Parser
		args, _, err := q.Next([]byte(pipeline[start : start+need]))
		if next := q.Need(); err != nil || len(args) == 0 && next != 0 && next <= need {
			t.Fatalf("cut %d: with Need() = %d bytes: %q, Need() = %d, %v", k, need, args, q.Need(), err)
		}
	}
}

// TestParserByteAtATime feeds the pipeline one byte per read.
func TestParserByteAtATime(t *testing.T) {
	var p Parser
	var pending []byte
	var got [][]string
	for _, c := range []byte(pipeline) {
		pending = append(pending, c)
		cmds, rest, err := parseAll(&p, pending)
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, cmds...)
		pending = append(pending[:0], rest...)
	}
	if !equalCmds(got, pipelineWant) || len(pending) != 0 {
		t.Fatalf("got %q pending %q", got, pending)
	}
}

// TestParserResume feeds requests as growing prefixes, as a server does
// when they arrive over many reads, and checks that the parser continues
// checking where it stopped: the saved position never goes back and never
// passes the bytes that have arrived, and the result matches a whole parse.
func TestParserResume(t *testing.T) {
	inputs := map[string]string{
		"array":  mset(500),
		"inline": "SET key " + strings.Repeat("v", 20000) + "\r\n",
	}
	for name, in := range inputs {
		var whole Parser
		want, _, err := parseAll(&whole, []byte(in))
		if err != nil || len(want) != 1 {
			t.Fatalf("%s: whole parse: %q, %v", name, want, err)
		}
		for _, chunk := range []int{1, 7, 4096} {
			var p Parser
			var got [][]byte
			checked := 0
			for end := chunk; ; end += chunk {
				end = min(end, len(in))
				args, n, err := p.Next([]byte(in[:end]))
				if err != nil || n != 0 && n != len(in) {
					t.Fatalf("%s, chunk %d, end %d: %d bytes, %v", name, chunk, end, n, err)
				}
				if len(args) > 0 {
					got = args
					break
				}
				if end == len(in) {
					t.Fatalf("%s, chunk %d: no arguments from the whole request", name, chunk)
				}
				if p.checked < checked || p.checked > end {
					t.Fatalf("%s, chunk %d, end %d: checked %d after %d", name, chunk, end, p.checked, checked)
				}
				checked = p.checked
			}
			if p.checked != 0 {
				t.Fatalf("%s, chunk %d: checked %d after the whole request", name, chunk, p.checked)
			}
			if !slices.EqualFunc(got, want[0], func(a []byte, b string) bool { return string(a) == b }) {
				t.Fatalf("%s, chunk %d: got %d arguments, want %d", name, chunk, len(got), len(want[0]))
			}
		}
	}
}

// TestParserResumeSkipsChecked checks that a resumed call doesn't read the
// bulk strings an earlier call checked: it overwrites them with bytes that
// aren't RESP, which a check from the first byte would report.
func TestParserResumeSkipsChecked(t *testing.T) {
	in := []byte(manyArgs(100))
	var p Parser
	if args, n, err := p.Next(in[:len(in)/2]); args != nil || n != 0 || err != nil {
		t.Fatalf("first half: %d arguments, %d bytes, %v", len(args), n, err)
	}
	header := len("*101\r\n")
	if p.checked <= header {
		t.Fatalf("checked %d bytes, want more than the %d-byte header", p.checked, header)
	}
	b := bytes.Clone(in[:len(in)-1])
	for i := header; i < p.checked; i++ {
		b[i] = '!'
	}
	if args, n, err := p.Next(b); args != nil || n != 0 || err != nil {
		t.Fatalf("resumed: %d arguments, %d bytes, %v; want to wait for the last byte", len(args), n, err)
	}
}

// TestParserResumeError checks that a malformed bulk header is reported by
// the call that receives it, after calls that waited for the request.
func TestParserResumeError(t *testing.T) {
	var p Parser
	in := "*3\r\n$1\r\na\r\n"
	for _, more := range []string{"", "$1\r\nb\r\n"} {
		in += more
		if args, n, err := p.Next([]byte(in)); args != nil || n != 0 || err != nil {
			t.Fatalf("%q: %q, %d, %v; want to wait", in, args, n, err)
		}
	}
	in += "$x\r\n"
	if _, _, err := p.Next([]byte(in)); !errors.Is(err, ErrInvalidBulkLength) {
		t.Fatalf("%q: %v, want %v", in, err, ErrInvalidBulkLength)
	}
}

// TestParserResumeLimits checks that a resumed call applies limits lowered
// since the call that saved its position.
func TestParserResumeLimits(t *testing.T) {
	var p Parser
	if args, n, err := p.Next([]byte("*2\r\n$1\r\na\r\n")); args != nil || n != 0 || err != nil {
		t.Fatalf("first part: %q, %d, %v", args, n, err)
	}
	p.MaxArgs = 1
	if _, _, err := p.Next([]byte("*2\r\n$1\r\na\r\n$1000000\r\n")); !errors.Is(err, ErrInvalidMultibulkLength) {
		t.Fatalf("MaxArgs lowered: %v, want %v", err, ErrInvalidMultibulkLength)
	}
	p = Parser{}
	if args, n, err := p.Next([]byte("*2\r\n$1\r\na\r\n")); args != nil || n != 0 || err != nil {
		t.Fatalf("first part: %q, %d, %v", args, n, err)
	}
	p.MaxBulkLen = 10
	if _, _, err := p.Next([]byte("*2\r\n$1\r\na\r\n$1000000\r\n")); !errors.Is(err, ErrInvalidBulkLength) {
		t.Fatalf("MaxBulkLen lowered: %v, want %v", err, ErrInvalidBulkLength)
	}
}

// TestParserResumeOtherInput passes a whole request after an incomplete one
// without Reset, against the contract, and with it: either way the parser
// must parse the new request as if it came first.
func TestParserResumeOtherInput(t *testing.T) {
	part := "*2\r\n$3\r\nGET\r\n$5\r\nhel"
	inline := "GET hel"
	tests := []struct {
		name, first, in string
		want            []string
	}{
		{"same count", part, "*2\r\n$1\r\na\r\n$1\r\nb\r\n", []string{"a", "b"}},
		{"same count, long", part, "*2\r\n$3\r\nSET\r\n$10\r\n0123456789\r\n", []string{"SET", "0123456789"}},
		{"different count", part, "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n", []string{"SET", "k", "v"}},
		{"shorter", part, "*2\r\n$1\r\na\r\n$0\r\n\r\n", []string{"a", ""}},
		{"inline after array", part, "PING\r\n", []string{"PING"}},
		{"array after inline", inline, "*1\r\n$4\r\nPING\r\n", []string{"PING"}},
		{"inline after inline", inline, "ECHO a\r\n", []string{"ECHO", "a"}},
	}
	for _, tt := range tests {
		for _, reset := range []bool{false, true} {
			var p Parser
			if args, n, err := p.Next([]byte(tt.first)); args != nil || n != 0 || err != nil {
				t.Fatalf("%s: first request: %q, %d, %v", tt.name, args, n, err)
			}
			if reset {
				p.Reset()
			}
			got, rest, err := parseAll(&p, []byte(tt.in))
			if err != nil || len(rest) != 0 || !equalCmds(got, [][]string{tt.want}) {
				t.Fatalf("%s, reset %v: got %q, rest %q, %v; want %q", tt.name, reset, got, rest, err, tt.want)
			}
		}
	}
}

func TestParserArgsCapped(t *testing.T) {
	var p Parser
	b := []byte("*2\r\n$1\r\na\r\n$1\r\nb\r\n")
	args, _, err := p.Next(b)
	if err != nil {
		t.Fatal(err)
	}
	_ = append(args[0], 'X')
	if string(args[1]) != "b" || !bytes.Equal(b, []byte("*2\r\n$1\r\na\r\n$1\r\nb\r\n")) {
		t.Fatalf("append to an argument changed the input: %q", b)
	}

	// Appending to the argument list must not write into the parser's
	// slice, where Next would never clear what it put past the last
	// request.
	for _, in := range []string{"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n", "SET k v\r\n"} {
		args, _, err := p.Next([]byte(in))
		if err != nil || len(args) != 3 {
			t.Fatalf("Next(%q) = %q, %v", in, args, err)
		}
		if cap(args) != len(args) {
			t.Fatalf("Next(%q) returned room for %d more arguments", in, cap(args)-len(args))
		}
	}
}

// TestParserReleasesArgs checks that the Parser drops the arguments of
// a request once it has moved on, so they don't keep its input alive.
func TestParserReleasesArgs(t *testing.T) {
	var p Parser
	stale := func() []string {
		var got []string
		for _, a := range p.args[len(p.args):cap(p.args)] {
			if a != nil {
				got = append(got, string(a))
			}
		}
		return got
	}
	steps := []string{
		"SET k previous\r\n",
		"PING\r\n",
		"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n",
		"*2\r\n$3\r\nGET\r\n$1\r\nk", // partial
		"\r\n",                       // blank line: no request
	}
	for _, in := range steps {
		if _, _, err := p.Next([]byte(in)); err != nil {
			t.Fatal(err)
		}
		if got := stale(); len(got) > 0 {
			t.Fatalf("after %q the parser still holds %q", in, got)
		}
	}
	if _, _, err := p.Next([]byte("*1\r\n$x\r\n")); err == nil || p.args != nil {
		t.Fatalf("after an error the parser holds %q", p.args[:cap(p.args)])
	}
}

// TestParserNoRequestIsNil checks that Next returns nil arguments, not the
// parser's own empty slice, when b holds no whole request.
func TestParserNoRequestIsNil(t *testing.T) {
	var p Parser
	if args, _, err := p.Next([]byte("SET k v\r\n")); err != nil || len(args) != 3 {
		t.Fatalf("got %q, %v", args, err)
	}
	for _, in := range []string{"", "\r\n", "  \n", "*0\r\n", "*-1\r\n", "*2\r\n$3\r\nGET\r\n", "PIN"} {
		if args, _, err := p.Next([]byte(in)); err != nil || args != nil {
			t.Fatalf("Next(%q) = %#v, %v; want nil arguments", in, args, err)
		}
	}
}

// TestParserShrinksArgs checks that a request with many arguments doesn't
// leave its argument slice behind once a run of small requests follows, and
// that a workload mixing large and small requests keeps it.
func TestParserShrinksArgs(t *testing.T) {
	var p Parser
	big := []byte(mset(1000)) // 2001 arguments
	small := []byte("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n")
	next := func(in []byte, want int) {
		t.Helper()
		if args, _, err := p.Next(in); err != nil || len(args) != want {
			t.Fatalf("got %d arguments, %v; want %d", len(args), err, want)
		}
	}
	next(big, 2001)
	for range 3 * shrinkAfter {
		next(small, 2)
		if cap(p.args) < 2001 {
			t.Fatalf("a mixed workload dropped the slice: cap %d", cap(p.args))
		}
		next(big, 2001)
	}
	for i := range shrinkAfter {
		if cap(p.args) <= keptArgs {
			t.Fatalf("dropped after %d small requests, want %d", i, shrinkAfter)
		}
		next(small, 2)
	}
	if cap(p.args) > keptArgs {
		t.Fatalf("after %d small requests the parser keeps room for %d arguments", shrinkAfter, cap(p.args))
	}
}

// TestParserShrinkLimits checks the limits Parser documents, as numbers
// rather than through the constants: it keeps room for 1024 arguments, and
// drops a larger slice once 64 requests in a row have used less than half of
// it.
func TestParserShrinkLimits(t *testing.T) {
	small := []byte("*2\r\n$3\r\nGET\r\n$1\r\nk\r\n")
	run := func(capacity int, in []byte, requests int) *Parser {
		t.Helper()
		p := &Parser{args: make([][]byte, 0, capacity)}
		for range requests {
			if _, _, err := p.Next(in); err != nil {
				t.Fatal(err)
			}
		}
		return p
	}
	if p := run(1024, small, 1000); cap(p.args) != 1024 {
		t.Fatalf("room for 1024 arguments: cap %d after small requests, want it kept", cap(p.args))
	}
	if p := run(1025, small, 63); cap(p.args) != 1025 {
		t.Fatalf("room for 1025 arguments: cap %d after 63 small requests, want it kept", cap(p.args))
	}
	p := run(1025, small, 64)
	if p.args != nil {
		t.Fatalf("room for 1025 arguments: cap %d after 64 small requests, want it dropped", cap(p.args))
	}
	// Nothing must remain to clear after the drop.
	if args, _, err := p.Next([]byte("\r\n")); err != nil || args != nil {
		t.Fatalf("blank line after the drop: got %q, %v", args, err)
	}
	if p := run(2000, []byte(arrayOf(1000)), 64); cap(p.args) != 2000 {
		t.Fatalf("half used: cap %d, want 2000 kept", cap(p.args))
	}
	if p := run(2000, []byte(arrayOf(999)), 64); p.args != nil {
		t.Fatalf("less than half used: cap %d, want it dropped", cap(p.args))
	}
}

// TestParserAfterError checks that a Parser that returned an error parses
// what comes next, even though a server closes the connection instead.
func TestParserAfterError(t *testing.T) {
	var p Parser
	if _, _, err := p.Next([]byte("*1\r\n$x\r\n")); err == nil {
		t.Fatal("no error for a bad bulk length")
	}
	if args, n, err := p.Next([]byte("\r\n")); err != nil || args != nil || n != 2 {
		t.Fatalf("blank line after an error: got %q, %d bytes, %v", args, n, err)
	}
	if args, n, err := p.Next([]byte("PING\r\n")); err != nil || len(args) != 1 || string(args[0]) != "PING" || n != 6 {
		t.Fatalf("PING after an error: got %q, %d bytes, %v", args, n, err)
	}
}

// TestParserReset checks that Reset drops a large argument slice, keeps the
// limits, and leaves a partly received request to parse as if nothing
// happened.
func TestParserReset(t *testing.T) {
	p := Parser{MaxArgs: 2001}
	big := []byte(mset(1000)) // 2001 arguments
	if args, _, err := p.Next(big); err != nil || len(args) != 2001 {
		t.Fatalf("got %d arguments, %v; want 2001", len(args), err)
	}
	p.Reset()
	if p.args != nil || p.filled != 0 || p.underused != 0 {
		t.Fatalf("after Reset the parser holds %d slots, filled %d, underused %d", cap(p.args), p.filled, p.underused)
	}

	part := big[:len(big)/2]
	if args, n, err := p.Next(part); err != nil || args != nil || n != 0 {
		t.Fatalf("partial request: got %d arguments, %d bytes, %v", len(args), n, err)
	}
	if p.filled == 0 {
		t.Fatal("the partial request left no arguments to drop")
	}
	p.Reset()
	if p.args != nil {
		t.Fatalf("after Reset the parser holds %d slots", cap(p.args))
	}
	if args, n, err := p.Next(big); err != nil || len(args) != 2001 || n != len(big) {
		t.Fatalf("after Reset mid-request: got %d arguments, %d bytes, %v", len(args), n, err)
	}

	p.Reset()
	if _, _, err := p.Next([]byte(mset(1001))); !errors.Is(err, ErrInvalidMultibulkLength) {
		t.Fatalf("after Reset a request over MaxArgs got %v, want %v", err, ErrInvalidMultibulkLength)
	}
}

// appendArray encodes args as a RESP array of bulk strings.
func appendArray(b []byte, args [][]byte) []byte {
	b = append(b, '*')
	b = strconv.AppendInt(b, int64(len(args)), 10)
	b = append(b, '\r', '\n')
	for _, a := range args {
		b = append(b, '$')
		b = strconv.AppendInt(b, int64(len(a)), 10)
		b = append(b, '\r', '\n')
		b = append(b, a...)
		b = append(b, '\r', '\n')
	}
	return b
}

// FuzzParser parses its input whole and split in two at cut, with small
// limits or, when big is set, the largest. Whole, every argument must lie in
// the consumed input and read back the same when sent as an array. Split, the
// parser must find the same commands, error and leftover bytes.
func FuzzParser(f *testing.F) {
	f.Add([]byte(pipeline), uint16(17), false)
	f.Add([]byte("*2\r\n$4\r\nECHO\r\n$5\r\nhello\r\n"), uint16(9), true)
	f.Add([]byte(`SET "a\x41" 'b\'' c`+"\r\n"), uint16(5), false)
	f.Add([]byte("*-1\r\n\r\n*1\r\n$-1\r\n"), uint16(3), false)
	f.Add([]byte("*1\r\n$18446744073709551617\r\na\r\n"), uint16(12), true)
	f.Fuzz(func(t *testing.T, in []byte, cut uint16, big bool) {
		limits := Parser{MaxArgs: 64, MaxBulkLen: 1 << 10, MaxInlineLen: 1 << 10}
		if big {
			limits.MaxArgs, limits.MaxBulkLen = math.MaxInt, math.MaxInt
		}

		p := limits
		b := bytes.Clone(in)
		var want [][]string
		var wantErr error
		for {
			args, n, err := p.Next(b)
			if n < 0 || n > len(b) {
				t.Fatalf("consumed %d of %d bytes", n, len(b))
			}
			if err != nil {
				if _, ok := errors.AsType[*ProtocolError](err); !ok {
					t.Fatalf("error %T %v, want *ProtocolError", err, err)
				}
				wantErr = err
				break
			}
			if len(args) == 0 {
				b = b[n:]
				if need := p.Need(); need != 0 && need <= len(b) {
					t.Fatalf("Need() = %d with %d bytes left", need, len(b))
				}
				break
			}
			if p.Need() != 0 {
				t.Fatalf("Need() = %d after a whole request", p.Need())
			}
			cmd := make([]string, len(args))
			for i, a := range args {
				if cap(a) > 0 && !inside(b[:n], a) {
					t.Fatalf("argument %q is not inside the consumed input", a)
				}
				cmd[i] = string(a)
			}
			want = append(want, cmd)
			var q Parser
			again, m, err := q.Next(appendArray(nil, args))
			if err != nil || m == 0 || !slices.EqualFunc(again, args, bytes.Equal) {
				t.Fatalf("round trip of %q: got %q, %d, %v", args, again, m, err)
			}
			b = b[n:]
		}

		k := int(cut) % (len(in) + 1)
		q := limits
		got, pending, err := parseAll(&q, bytes.Clone(in[:k]))
		if err == nil {
			var more [][]string
			more, pending, err = parseAll(&q, append(bytes.Clone(pending), in[k:]...))
			got = append(got, more...)
		}
		if !equalCmds(got, want) || err != wantErr || err == nil && !bytes.Equal(pending, b) {
			t.Fatalf("split at %d: got %q, %v, pending %q; whole: %q, %v, pending %q",
				k, got, err, pending, want, wantErr, b)
		}
	})
}

// inside reports whether a's memory lies within b's.
func inside(b, a []byte) bool {
	for i := range b {
		if &b[i] == &a[0] {
			return i+len(a) <= len(b)
		}
	}
	return false
}

func TestParserNoAllocs(t *testing.T) {
	inputs := map[string][]byte{
		"array":    []byte("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"),
		"inline":   []byte("SET key value\r\n"),
		"quoted":   []byte(`SET "key" "va\x6cue"` + "\r\n"),
		"partial":  []byte("*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nval"),
		"pipeline": []byte(pipeline),
		// Near and above keptArgs, where the slice's rounded-up capacity
		// must not make the parser drop and grow it on every request.
		"mset1001": []byte(mset(500)),
		"mset1023": []byte(mset(511)),
		"mset3001": []byte(mset(1500)),
	}
	for name, in := range inputs {
		t.Run(name, func(t *testing.T) {
			var p Parser
			b := bytes.Clone(in)
			parse := func() {
				copy(b, in)
				rest := b
				for {
					args, n, err := p.Next(rest)
					rest = rest[n:]
					if err != nil || len(args) == 0 {
						return
					}
				}
			}
			parse() // grow the argument slice
			zeroAllocs(t, parse)
		})
	}
}

func BenchmarkParser(b *testing.B) {
	big := strings.Repeat("x", 16<<10)
	benchmarks := []struct {
		name string
		in   string
	}{
		{"ping", "*1\r\n$4\r\nPING\r\n"},
		{"set", "*3\r\n$3\r\nSET\r\n$10\r\nkey:000001\r\n$10\r\nvalue:0001\r\n"},
		{"set16k", "*3\r\n$3\r\nSET\r\n$10\r\nkey:000001\r\n$16384\r\n" + big + "\r\n"},
		{"mset100", mset(100)},
		{"inline", "SET key:000001 value:0001\r\n"},
		{"inline-quoted", `SET "key:000001" "value:\x30001"` + "\r\n"},
		{"pipeline100", strings.Repeat("*3\r\n$3\r\nSET\r\n$10\r\nkey:000001\r\n$10\r\nvalue:0001\r\n", 100)},
	}
	for _, bm := range benchmarks {
		b.Run(bm.name, func(b *testing.B) {
			in := []byte(bm.in)
			buf := bytes.Clone(in)
			var p Parser
			b.SetBytes(int64(len(in)))
			b.ReportAllocs()
			for b.Loop() {
				copy(buf, in)
				rest := buf
				for {
					args, n, err := p.Next(rest)
					rest = rest[n:]
					if err != nil {
						b.Fatal(err)
					}
					if len(args) == 0 {
						break
					}
				}
			}
		})
	}
}

// BenchmarkParserSplit measures a 16 KiB SET that arrives in 1 KiB reads,
// so each read parses the headers again.
func BenchmarkParserSplit(b *testing.B) {
	in := []byte("*3\r\n$3\r\nSET\r\n$10\r\nkey:000001\r\n$16384\r\n" + strings.Repeat("x", 16<<10) + "\r\n")
	var p Parser
	b.SetBytes(int64(len(in)))
	b.ReportAllocs()
	for b.Loop() {
		for end := 1 << 10; ; end += 1 << 10 {
			end = min(end, len(in))
			args, _, err := p.Next(in[:end])
			if err != nil {
				b.Fatal(err)
			}
			if len(args) > 0 {
				break
			}
		}
	}
}

// BenchmarkParserSplitArgs measures a request of many 100-byte arguments
// that arrives in 64 KiB reads. The time per byte stays flat as the request
// grows only if each read costs work in proportion to the bytes it added.
func BenchmarkParserSplitArgs(b *testing.B) {
	for _, n := range []int{10000, 80000} {
		b.Run("args="+strconv.Itoa(n), func(b *testing.B) {
			in := []byte(manyArgs(n))
			var p Parser
			b.SetBytes(int64(len(in)))
			b.ReportAllocs()
			for b.Loop() {
				for end := 64 << 10; ; end += 64 << 10 {
					end = min(end, len(in))
					args, _, err := p.Next(in[:end])
					if err != nil {
						b.Fatal(err)
					}
					if len(args) > 0 {
						break
					}
				}
			}
		})
	}
}

// manyArgs returns an MSET request with n arguments of 100 bytes after the
// name.
func manyArgs(n int) string {
	arg := "$100\r\n" + strings.Repeat("v", 100) + "\r\n"
	return fmt.Sprintf("*%d\r\n$4\r\nMSET\r\n", n+1) + strings.Repeat(arg, n)
}

func mset(n int) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "*%d\r\n$4\r\nMSET\r\n", 2*n+1)
	for i := range n {
		k, v := fmt.Sprintf("key:%06d", i), fmt.Sprintf("val:%06d", i)
		fmt.Fprintf(&sb, "$%d\r\n%s\r\n$%d\r\n%s\r\n", len(k), k, len(v), v)
	}
	return sb.String()
}
