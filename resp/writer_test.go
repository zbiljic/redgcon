package resp

import (
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"testing"
)

func TestWriter(t *testing.T) {
	tests := []struct {
		name  string
		write func(w *Writer)
		resp2 string
		resp3 string
	}{
		{"string", func(w *Writer) { w.WriteString("OK") }, "+OK\r\n", ""},
		{"string empty", func(w *Writer) { w.WriteString("") }, "+\r\n", ""},
		{"string crlf", func(w *Writer) { w.WriteString("a\r\nb\nc") }, "+a  b c\r\n", ""},
		{"error", func(w *Writer) { w.WriteError("ERR bad\r\nthing") }, "-ERR bad  thing\r\n", ""},
		{
			"error long crlf", func(w *Writer) { w.WriteError("ERR a long message\r\nwith\nbreaks\r") },
			"-ERR a long message  with breaks \r\n", "",
		},
		{"string control bytes", func(w *Writer) { w.WriteString("a\tb\x00c\v") }, "+a\tb\x00c\v\r\n", ""},
		{
			"error long control bytes", func(w *Writer) { w.WriteError("ERR a long message\twith\x00nul\v") },
			"-ERR a long message\twith\x00nul\v\r\n", "",
		},
		{
			"error long control bytes and cr", func(w *Writer) { w.WriteError("ERR a long message\t\x00\r") },
			"-ERR a long message\t\x00 \r\n", "",
		},
		{"error long cr first", func(w *Writer) { w.WriteError("\rERR a long message") }, "- ERR a long message\r\n", ""},
		{"error long lf first", func(w *Writer) { w.WriteError("\nERR a long message") }, "- ERR a long message\r\n", ""},
		{"error long cr only", func(w *Writer) { w.WriteError("ERR a long message\rhere") }, "-ERR a long message here\r\n", ""},
		{"error long lf only", func(w *Writer) { w.WriteError("ERR a long message\nhere") }, "-ERR a long message here\r\n", ""},
		{"int", func(w *Writer) { w.WriteInt(42) }, ":42\r\n", ""},
		{"int negative", func(w *Writer) { w.WriteInt(-7) }, ":-7\r\n", ""},
		{"int64 min", func(w *Writer) { w.WriteInt64(math.MinInt64) }, ":-9223372036854775808\r\n", ""},
		{"uint64 small", func(w *Writer) { w.WriteUint64(7) }, ":7\r\n", ""},
		{"uint64 max int64", func(w *Writer) { w.WriteUint64(math.MaxInt64) }, ":9223372036854775807\r\n", ""},
		{
			"uint64 big", func(w *Writer) { w.WriteUint64(math.MaxUint64) },
			"$20\r\n18446744073709551615\r\n", "(18446744073709551615\r\n",
		},
		{"bulk", func(w *Writer) { w.WriteBulk([]byte("a\r\nb")) }, "$4\r\na\r\nb\r\n", ""},
		{"bulk empty", func(w *Writer) { w.WriteBulk(nil) }, "$0\r\n\r\n", ""},
		{"bulk string", func(w *Writer) { w.WriteBulkString("hello") }, "$5\r\nhello\r\n", ""},
		{"bulk long", func(w *Writer) { w.WriteBulkString("0123456789ab") }, "$12\r\n0123456789ab\r\n", ""},
		{"null", func(w *Writer) { w.WriteNull() }, "$-1\r\n", "_\r\n"},
		{"null array", func(w *Writer) { w.WriteNullArray() }, "*-1\r\n", "_\r\n"},
		{"array", func(w *Writer) { w.WriteArray(3) }, "*3\r\n", ""},
		{"array empty", func(w *Writer) { w.WriteArray(0) }, "*0\r\n", ""},
		{"array negative", func(w *Writer) { w.WriteArray(-1) }, "*-1\r\n", "_\r\n"},
		{"map", func(w *Writer) { w.WriteMap(2) }, "*4\r\n", "%2\r\n"},
		{"map negative", func(w *Writer) { w.WriteMap(-1) }, "*-1\r\n", "_\r\n"},
		{
			"map max int", func(w *Writer) { w.WriteMap(math.MaxInt) },
			"*" + strconv.FormatUint(2*uint64(math.MaxInt), 10) + "\r\n", "%" + strconv.Itoa(math.MaxInt) + "\r\n",
		},
		{"map empty", func(w *Writer) { w.WriteMap(0) }, "*0\r\n", "%0\r\n"},
		{"set", func(w *Writer) { w.WriteSet(3) }, "*3\r\n", "~3\r\n"},
		{"set empty", func(w *Writer) { w.WriteSet(0) }, "*0\r\n", "~0\r\n"},
		{"set negative", func(w *Writer) { w.WriteSet(-1) }, "*-1\r\n", "_\r\n"},
		{"push", func(w *Writer) { w.WritePush(3) }, "*3\r\n", ">3\r\n"},
		{"double", func(w *Writer) { w.WriteDouble(1.5) }, "$3\r\n1.5\r\n", ",1.5\r\n"},
		{"double integral", func(w *Writer) { w.WriteDouble(1e6) }, "$7\r\n1000000\r\n", ",1000000\r\n"},
		{"double zero", func(w *Writer) { w.WriteDouble(0) }, "$1\r\n0\r\n", ",0\r\n"},
		{"double negative", func(w *Writer) { w.WriteDouble(-0.25) }, "$5\r\n-0.25\r\n", ",-0.25\r\n"},
		{"double tiny", func(w *Writer) { w.WriteDouble(1.5e-7) }, "$7\r\n1.5e-07\r\n", ",1.5e-07\r\n"},
		{"double huge", func(w *Writer) { w.WriteDouble(1e21) }, "$5\r\n1e+21\r\n", ",1e+21\r\n"},
		{"double inf", func(w *Writer) { w.WriteDouble(math.Inf(1)) }, "$3\r\ninf\r\n", ",inf\r\n"},
		{"double -inf", func(w *Writer) { w.WriteDouble(math.Inf(-1)) }, "$4\r\n-inf\r\n", ",-inf\r\n"},
		{"double nan", func(w *Writer) { w.WriteDouble(math.NaN()) }, "$3\r\nnan\r\n", ",nan\r\n"},
		{
			"double max", func(w *Writer) { w.WriteDouble(math.MaxFloat64) },
			"$23\r\n1.7976931348623157e+308\r\n", ",1.7976931348623157e+308\r\n",
		},
		{
			"double -max", func(w *Writer) { w.WriteDouble(-math.MaxFloat64) },
			"$24\r\n-1.7976931348623157e+308\r\n", ",-1.7976931348623157e+308\r\n",
		},
		{"double negative zero", func(w *Writer) { w.WriteDouble(math.Copysign(0, -1)) }, "$2\r\n-0\r\n", ",-0\r\n"},
		{"double smallest fixed", func(w *Writer) { w.WriteDouble(1e-6) }, "$8\r\n0.000001\r\n", ",0.000001\r\n"},
		{
			"double longest", func(w *Writer) { w.WriteDouble(-1.2345678901234567e-6) },
			"$25\r\n-0.0000012345678901234567\r\n", ",-0.0000012345678901234567\r\n",
		},
		{"bool true", func(w *Writer) { w.WriteBool(true) }, ":1\r\n", "#t\r\n"},
		{"bool false", func(w *Writer) { w.WriteBool(false) }, ":0\r\n", "#f\r\n"},
		{
			"big number", func(w *Writer) { w.WriteBigNumber("12345678901234567890123") },
			"$23\r\n12345678901234567890123\r\n", "(12345678901234567890123\r\n",
		},
		{
			"verbatim", func(w *Writer) { w.WriteVerbatim("txt", []byte("Some string")) },
			"$11\r\nSome string\r\n", "=15\r\ntxt:Some string\r\n",
		},
		{
			"verbatim bad format", func(w *Writer) { w.WriteVerbatim("markdown", []byte("# hi")) },
			"$4\r\n# hi\r\n", "=8\r\ntxt:# hi\r\n",
		},
		{
			"verbatim markdown", func(w *Writer) { w.WriteVerbatim("mkd", []byte("# hi")) },
			"$4\r\n# hi\r\n", "=8\r\nmkd:# hi\r\n",
		},
		{
			"verbatim short format", func(w *Writer) { w.WriteVerbatim("md", []byte("# hi")) },
			"$4\r\n# hi\r\n", "=8\r\ntxt:# hi\r\n",
		},
		{"raw", func(w *Writer) { w.WriteRaw([]byte("+PONG\r\n")) }, "+PONG\r\n", ""},
		{
			"nested", func(w *Writer) {
				w.WriteMap(1)
				w.WriteBulkString("k")
				w.WriteSet(2)
				w.WriteInt(1)
				w.WriteNull()
			},
			"*2\r\n$1\r\nk\r\n*2\r\n:1\r\n$-1\r\n", "%1\r\n$1\r\nk\r\n~2\r\n:1\r\n_\r\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.resp3 == "" {
				tt.resp3 = tt.resp2
			}
			for _, c := range []struct {
				proto Protocol
				want  string
			}{{RESP2, tt.resp2}, {RESP3, tt.resp3}, {0, tt.resp2}, {7, tt.resp2}} {
				w := NewWriter([]byte("prefix"), c.proto)
				tt.write(w)
				if got := string(w.Bytes()); got != "prefix"+c.want {
					t.Errorf("protocol %d: got %q, want %q", c.proto, got, "prefix"+c.want)
				}
			}
		})
	}
}

// TestWriterParses checks that the replies RESP2 clients get parse back as
// the values written, using the request parser for the bulk strings.
func TestWriterParses(t *testing.T) {
	var w Writer
	args := []string{"", "a", "a\r\nb", strings.Repeat("x", 1000)}
	w.WriteArray(len(args))
	for _, a := range args {
		w.WriteBulkString(a)
	}
	var p Parser
	got, n, err := p.Next(w.Bytes())
	if err != nil || n != len(w.Bytes()) || len(got) != len(args) {
		t.Fatalf("got %q, %d, %v", got, n, err)
	}
	for i := range args {
		if string(got[i]) != args[i] {
			t.Fatalf("argument %d: got %q, want %q", i, got[i], args[i])
		}
	}
}

// TestWriterSpareCapacity writes payloads staged in the spare capacity of
// the Writer's own buffer, where the header of the reply will go.
func TestWriterSpareCapacity(t *testing.T) {
	for _, proto := range []Protocol{RESP2, RESP3} {
		w := NewWriter(make([]byte, 0, 256), proto)
		w.WriteMap(1)
		w.WriteBulkString("k")
		w.WriteBulk(append(w.Bytes()[len(w.Bytes()):], "hello"...))
		w.WriteVerbatim("txt", append(w.Bytes()[len(w.Bytes()):], "Some text"...))
		w.WriteRaw(append(w.Bytes()[len(w.Bytes()):], "+OK\r\n"...))
		want := "*2\r\n$1\r\nk\r\n$5\r\nhello\r\n$9\r\nSome text\r\n+OK\r\n"
		if proto == RESP3 {
			want = "%1\r\n$1\r\nk\r\n$5\r\nhello\r\n=13\r\ntxt:Some text\r\n+OK\r\n"
		}
		if got := string(w.Bytes()); got != want {
			t.Errorf("protocol %d: got %q, want %q", proto, got, want)
		}
	}
}

func TestWriterProtocol(t *testing.T) {
	// The values are the protocol versions clients send in HELLO.
	if RESP2 != 2 || RESP3 != 3 {
		t.Fatalf("RESP2 is %d and RESP3 is %d, want 2 and 3", RESP2, RESP3)
	}
	var w Writer
	if w.Protocol() != RESP2 {
		t.Fatalf("zero Writer protocol %d, want RESP2", w.Protocol())
	}
	w.SetProtocol(RESP3)
	w.Reset(make([]byte, 0, 8))
	if w.Protocol() != RESP3 {
		t.Fatalf("protocol after Reset %d, want RESP3", w.Protocol())
	}
	w.SetProtocol(7)
	if w.Protocol() != RESP2 {
		t.Fatalf("protocol 7 reads as %d, want RESP2", w.Protocol())
	}
}

func TestWriterNoAllocs(t *testing.T) {
	text := []byte("# Server\r\nredis_version:8.0.0\r\n")
	for _, proto := range []Protocol{RESP2, RESP3} {
		w := NewWriter(make([]byte, 0, 4096), proto)
		zeroAllocs(t, func() {
			w.Reset(w.Bytes()[:0])
			w.WriteString("OK")
			w.WriteError("ERR unknown command")
			w.WriteInt(-12345)
			w.WriteInt64(math.MaxInt64)
			w.WriteUint64(math.MaxUint64)
			w.WriteBulk(text)
			w.WriteBulkString("hello")
			w.WriteNull()
			w.WriteNullArray()
			w.WriteArray(2)
			w.WriteMap(2)
			w.WriteSet(2)
			w.WritePush(3)
			w.WriteDouble(3.14159)
			w.WriteDouble(1e300)
			w.WriteDouble(-1.2345678901234567e-6) // 25 bytes, the longest output
			w.WriteDouble(-2.2250738585072014e-308)
			w.WriteDouble(-math.MaxFloat64)
			w.WriteDouble(math.Inf(-1))
			w.WriteBool(true)
			w.WriteBigNumber("123456789012345678901234567890")
			w.WriteVerbatim("txt", text)
			w.WriteRaw(text)
		})
	}
}

func BenchmarkWriter(b *testing.B) {
	value := []byte(strings.Repeat("v", 64))
	benchmarks := []struct {
		name  string
		write func(w *Writer)
	}{
		{"string", func(w *Writer) { w.WriteString("OK") }},
		{"error", func(w *Writer) { w.WriteError("ERR unknown command 'FOO', with args beginning with: ") }},
		{"int", func(w *Writer) { w.WriteInt(5) }},
		{"int-large", func(w *Writer) { w.WriteInt64(1234567890123) }},
		{"bulk", func(w *Writer) { w.WriteBulk(value) }},
		{"null", func(w *Writer) { w.WriteNull() }},
		{"array", func(w *Writer) {
			w.WriteArray(10)
			for range 10 {
				w.WriteBulk(value)
			}
		}},
		{"map", func(w *Writer) {
			w.WriteMap(5)
			for range 5 {
				w.WriteBulkString("field")
				w.WriteInt(100)
			}
		}},
		{"double", func(w *Writer) { w.WriteDouble(3.14159) }},
		{"double-integral", func(w *Writer) { w.WriteDouble(42) }},
		{"bool", func(w *Writer) { w.WriteBool(true) }},
		{"verbatim", func(w *Writer) { w.WriteVerbatim("txt", value) }},
	}
	for _, bm := range benchmarks {
		for _, proto := range []Protocol{RESP2, RESP3} {
			name := bm.name + "/resp2"
			if proto == RESP3 {
				name = bm.name + "/resp3"
			}
			b.Run(name, func(b *testing.B) {
				w := NewWriter(make([]byte, 0, 4096), proto)
				b.ReportAllocs()
				for b.Loop() {
					w.Reset(w.Bytes()[:0])
					bm.write(w)
				}
			})
		}
	}
}

// TestWriterNumbers compares the hand-written integer formatting with
// strconv, at every power of ten and its neighbors and at random values.
func TestWriterNumbers(t *testing.T) {
	var ints []int64
	for p := int64(1); p > 0 && p <= math.MaxInt64/10; p *= 10 {
		ints = append(ints, p-1, p, p+1, -p+1, -p, -p-1, p*10-1)
	}
	ints = append(ints, 0, math.MaxInt64, math.MinInt64, math.MinInt64+1)
	r := rand.New(rand.NewPCG(1, 2))
	for range 10000 {
		ints = append(ints, int64(r.Uint64()), int64(r.Uint64()>>r.IntN(64)))
	}
	var w Writer
	for _, n := range ints {
		w.Reset(w.Bytes()[:0])
		w.WriteInt64(n)
		if want := ":" + strconv.FormatInt(n, 10) + "\r\n"; string(w.Bytes()) != want {
			t.Fatalf("WriteInt64(%d) = %q, want %q", n, w.Bytes(), want)
		}
		u := uint64(n)
		if got, want := decimalLen(u), len(strconv.FormatUint(u, 10)); got != want {
			t.Fatalf("decimalLen(%d) = %d, want %d", u, got, want)
		}
		w.Reset(w.Bytes()[:0])
		count := int(uint(n) & math.MaxInt)
		w.WriteArray(count)
		if want := "*" + strconv.Itoa(count) + "\r\n"; string(w.Bytes()) != want {
			t.Fatalf("WriteArray(%d) = %q, want %q", count, w.Bytes(), want)
		}
	}
	w.SetProtocol(RESP3)
	for _, n := range ints {
		f := float64(n >> 11) // exact: within 2^53
		var tmp [32]byte
		if got, want := string(formatDouble(&tmp, f)), strconv.FormatFloat(f, 'f', -1, 64); got != want {
			t.Fatalf("formatDouble(%v) = %q, want %q", f, got, want)
		}
	}
}
