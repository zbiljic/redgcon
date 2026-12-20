package resp

import (
	"math"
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
		{"set", func(w *Writer) { w.WriteSet(3) }, "*3\r\n", "~3\r\n"},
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
			}{{RESP2, tt.resp2}, {RESP3, tt.resp3}, {0, tt.resp2}} {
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

func TestWriterProtocol(t *testing.T) {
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
