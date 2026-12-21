package redgcon

import (
	"math"
	"testing"

	"github.com/zbiljic/redgcon/resp"
)

// TestConnWrite checks that each reply method of Conn writes what the
// resp.Writer method of the same name does, in both protocols.
func TestConnWrite(t *testing.T) {
	tests := []struct {
		name string
		conn func(c *Conn)
		w    func(w *resp.Writer)
	}{
		{"raw", func(c *Conn) { c.WriteRaw([]byte("+raw\r\n")) }, func(w *resp.Writer) { w.WriteRaw([]byte("+raw\r\n")) }},
		{"string", func(c *Conn) { c.WriteString("OK") }, func(w *resp.Writer) { w.WriteString("OK") }},
		{"error", func(c *Conn) { c.WriteError("ERR x") }, func(w *resp.Writer) { w.WriteError("ERR x") }},
		{"int", func(c *Conn) { c.WriteInt(-3) }, func(w *resp.Writer) { w.WriteInt(-3) }},
		{"int64", func(c *Conn) { c.WriteInt64(math.MinInt64) }, func(w *resp.Writer) { w.WriteInt64(math.MinInt64) }},
		{"uint64", func(c *Conn) { c.WriteUint64(math.MaxUint64) }, func(w *resp.Writer) { w.WriteUint64(math.MaxUint64) }},
		{"bulk", func(c *Conn) { c.WriteBulk([]byte("b")) }, func(w *resp.Writer) { w.WriteBulk([]byte("b")) }},
		{"bulk string", func(c *Conn) { c.WriteBulkString("s") }, func(w *resp.Writer) { w.WriteBulkString("s") }},
		{"null", func(c *Conn) { c.WriteNull() }, func(w *resp.Writer) { w.WriteNull() }},
		{"null array", func(c *Conn) { c.WriteNullArray() }, func(w *resp.Writer) { w.WriteNullArray() }},
		{"array", func(c *Conn) { c.WriteArray(2) }, func(w *resp.Writer) { w.WriteArray(2) }},
		{"map", func(c *Conn) { c.WriteMap(2) }, func(w *resp.Writer) { w.WriteMap(2) }},
		{"set", func(c *Conn) { c.WriteSet(2) }, func(w *resp.Writer) { w.WriteSet(2) }},
		{"push", func(c *Conn) { c.WritePush(2) }, func(w *resp.Writer) { w.WritePush(2) }},
		{"double", func(c *Conn) { c.WriteDouble(1.5) }, func(w *resp.Writer) { w.WriteDouble(1.5) }},
		{"bool", func(c *Conn) { c.WriteBool(true) }, func(w *resp.Writer) { w.WriteBool(true) }},
		{"big number", func(c *Conn) { c.WriteBigNumber("1" + "0000000000000000000000") }, func(w *resp.Writer) {
			w.WriteBigNumber("1" + "0000000000000000000000")
		}},
		{"verbatim", func(c *Conn) { c.WriteVerbatim("txt", []byte("hi")) }, func(w *resp.Writer) {
			w.WriteVerbatim("txt", []byte("hi"))
		}},
	}
	for _, tt := range tests {
		for _, p := range []resp.Protocol{resp.RESP2, resp.RESP3} {
			var c Conn
			c.SetProtocol(p)
			var w resp.Writer
			w.SetProtocol(p)
			tt.conn(&c)
			tt.w(&w)
			if got, want := string(c.w.Bytes()), string(w.Bytes()); got == "" || got != want {
				t.Errorf("%s, protocol %v: wrote %q, want %q", tt.name, p, got, want)
			}
		}
	}
}
