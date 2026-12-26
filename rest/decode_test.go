package rest

import (
	"reflect"
	"strings"
	"testing"
)

func TestDecode(t *testing.T) {
	one := func(args ...string) [][]string { return [][]string{args} }
	tests := []struct {
		name     string
		body     string
		pipeline bool
		want     [][]string
		err      error
	}{
		{name: "strings", body: `["SET","k","v"]`, want: one("SET", "k", "v")},
		{name: "white space", body: " [ \"GET\" ,\n\t\"k\" ] \r\n", want: one("GET", "k")},
		{name: "number", body: `["SET","k",1.50,1e3,-0,100]`, want: one("SET", "k", "1.50", "1e3", "-0", "100")},
		{name: "huge number", body: `["SET","k",123456789012345678901234567890,1e999]`, want: one("SET", "k", "123456789012345678901234567890", "1e999")},
		{name: "booleans", body: `["SET",true,false]`, want: one("SET", "true", "false")},
		{name: "escapes", body: `["SET","\u00e9\n\"\\\/","\ud83d\ude00","\u0000"]`, want: one("SET", "é\n\"\\/", "😀", "\x00")},
		{name: "utf-8", body: `["SET","é😀"]`, want: one("SET", "é😀")},
		{name: "empty string", body: `["SET","",""]`, want: one("SET", "", "")},
		{name: "pipeline", pipeline: true, body: `[["GET","a"],["SET","b",2]]`, want: [][]string{{"GET", "a"}, {"SET", "b", "2"}}},
		{name: "pipeline at the limit", pipeline: true, body: `[["a"],["b"],["c"]]`, want: [][]string{{"a"}, {"b"}, {"c"}}},

		{name: "empty body", body: ``, err: errInvalidBody},
		{name: "blank body", body: ` `, err: errInvalidBody},
		{name: "empty command", body: `[]`, err: errEmptyCommand},
		{name: "not an array", body: `"GET"`, err: errInvalidBody},
		{name: "object", body: `{"GET":"k"}`, err: errInvalidBody},
		{name: "null", body: `null`, err: errInvalidBody},
		{name: "null argument", body: `["SET","k",null]`, err: errInvalidBody},
		{name: "array argument", body: `["SET","k",["v"]]`, err: errInvalidBody},
		{name: "object argument", body: `["SET","k",{"a":1}]`, err: errInvalidBody},
		{name: "deep argument", body: `["SET",` + strings.Repeat("[", 100_000), err: errInvalidBody},
		{name: "pipeline to the root", body: `[["GET","k"]]`, err: errInvalidBody},
		{name: "trailing value", body: `["GET","k"] ["GET","k"]`, err: errInvalidBody},
		{name: "trailing byte", body: `["GET","k"]x`, err: errInvalidBody},
		{name: "trailing bracket", body: `["GET","k"]]`, err: errInvalidBody},
		{name: "trailing comma", body: `["GET","k",]`, err: errInvalidBody},
		{name: "missing comma", body: `["GET" "k"]`, err: errInvalidBody},
		{name: "colon", body: `["GET":"k"]`, err: errInvalidBody},
		{name: "unclosed array", body: `["GET","k"`, err: errInvalidBody},
		{name: "unclosed string", body: `["GET","k`, err: errInvalidBody},
		{name: "bad number", body: `["GET",01]`, err: errInvalidBody},
		{name: "bad literal", body: `["GET",tru]`, err: errInvalidBody},
		{name: "invalid utf-8", body: "[\"GET\",\"\xff\"]", err: errInvalidBody},
		{name: "unpaired surrogate", body: `["GET","\ud83d"]`, err: errInvalidBody},
		{name: "control character", body: "[\"GET\",\"\n\"]", err: errInvalidBody},

		{name: "empty pipeline", pipeline: true, body: `[]`, err: errEmptyPipeline},
		{name: "empty pipeline body", pipeline: true, body: ``, err: errInvalidBody},
		{name: "command to the pipeline", pipeline: true, body: `["GET","k"]`, err: errInvalidBody},
		{name: "empty command in a pipeline", pipeline: true, body: `[["GET","k"],[]]`, err: errEmptyCommand},
		{name: "bad command in a pipeline", pipeline: true, body: `[["GET","k"],["GET",null]]`, err: errInvalidBody},
		{name: "null in a pipeline", pipeline: true, body: `[["GET","k"],null]`, err: errInvalidBody},
		{name: "pipeline trailing comma", pipeline: true, body: `[["GET","k"],]`, err: errInvalidBody},
		{name: "pipeline trailing value", pipeline: true, body: `[["GET","k"]]1`, err: errInvalidBody},
		{name: "unclosed pipeline", pipeline: true, body: `[["GET","k"]`, err: errInvalidBody},
		{name: "unclosed pipeline at the limit", pipeline: true, body: `[["a"],["b"],["c"]`, err: errInvalidBody},
		{name: "pipeline over the limit", pipeline: true, body: `[["a"],["b"],["c"],["d"]]`, err: errTooManyCommands},
	}
	// One value for all cases, so that each one finds what the last one left.
	var c commands
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			body := []byte(tt.body)
			err := c.decode(body, tt.pipeline, 3)
			if err != tt.err {
				t.Fatalf("error %v, want %v", err, tt.err)
			}
			if string(body) != tt.body {
				t.Errorf("the body was changed to %q", body)
			}
			if err != nil {
				return
			}
			clear(body) // the arguments must not be part of it
			var got [][]string
			for i := range c.len() {
				var args []string
				for _, a := range c.at(i) {
					if cap(a) != len(a) {
						t.Errorf("argument %q has capacity %d", a, cap(a))
					}
					args = append(args, string(a))
				}
				got = append(got, args)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

// TestDecodeRelease checks that a large request's buffers aren't kept, and
// that an ordinary one's are.
func TestDecodeRelease(t *testing.T) {
	var c commands
	if err := c.decode([]byte(`["GET","k"]`), false, 1); err != nil {
		t.Fatal(err)
	}
	args := c.args
	c.release()
	if cap(c.buf) == 0 || cap(c.args) == 0 || cap(c.ends) == 0 {
		t.Error("the buffers of a small request were dropped")
	}
	if args[0] != nil || args[1] != nil {
		t.Error("the arguments were kept")
	}

	body := `[["GET","` + strings.Repeat("x", maxKeptBytes) + `"]` + strings.Repeat(`,["GET"]`, maxKeptItems) + `]`
	if err := c.decode([]byte(body), true, 2*maxKeptItems); err != nil {
		t.Fatal(err)
	}
	c.release()
	if c.buf != nil || c.args != nil || c.ends != nil {
		t.Errorf("kept buffers of %d bytes, %d arguments and %d commands", cap(c.buf), cap(c.args), cap(c.ends))
	}
}
