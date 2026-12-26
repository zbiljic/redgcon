package rest

import (
	"encoding/json/jsontext"
	"strings"
	"testing"
)

func TestAppendReply(t *testing.T) {
	nested := func(n int) string { return strings.Repeat("*1\r\n", n) + ":1\r\n" }
	tests := []struct {
		name  string
		reply string
		want  string // "" means that the reply is invalid
		b64   string // with base64; "" means the same as want
	}{
		{"OK", "+OK\r\n", `{"result":"OK"}`, ""},
		{"simple string", "+PONG\r\n", `{"result":"PONG"}`, `{"result":"UE9ORw=="}`},
		{"empty simple string", "+\r\n", `{"result":""}`, ""},
		{"error", "-ERR \"bad\"\r\n", `{"error":"ERR \"bad\""}`, ""},
		{"integer", ":42\r\n", `{"result":42}`, ""},
		{"negative integer", ":-7\r\n", `{"result":-7}`, ""},
		{"signed integer", ":+7\r\n", `{"result":7}`, ""},
		{"leading zero", ":007\r\n", `{"result":7}`, ""},
		{"past 2^53", ":9007199254740993\r\n", `{"result":9007199254740993}`, ""},
		{"largest integer", ":9223372036854775807\r\n", `{"result":9223372036854775807}`, ""},
		{"smallest integer", ":-9223372036854775808\r\n", `{"result":-9223372036854775808}`, ""},
		{"bulk string", "$5\r\na\r\nbc\r\n", `{"result":"a\r\nbc"}`, `{"result":"YQ0KYmM="}`},
		{"empty bulk string", "$0\r\n\r\n", `{"result":""}`, ""},
		{"OK as a value", "$2\r\nOK\r\n", `{"result":"OK"}`, `{"result":"T0s="}`},
		{"invalid UTF-8", "$1\r\n\xff\r\n", `{"result":"` + "\ufffd" + `"}`, `{"result":"/w=="}`},
		{"null", "$-1\r\n", `{"result":null}`, ""},
		{"null array", "*-1\r\n", `{"result":null}`, ""},
		{"empty array", "*0\r\n", `{"result":[]}`, ""},
		{"array", "*4\r\n:1\r\n$1\r\na\r\n$-1\r\n+OK\r\n", `{"result":[1,"a",null,"OK"]}`, `{"result":[1,"YQ==",null,"T0s="]}`},
		{"nested array", "*2\r\n*1\r\n:1\r\n*2\r\n*0\r\n*-1\r\n", `{"result":[[1],[[],null]]}`, ""},
		{"error in an array", "*2\r\n-ERR no\r\n:1\r\n", `{"result":["ERR no",1]}`, `{"result":["RVJSIG5v",1]}`},
		{"32 levels", nested(32), `{"result":` + strings.Repeat("[", 32) + "1" + strings.Repeat("]", 32) + `}`, ""},

		{"33 levels", nested(33), "", ""},
		{"empty", "", "", ""},
		{"only a type", "+", "", ""},
		{"no line end", "+OK", "", ""},
		{"only a carriage return", "+OK\r", "", ""},
		{"carriage return in a line", "+a\rb\r\n", "", ""},
		{"line feed in a line", "+a\nb\r\n", "", ""},
		{"line feed in an error", "-ERR a\nb\r\n", "", ""},
		{"line feed in an array", "*1\r\n+a\nb\r\n", "", ""},
		{"error without a line end", "-ERR", "", ""},
		{"two values", ":1\r\n:2\r\n", "", ""},
		{"value after OK", "+OK\r\n:2\r\n", "", ""},
		{"value after an error", "-ERR\r\n:2\r\n", "", ""},
		{"empty integer", ":\r\n", "", ""},
		{"only a sign", ":-\r\n", "", ""},
		{"bad integer", ":1x\r\n", "", ""},
		{"integer too large", ":9223372036854775808\r\n", "", ""},
		{"integer too small", ":-9223372036854775809\r\n", "", ""},
		{"integer far too large", ":99999999999999999999999\r\n", "", ""},
		{"truncated bulk string", "$5\r\nabc\r\n", "", ""},
		{"bulk string without a line end", "$3\r\nabc", "", ""},
		{"bulk string with a wrong end", "$3\r\nabcd\r\n", "", ""},
		{"negative length", "$-2\r\n", "", ""},
		{"largest length", "$9223372036854775807\r\n\r\n", "", ""},
		{"truncated array", "*2\r\n:1\r\n", "", ""},
		{"negative array length", "*-2\r\n", "", ""},
		{"huge array length", "*9223372036854775807\r\n:1\r\n", "", ""},
		{"RESP3 null", "_\r\n", "", ""},
		{"RESP3 boolean", "#t\r\n", "", ""},
		{"RESP3 map", "%1\r\n+a\r\n:1\r\n", "", ""},
		{"RESP3 type in an array", "*1\r\n,1.5\r\n", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, b64 := range []bool{false, true} {
				want := tt.want
				if b64 && tt.b64 != "" {
					want = tt.b64
				}
				out, isErr, ok := appendReply([]byte("kept"), []byte(tt.reply), b64)
				got, found := strings.CutPrefix(string(out), "kept")
				if !found {
					t.Fatalf("base64 %v: dst was not kept: %q", b64, out)
				}
				if got != want || ok != (want != "") {
					t.Errorf("base64 %v: got %q, %v; want %q", b64, got, ok, want)
				}
				if wantErr := strings.HasPrefix(want, `{"error"`); isErr != wantErr {
					t.Errorf("base64 %v: error %v, want %v", b64, isErr, wantErr)
				}
				if ok && !jsontext.Value(got).IsValid() {
					t.Errorf("base64 %v: invalid JSON: %s", b64, got)
				}
			}
		})
	}
}
