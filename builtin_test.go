package redgcon

import (
	"strings"
	"testing"

	"github.com/zbiljic/redgcon/resp"
)

// getInfo is GET's entry in COMMAND INFO from testCommands. set is the
// header of a set: "*" in RESP2 and "~" in RESP3.
func getInfo(set string) string {
	return "*10\r\n" + bulk("get") + ":2\r\n" + set + "2\r\n+readonly\r\n+fast\r\n" +
		":1\r\n:1\r\n:1\r\n" + set + "0\r\n" + set + "0\r\n*0\r\n*0\r\n"
}

// msetSumInfo is the reply to COMMAND INFO MSET SUM from testCommands.
func msetSumInfo(set string) string {
	return "*2\r\n*10\r\n" + bulk("mset") + ":-3\r\n" + set + "2\r\n+write\r\n+denyoom\r\n:1\r\n:-1\r\n:2\r\n" +
		set + "0\r\n" + set + "0\r\n*0\r\n*0\r\n" +
		"*10\r\n" + bulk("sum") + ":-1\r\n" + set + "0\r\n:0\r\n:0\r\n:0\r\n" + set + "0\r\n" + set + "0\r\n*0\r\n*0\r\n"
}

func TestCommand(t *testing.T) {
	cmds := testCommands(t)
	help := call(cmds, resp.RESP2, "COMMAND", "HELP")
	tests := []struct {
		args  []string
		want  string // the reply in RESP2
		resp3 string // the reply in RESP3, if different
	}{
		{[]string{"COMMAND", "COUNT"}, ":5\r\n", ""},
		{
			[]string{"command", "list"},
			"*5\r\n" + bulk("command") + bulk("get") + bulk("hello") + bulk("mset") + bulk("sum"), "",
		},
		{[]string{"COMMAND", "INFO", "get"}, "*1\r\n" + getInfo("*"), "*1\r\n" + getInfo("~")},
		{[]string{"COMMAND", "INFO", "GET", "nope"}, "*2\r\n" + getInfo("*") + "$-1\r\n", "*2\r\n" + getInfo("~") + "_\r\n"},
		{[]string{"COMMAND", "INFO", "mset", "sum"}, msetSumInfo("*"), msetSumInfo("~")},
		{
			[]string{"COMMAND", "DOCS", "get", "nope", "mset"},
			"*4\r\n" + bulk("get") + "*8\r\n" +
				bulk("summary") + bulk("Returns the string value of a key.") + bulk("since") + bulk("1.0.0") +
				bulk("group") + bulk("string") + bulk("complexity") + bulk("O(1)") +
				bulk("mset") + "*0\r\n",
			"%2\r\n" + bulk("get") + "%4\r\n" +
				bulk("summary") + bulk("Returns the string value of a key.") + bulk("since") + bulk("1.0.0") +
				bulk("group") + bulk("string") + bulk("complexity") + bulk("O(1)") +
				bulk("mset") + "%0\r\n",
		},
		{[]string{"COMMAND", "DOCS", "nope"}, "*0\r\n", "%0\r\n"},
		{[]string{"COMMAND", "GETKEYS", "GET", "k"}, "*1\r\n" + bulk("k"), ""},
		{
			[]string{"COMMAND", "GETKEYS", "MSET", "a", "1", "b", "2"},
			"*2\r\n" + bulk("a") + bulk("b"), "",
		},
		{[]string{"COMMAND", "GETKEYS", "nope", "k"}, "-ERR Invalid command specified\r\n", ""},
		{[]string{"COMMAND", "GETKEYS", "GET"}, "-ERR Invalid number of arguments specified for command\r\n", ""},
		{[]string{"COMMAND", "GETKEYS", "SUM", "1"}, "-ERR The command has no key arguments\r\n", ""},
		{[]string{"COMMAND", "GETKEYS"}, "-ERR wrong number of arguments for 'command|getkeys' command\r\n", ""},
		{[]string{"COMMAND", "COUNT", "x"}, "-ERR wrong number of arguments for 'command|count' command\r\n", ""},
		{[]string{"COMMAND", "List", "x"}, "-ERR wrong number of arguments for 'command|list' command\r\n", ""},
		{[]string{"COMMAND", "HELP", "x"}, "-ERR wrong number of arguments for 'command|help' command\r\n", ""},
		{[]string{"COMMAND", "NOPE"}, "-ERR unknown subcommand 'NOPE'. Try COMMAND HELP.\r\n", ""},
		{[]string{"COMMAND", "COUNTS"}, "-ERR unknown subcommand 'COUNTS'. Try COMMAND HELP.\r\n", ""},
	}
	for _, tt := range tests {
		if got := call(cmds, resp.RESP2, tt.args...); got != tt.want {
			t.Errorf("%q: got %q, want %q", tt.args, got, tt.want)
		}
		want3 := tt.resp3
		if want3 == "" {
			want3 = tt.want
		}
		if got := call(cmds, resp.RESP3, tt.args...); got != want3 {
			t.Errorf("%q in RESP3: got %q, want %q", tt.args, got, want3)
		}
	}

	if !strings.HasPrefix(help, "*15\r\n+COMMAND <subcommand>") {
		t.Errorf("COMMAND HELP: %q", help)
	}
	// COMMAND and COMMAND INFO with no names list every command, in order.
	all := call(cmds, resp.RESP2, "COMMAND")
	if got := call(cmds, resp.RESP2, "COMMAND", "INFO"); got != all {
		t.Errorf("COMMAND INFO %q, COMMAND %q", got, all)
	}
	if !strings.HasPrefix(all, "*5\r\n*10\r\n"+bulk("command")) || !strings.Contains(all, getInfo("*")+"*10\r\n"+bulk("hello")) {
		t.Errorf("COMMAND: %q", all)
	}
	docs := call(cmds, resp.RESP3, "COMMAND", "DOCS")
	if !strings.HasPrefix(docs, "%5\r\n"+bulk("command")+"%4\r\n") {
		t.Errorf("COMMAND DOCS: %q", docs)
	}
}

// helloReply is HELLO's reply for a connection with ID 7. head is the
// header of the map: "*14" in RESP2 and "%7" in RESP3.
func helloReply(head string, proto int) string {
	return head + "\r\n" + bulk("server") + bulk("redgcon") + bulk("version") + bulk("7.4.0") +
		bulk("proto") + ":" + string(rune('0'+proto)) + "\r\n" + bulk("id") + ":7\r\n" +
		bulk("mode") + bulk("standalone") + bulk("role") + bulk("master") + bulk("modules") + "*0\r\n"
}

const notInteger = "-ERR Protocol version is not an integer or out of range\r\n"

func TestHello(t *testing.T) {
	cmds := NewCommands()
	tests := []struct {
		args  []string
		want  string
		proto resp.Protocol // after the call, which starts in RESP2
		name  string        // after the call, which starts with "before"
	}{
		{[]string{"HELLO"}, helloReply("*14", 2), resp.RESP2, "before"},
		{[]string{"hello", "2"}, helloReply("*14", 2), resp.RESP2, "before"},
		{[]string{"HELLO", "3"}, helloReply("%7", 3), resp.RESP3, "before"},
		{[]string{"HELLO", "3", "setname", "app"}, helloReply("%7", 3), resp.RESP3, "app"},
		{[]string{"HELLO", "3", "AUTH", "default", "any"}, helloReply("%7", 3), resp.RESP3, "before"},
		{
			[]string{"HELLO", "3", "AUTH", "default", "pw", "SETNAME", "app"},
			helloReply("%7", 3), resp.RESP3, "app",
		},
		{[]string{"HELLO", "4"}, "-NOPROTO unsupported protocol version\r\n", resp.RESP2, "before"},
		{[]string{"HELLO", "1"}, "-NOPROTO unsupported protocol version\r\n", resp.RESP2, "before"},
		{[]string{"HELLO", "0"}, "-NOPROTO unsupported protocol version\r\n", resp.RESP2, "before"},
		{[]string{"HELLO", "-1"}, "-NOPROTO unsupported protocol version\r\n", resp.RESP2, "before"},
		{[]string{"HELLO", "9223372036854775807"}, "-NOPROTO unsupported protocol version\r\n", resp.RESP2, "before"},
		{[]string{"HELLO", "-9223372036854775808"}, "-NOPROTO unsupported protocol version\r\n", resp.RESP2, "before"},
		{[]string{"HELLO", "9223372036854775808"}, notInteger, resp.RESP2, "before"},
		{[]string{"HELLO", "-9223372036854775809"}, notInteger, resp.RESP2, "before"},
		{[]string{"HELLO", "03"}, notInteger, resp.RESP2, "before"},
		{[]string{"HELLO", "-0"}, notInteger, resp.RESP2, "before"},
		{[]string{"HELLO", "+3"}, notInteger, resp.RESP2, "before"},
		{[]string{"HELLO", "-"}, notInteger, resp.RESP2, "before"},
		{[]string{"HELLO", ""}, notInteger, resp.RESP2, "before"},
		{[]string{"HELLO", "3x"}, notInteger, resp.RESP2, "before"},
		{
			[]string{"HELLO", "three"},
			"-ERR Protocol version is not an integer or out of range\r\n", resp.RESP2, "before",
		},
		{
			[]string{"HELLO", "3", "AUTH", "Default", "pw"},
			"-WRONGPASS invalid username-password pair or user is disabled.\r\n", resp.RESP2, "before",
		},
		{
			// A failed option changes nothing, not even the name set before it.
			[]string{"HELLO", "3", "SETNAME", "app", "AUTH", "bob", "pw"},
			"-WRONGPASS invalid username-password pair or user is disabled.\r\n", resp.RESP2, "before",
		},
		{
			[]string{"HELLO", "3", "AUTH", "default"},
			"-ERR Syntax error in HELLO option 'AUTH'\r\n", resp.RESP2, "before",
		},
		{
			[]string{"HELLO", "3", "SETNAME"},
			"-ERR Syntax error in HELLO option 'SETNAME'\r\n", resp.RESP2, "before",
		},
		{
			[]string{"HELLO", "3", "SETNAME", "a b"},
			"-ERR Client names cannot contain spaces, newlines or special characters.\r\n", resp.RESP2, "before",
		},
		{
			[]string{"HELLO", "3", "NOPE"},
			"-ERR Syntax error in HELLO option 'NOPE'\r\n", resp.RESP2, "before",
		},
	}
	for _, tt := range tests {
		c := Conn{id: 7, name: "before"}
		if got := callOn(cmds, &c, tt.args...); got != tt.want {
			t.Errorf("%q: got %q, want %q", tt.args, got, tt.want)
		}
		if c.Protocol() != tt.proto || c.Name() != tt.name {
			t.Errorf("%q: protocol %v, name %q; want %v, %q", tt.args, c.Protocol(), c.Name(), tt.proto, tt.name)
		}
	}

	// HELLO with no version keeps the protocol the connection is in.
	var c Conn
	c.SetProtocol(resp.RESP3)
	c.id = 7
	if got := callOn(cmds, &c, "HELLO"); got != helloReply("%7", 3) {
		t.Errorf("HELLO in RESP3: %q", got)
	}

	cmds.Server, cmds.Version = "kv", "1.2.3"
	if got := call(cmds, resp.RESP2, "HELLO"); !strings.Contains(got, bulk("kv")+bulk("version")+bulk("1.2.3")) {
		t.Errorf("HELLO with Server and Version set: %q", got)
	}
}
