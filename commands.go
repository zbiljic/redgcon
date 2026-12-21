package redgcon

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Command describes a command for a [Commands] table: its name, how many
// arguments it takes, which of them are keys, its documentation and the
// handler that runs it. The table answers COMMAND from these fields.
type Command struct {
	// Name is the command's name. Lookups ignore case, and COMMAND reports
	// the name in lower case. It is 1 to 64 printable ASCII characters,
	// with no spaces.
	Name string

	// Arity is the number of arguments, counting the name, as Redis counts
	// it: N means exactly N, and -N means N or more. The table replies with
	// an error to a call with a different number and doesn't run the
	// handler. It is never 0.
	Arity int

	// Flags describe the command, for COMMAND INFO.
	Flags Flags

	// FirstKey, LastKey and KeyStep say which arguments are keys, as in
	// COMMAND INFO: those at FirstKey, FirstKey+KeyStep and so on up to
	// LastKey, counting the name as 0. A negative LastKey counts from the
	// end, so -1 is the last argument. All three are 0 for a command
	// without keys.
	FirstKey, LastKey, KeyStep int

	// Keys, if set, finds the keys of a command whose keys aren't at fixed
	// positions, such as one that takes a count of keys: it appends the
	// positions of the keys in args to pos and returns it. It takes the
	// place of FirstKey, LastKey and KeyStep in locking keys and in
	// COMMAND GETKEYS, and COMMAND INFO adds the movablekeys flag. Those
	// fields still describe the keys COMMAND INFO reports.
	Keys func(args [][]byte, pos []int) []int

	// AllKeys says that the command may use every key in the database,
	// as KEYS and FLUSHDB do, so the table locks them all while it runs.
	AllKeys bool

	// Summary, Since, Group and Complexity document the command for
	// COMMAND DOCS, which leaves out the empty ones. Group is the family it
	// belongs to, such as "string" or "generic".
	Summary, Since, Group, Complexity string

	// Handler runs the command. It is called only with an argument count
	// that Arity allows, and with the keys the command declares, through
	// FirstKey, LastKey and KeyStep, Keys or AllKeys, locked in the
	// connection's [Conn.DB].
	Handler Handler
}

// Flags describe a command, as the flags in COMMAND INFO do.
type Flags uint32

// The command flags, named as in Redis.
const (
	FlagWrite    Flags = 1 << iota // write: may change data
	FlagReadOnly                   // readonly: only reads data
	FlagDenyOOM                    // denyoom: may use more memory, so is refused when memory is full
	FlagAdmin                      // admin: an administrative command
	FlagPubSub                     // pubsub: a publish/subscribe command
	FlagNoScript                   // noscript: not allowed in scripts
	FlagBlocking                   // blocking: may block the client
	FlagLoading                    // loading: allowed while the database loads
	FlagStale                      // stale: allowed while a replica has stale data
	FlagFast                       // fast: runs in constant or logarithmic time
	FlagNoAuth                     // no_auth: allowed before the client authenticates
)

// flagNames holds the name of each flag, in the order of their bits.
var flagNames = [...]string{
	"write", "readonly", "denyoom", "admin", "pubsub", "noscript",
	"blocking", "loading", "stale", "fast", "no_auth",
}

// maxNameLen is the longest command name a table accepts. It lets Serve
// fold a name to lower case in a buffer on the stack.
const maxNameLen = 64

// Commands is a table of commands. Its [Commands.Serve] method is a
// [Handler] that looks up each request's command, checks its argument
// count and runs it. The table answers COMMAND and HELLO itself.
//
// Add the commands before serving: Add must not run at the same time as
// Serve.
type Commands struct {
	// Server and Version are the server's name and version that HELLO
	// reports.
	Server, Version string

	byName  map[string]*entry
	sorted  []*entry // by name, for COMMAND's listings
	longest int      // the longest name, which bounds lookups
}

// entry is a command in a table, with the reply to a wrong number of
// arguments made once, so that sending it doesn't allocate.
type entry struct {
	Command
	arityErr string
	hasKeys  bool // the command declares keys, which the table locks
}

// DefaultCommands is the table [Register] adds to, and the one a [Server]
// with no Handler serves. Packages of commands register theirs in it when
// they are imported, so an application can choose them with imports:
//
//	import _ "example.com/rediscommands/strings"
var DefaultCommands = NewCommands()

// NewCommands returns a table that holds only the built-in COMMAND and
// HELLO. HELLO reports the server as "redgcon" with version "7.4.0", the
// Redis version whose replies the built-in commands follow.
func NewCommands() *Commands {
	t := &Commands{Server: "redgcon", Version: "7.4.0"}
	t.init()
	return t
}

func (t *Commands) init() {
	t.byName = make(map[string]*entry)
	for _, cmd := range t.builtins() {
		t.insert(cmd)
	}
}

// Register adds commands to [DefaultCommands]. It is meant for the init
// functions of packages of commands, which have no way to return an error,
// so it panics if [Commands.Add] would return one: when a command is
// invalid or its name is taken. Use Add for a table of your own.
func Register(cmds ...Command) {
	mustAdd(DefaultCommands, cmds)
}

func mustAdd(t *Commands, cmds []Command) {
	if err := t.Add(cmds...); err != nil {
		panic(err)
	}
}

// Add adds commands to the table. It adds none of them and returns an
// error if one is invalid or its name is already in the table.
func (t *Commands) Add(cmds ...Command) error {
	if t.byName == nil {
		t.init()
	}
	seen := make(map[string]bool, len(cmds))
	for _, cmd := range cmds {
		if err := validate(cmd); err != nil {
			return fmt.Errorf("redgcon: command %q: %w", cmd.Name, err)
		}
		name := strings.ToLower(cmd.Name)
		if t.byName[name] != nil || seen[name] {
			return fmt.Errorf("redgcon: command %q: already added", cmd.Name)
		}
		seen[name] = true
	}
	for _, cmd := range cmds {
		t.insert(cmd)
	}
	return nil
}

func (t *Commands) insert(cmd Command) {
	cmd.Name = strings.ToLower(cmd.Name)
	e := &entry{
		Command:  cmd,
		arityErr: "ERR wrong number of arguments for '" + cmd.Name + "' command",
		hasKeys:  cmd.FirstKey > 0 || cmd.Keys != nil || cmd.AllKeys,
	}
	t.byName[cmd.Name] = e
	i, _ := slices.BinarySearchFunc(t.sorted, cmd.Name, func(e *entry, name string) int {
		return strings.Compare(e.Name, name)
	})
	t.sorted = slices.Insert(t.sorted, i, e)
	t.longest = max(t.longest, len(cmd.Name))
}

func validate(cmd Command) error {
	if cmd.Name == "" || len(cmd.Name) > maxNameLen {
		return fmt.Errorf("name must be 1 to %d characters", maxNameLen)
	}
	for i := range len(cmd.Name) {
		if c := cmd.Name[i]; c <= ' ' || c > '~' {
			return errors.New("name must be printable ASCII without spaces")
		}
	}
	if cmd.Arity == 0 {
		return errors.New("arity is 0")
	}
	if cmd.Handler == nil {
		return errors.New("no handler")
	}
	if cmd.Flags >= 1<<len(flagNames) {
		return errors.New("unknown flags")
	}
	switch {
	case cmd.FirstKey < 0:
		return errors.New("negative first key")
	case cmd.FirstKey == 0 && (cmd.LastKey != 0 || cmd.KeyStep != 0):
		return errors.New("last key or key step without a first key")
	case cmd.FirstKey > 0 && cmd.KeyStep < 1:
		return errors.New("key step must be 1 or more")
	case cmd.FirstKey > 0 && cmd.LastKey == 0:
		return errors.New("first key without a last key")
	case cmd.LastKey > 0 && cmd.LastKey < cmd.FirstKey:
		return errors.New("last key before the first")
	case cmd.Arity > 0 && max(cmd.FirstKey, cmd.LastKey) >= cmd.Arity:
		return errors.New("key position past the arguments")
	}
	return nil
}

// Serve runs the command that args names, after checking that the table
// has it and that Arity allows the number of arguments; otherwise it
// replies with an error, as Redis does. While the command runs, the keys it
// declares are locked in the connection's database, if the connection has
// a keyspace. The locks are released even if the handler panics.
//
//noalloc:root
func (t *Commands) Serve(conn *Conn, args [][]byte) {
	if len(args) == 0 {
		conn.WriteError("ERR empty command")
		return
	}
	e := t.lookup(args[0])
	if e == nil {
		conn.WriteError(unknownCommand(args)) //noalloc:exempt cold: an unknown command is a client error
		return
	}
	if !e.arityOK(len(args)) {
		conn.WriteError(e.arityErr)
		return
	}
	if conn.ks == nil {
		// Each command's handler is checked on its own, if it is a root.
		e.Handler(conn, args)
		return
	}
	// A command that declares no keys still sees the selected database.
	db := &conn.db
	db.Begin(conn.ks, conn.dbIndex)
	if !e.hasKeys {
		e.Handler(conn, args)
		return
	}
	switch {
	case e.AllKeys:
		db.DeclareAll()
	case e.Keys != nil:
		conn.keyPos = e.Keys(args, conn.keyPos[:0]) //noalloc:exempt growth: the positions are kept for the next command
		for _, i := range conn.keyPos {
			if 0 < i && i < len(args) {
				db.Declare(args[i])
			}
		}
	default:
		first, last, step := e.keys(len(args))
		for i := first; i <= last; i += step {
			db.Declare(args[i])
		}
	}
	db.Lock()
	// Unlock must run only after Lock: unlocking a shard that isn't locked
	// is a fatal error, which nothing recovers.
	defer db.Unlock()
	e.Handler(conn, args)
}

// lookup returns the command named name, in any case, or nil.
func (t *Commands) lookup(name []byte) *entry {
	if len(name) > t.longest {
		return nil
	}
	var buf [maxNameLen]byte
	lower := buf[:len(name)]
	for i, c := range name {
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		lower[i] = c
	}
	// The conversion in the index expression doesn't allocate.
	return t.byName[string(lower)]
}

func (e *entry) arityOK(n int) bool {
	if e.Arity > 0 {
		return n == e.Arity
	}
	return n >= -e.Arity
}

// keys returns the positions of the keys in a call with n arguments, as
// the arguments from first to last, every step; none if first is 0.
func (e *entry) keys(n int) (first, last, step int) {
	first, last, step = e.FirstKey, e.LastKey, e.KeyStep
	if first == 0 {
		return 0, -1, 1
	}
	if last < 0 {
		last += n
	}
	// A step past the arguments takes one key; a larger one could
	// overflow the position.
	return first, min(last, n-1), min(step, n)
}

// maxErrorArgs is how much of the command name, and of its arguments
// together, the reply to an unknown command quotes, as in Redis.
const maxErrorArgs = 128

// unknownCommand returns the error for a command the table doesn't have,
// in Redis's words.
func unknownCommand(args [][]byte) string {
	var b strings.Builder
	b.WriteString("ERR unknown command '")
	b.Write(args[0][:min(len(args[0]), maxErrorArgs)])
	b.WriteString("', with args beginning with: ")
	quoted := 0
	for _, a := range args[1:] {
		if quoted >= maxErrorArgs {
			break
		}
		a = a[:min(len(a), maxErrorArgs-quoted)]
		b.WriteByte('\'')
		b.Write(a)
		b.WriteString("' ")
		quoted += len(a) + 3
	}
	return b.String()
}
