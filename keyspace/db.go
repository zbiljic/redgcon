package keyspace

import (
	"errors"
	"math"
	"math/bits"
	"time"
)

// maxExpire is the last expiry time that DB keeps.
var maxExpire = time.Unix(0, math.MaxInt64)

// ErrWrongType is returned for an operation on a key that holds a value of
// another type. Its text is Redis's reply to that.
var ErrWrongType = errors.New("WRONGTYPE Operation against a key holding the wrong kind of value")

// DB is one database of a keyspace, as a command sees it: locked for the
// keys the command declared. A command table locks it before running each
// command and unlocks it after; a command reaches it through its
// connection.
//
// A command may use only the keys it declared, or every key if it declared
// them all. Using another key panics, because the command's description of
// its keys is wrong and so its locking is. The check is by shard: another
// key in the shard of a declared one goes unnoticed.
//
// Slices that DB methods return point into the keyspace. They are valid
// while the command runs, until it sets or deletes that key, which may
// reuse the bytes: copy what you keep. Slices passed to DB methods are
// copied when kept.
type DB struct {
	ks     *Keyspace
	index  int
	all    bool
	locked [shardCount / 64]uint64 // the shards declared, then locked
	now    int64                   // the command's time, once needed
}

// Begin prepares d for a command on database index of ks, with no keys
// declared. index must be from 0 to [Databases]-1.
//
// Begin, Declare, DeclareAll, Lock and Unlock are for a command table,
// which calls them around each command. A command doesn't.
//
//noalloc:root
func (d *DB) Begin(ks *Keyspace, index int) {
	d.ks, d.index, d.all, d.now = ks, index, false, 0
	d.locked = [len(d.locked)]uint64{}
}

// Declare declares that the command uses key.
//
//noalloc:root
func (d *DB) Declare(key []byte) {
	i := d.ks.shardOf(key)
	d.locked[i/64] |= 1 << (i % 64)
}

// DeclareAll declares that the command may use every key, as KEYS and
// FLUSHDB do.
//
//noalloc:root
func (d *DB) DeclareAll() {
	d.all = true
	for i := range len(d.ks.shards) {
		d.locked[i/64] |= 1 << (i % 64)
	}
}

// Lock locks the shards of the declared keys, in order, so that commands
// that lock several never deadlock.
//
//noalloc:root
func (d *DB) Lock() {
	for w, word := range d.locked {
		for word != 0 {
			i := w*64 + bits.TrailingZeros64(word)
			d.ks.shards[i].mu.Lock()
			word &= word - 1
		}
	}
}

// Unlock unlocks what Lock locked, and leaves no keys declared.
//
//noalloc:root
func (d *DB) Unlock() {
	for w, word := range d.locked {
		for word != 0 {
			i := w*64 + bits.TrailingZeros64(word)
			d.ks.shards[i].mu.Unlock()
			word &= word - 1
		}
	}
	d.locked = [len(d.locked)]uint64{}
	d.all = false
}

// Index returns the database's number.
func (d *DB) Index() int { return d.index }

// table returns the table that holds key in this database, which must be
// declared.
func (d *DB) table(key []byte) *table {
	if d.ks == nil {
		panic("keyspace: DB used outside a command that declares keys")
	}
	i := d.ks.shardOf(key)
	if d.locked[i/64]&(1<<(i%64)) == 0 {
		panic("keyspace: key " + string(key) + " not declared by the command")
	}
	return &d.ks.shards[i].dbs[d.index]
}

// find returns key's entry, or nil if it has none or it has expired, which
// removes it.
func (d *DB) find(t *table, key []byte) *entry {
	e := t.keys[string(key)]
	if e == nil || e.expire == 0 {
		return e
	}
	if d.now == 0 {
		d.now = d.ks.now()
	}
	if e.expire > d.now {
		return e
	}
	delete(t.keys, string(key))
	delete(t.volatile, string(key))
	return nil
}

// put returns key's entry, made empty if there is none, and whether it
// was there.
func (d *DB) put(t *table, key []byte) (*entry, bool) {
	if e := d.find(t, key); e != nil {
		return e, true
	}
	if t.keys == nil {
		t.keys = make(map[string]*entry)
	}
	e := &entry{}           //noalloc:exempt growth: a new key is stored
	t.keys[string(key)] = e //noalloc:exempt growth: a new key is stored
	return e, false
}

// Exists reports whether key exists.
//
//noalloc:root
func (d *DB) Exists(key []byte) bool {
	return d.find(d.table(key), key) != nil
}

// Type returns the type of key's value, as TYPE names it: "string", the
// Type of a [Value], or "none" if key doesn't exist.
//
//noalloc:root
func (d *DB) Type(key []byte) string {
	switch e := d.find(d.table(key), key); {
	case e == nil:
		return "none"
	case e.val == nil:
		return "string"
	default:
		return e.val.Type() //noalloc:exempt value: a Value's own method, which its package checks
	}
}

// String returns key's string value. found is false if key doesn't exist,
// and err is [ErrWrongType] if it holds another type. The value is valid
// until the command sets or deletes key: SetString writes into it when the
// new value fits, so a GETSET must send the old value first or copy it.
//
//noalloc:root
func (d *DB) String(key []byte) (val []byte, found bool, err error) {
	e := d.find(d.table(key), key)
	switch {
	case e == nil:
		return nil, false, nil
	case e.val != nil:
		return nil, true, ErrWrongType
	}
	return e.str, true, nil
}

// SetString sets key to the string val, replacing any value of any type and
// removing any expiry, as SET does. It copies val, into the memory of the
// string it replaces when that fits and isn't much larger.
//
//noalloc:root
func (d *DB) SetString(key, val []byte) {
	t := d.table(key)
	e, _ := d.put(t, key)
	if cap(e.str) > 2*len(val)+64 {
		e.str = nil // don't keep a large buffer for a small value
	}
	e.str = append(e.str[:0], val...) //noalloc:exempt growth: a value larger than the one it replaces
	e.val = nil
	d.persist(t, key, e)
}

// Value returns key's value. found is false if key doesn't exist; v is nil
// if it holds a string. A command checks v's type with a type assertion and
// replies [ErrWrongType] to another.
//
//noalloc:root
func (d *DB) Value(key []byte) (v Value, found bool) {
	e := d.find(d.table(key), key)
	if e == nil {
		return nil, false
	}
	return e.val, true
}

// SetValue sets key to v, replacing any value of any type and removing any
// expiry. A nil v deletes key. A command that changes a Value in place,
// such as by pushing to a list, needn't set it again.
//
//noalloc:root
func (d *DB) SetValue(key []byte, v Value) {
	t := d.table(key)
	if v == nil {
		d.remove(t, key)
		return
	}
	e, _ := d.put(t, key)
	e.str, e.val = nil, v
	d.persist(t, key, e)
}

// Delete deletes key and reports whether it existed.
//
//noalloc:root
func (d *DB) Delete(key []byte) bool {
	t := d.table(key)
	if d.find(t, key) == nil {
		return false
	}
	d.remove(t, key)
	return true
}

func (d *DB) remove(t *table, key []byte) {
	delete(t.keys, string(key))
	delete(t.volatile, string(key))
}

func (d *DB) persist(t *table, key []byte, e *entry) {
	if e.expire != 0 {
		e.expire = 0
		delete(t.volatile, string(key))
	}
}

// Expire sets when key expires, and reports whether key exists. A zero
// time removes the expiry, as PERSIST does; a time not after now deletes
// key at once, as Redis does. A time after 2262, past what nanoseconds
// since 1970 hold in an int64, is kept as the last time they hold.
//
//noalloc:root
func (d *DB) Expire(key []byte, at time.Time) bool {
	t := d.table(key)
	e := d.find(t, key)
	if e == nil {
		return false
	}
	if at.IsZero() {
		d.persist(t, key, e)
		return true
	}
	if d.now == 0 {
		d.now = d.ks.now()
	}
	if at.After(time.Unix(0, d.now)) {
		ns := int64(math.MaxInt64)
		if at.Before(maxExpire) {
			ns = at.UnixNano()
		}
		if e.expire == 0 {
			if t.volatile == nil {
				t.volatile = make(map[string]*entry)
			}
			t.volatile[string(key)] = e //noalloc:exempt growth: a key gets an expiry
		}
		e.expire = ns
		return true
	}
	d.remove(t, key)
	return true
}

// ExpireTime returns when key expires: the zero time if it doesn't. found
// is false if key doesn't exist.
//
//noalloc:root
func (d *DB) ExpireTime(key []byte) (at time.Time, found bool) {
	e := d.find(d.table(key), key)
	switch {
	case e == nil:
		return time.Time{}, false
	case e.expire == 0:
		return time.Time{}, true
	}
	return time.Unix(0, e.expire), true
}

// Rename moves src's value and expiry to dst, replacing what dst held, and
// reports whether src existed. Both keys must be declared.
//
//noalloc:root
func (d *DB) Rename(src, dst []byte) bool {
	ts, td := d.table(src), d.table(dst)
	e := d.find(ts, src)
	if e == nil {
		return false
	}
	if string(src) == string(dst) {
		return true
	}
	d.remove(ts, src)
	if td.keys == nil {
		td.keys = make(map[string]*entry)
	}
	d.remove(td, dst)
	td.keys[string(dst)] = e //noalloc:exempt growth: the key gets a new name
	if e.expire != 0 {
		if td.volatile == nil {
			td.volatile = make(map[string]*entry)
		}
		td.volatile[string(dst)] = e //noalloc:exempt growth: the key gets a new name
	}
	return true
}

// checkAll panics unless the command declared every key.
func (d *DB) checkAll() {
	if !d.all {
		panic("keyspace: the command must declare every key to use them all")
	}
}

// Len returns the number of keys in the database, counting those that have
// expired but not been removed yet. The command must have declared every
// key.
//
//noalloc:root
func (d *DB) Len() int {
	d.checkAll()
	n := 0
	for i := range d.ks.shards {
		n += len(d.ks.shards[i].dbs[d.index].keys)
	}
	return n
}

// Flush deletes every key in the database. The command must have declared
// every key.
func (d *DB) Flush() {
	d.checkAll()
	for i := range d.ks.shards {
		d.ks.shards[i].dbs[d.index] = table{}
	}
}

// Keys calls yield with each key in the database that hasn't expired, in no
// particular order, until it returns false. The key is valid only during
// the call. The command must have declared every key.
func (d *DB) Keys(yield func(key string) bool) {
	d.checkAll()
	if d.now == 0 {
		d.now = d.ks.now()
	}
	for i := range d.ks.shards {
		for key, e := range d.ks.shards[i].dbs[d.index].keys {
			if e.expire != 0 && e.expire <= d.now {
				continue
			}
			if !yield(key) {
				return
			}
		}
	}
}

// Scan calls yield with the keys of some shards, starting with the one
// cursor names, and returns the cursor to pass next, or 0 once it has
// covered them all, as SCAN does. It covers at least count keys unless it
// reaches the end. A key that exists from the first call to the last is
// yielded at least once. The command must have declared every key.
func (d *DB) Scan(cursor uint64, count int, yield func(key string)) uint64 {
	d.checkAll()
	if d.now == 0 {
		d.now = d.ks.now()
	}
	n := 0
	for i := cursor; i < uint64(len(d.ks.shards)); i++ {
		for key, e := range d.ks.shards[i].dbs[d.index].keys {
			if e.expire != 0 && e.expire <= d.now {
				continue
			}
			yield(key)
			n++
		}
		if n >= count && i+1 < uint64(len(d.ks.shards)) {
			return i + 1
		}
	}
	return 0
}
