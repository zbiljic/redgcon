package keyspace

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"
)

// run runs f as a command on database index that declared keys.
func run(ks *Keyspace, index int, keys []string, f func(d *DB)) {
	var d DB
	d.Begin(ks, index)
	for _, k := range keys {
		d.Declare([]byte(k))
	}
	d.Lock()
	defer d.Unlock()
	f(&d)
}

// runAll runs f as a command on database index that declared every key.
func runAll(ks *Keyspace, index int, f func(d *DB)) {
	var d DB
	d.Begin(ks, index)
	d.DeclareAll()
	d.Lock()
	defer d.Unlock()
	f(&d)
}

// clock is a time that tests move forward.
type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func newTestKeyspace() (*Keyspace, *clock) {
	c := &clock{t: time.Unix(1000, 0)}
	ks := New()
	ks.Now = c.now
	return ks, c
}

// list is a Value for tests.
type list struct{ items []string }

func (*list) Type() string { return "list" }

func TestString(t *testing.T) {
	ks, _ := newTestKeyspace()
	k := []string{"k"}
	run(ks, 0, k, func(d *DB) {
		if v, found, err := d.String([]byte("k")); v != nil || found || err != nil {
			t.Errorf("missing key: %q, %v, %v", v, found, err)
		}
		if d.Exists([]byte("k")) || d.Type([]byte("k")) != "none" {
			t.Error("missing key exists")
		}
		val := []byte("v1")
		d.SetString([]byte("k"), val)
		val[0] = 'x' // SetString copied it
		if v, found, err := d.String([]byte("k")); string(v) != "v1" || !found || err != nil {
			t.Errorf("got %q, %v, %v", v, found, err)
		}
		if !d.Exists([]byte("k")) || d.Type([]byte("k")) != "string" {
			t.Error("string key: wrong Exists or Type")
		}
		d.SetString([]byte("k"), nil)
		if v, found, _ := d.String([]byte("k")); len(v) != 0 || !found {
			t.Errorf("empty string: %q, %v", v, found)
		}
	})
	// Another database doesn't see it.
	run(ks, 1, k, func(d *DB) {
		if d.Exists([]byte("k")) {
			t.Error("key visible in database 1")
		}
	})
}

func TestSetStringBuffer(t *testing.T) {
	ks, _ := newTestKeyspace()
	run(ks, 0, []string{"k"}, func(d *DB) {
		d.SetString([]byte("k"), make([]byte, 1000))
		v, _, _ := d.String([]byte("k"))
		big := cap(v)
		d.SetString([]byte("k"), make([]byte, 900))
		if v, _, _ := d.String([]byte("k")); cap(v) != big {
			t.Error("a value that fits didn't reuse the buffer")
		}
		d.SetString([]byte("k"), []byte("small"))
		if v, _, _ := d.String([]byte("k")); cap(v) >= big || string(v) != "small" {
			t.Errorf("small value kept the large buffer: %q, cap %d", v, cap(v))
		}
	})
}

func TestValue(t *testing.T) {
	ks, _ := newTestKeyspace()
	run(ks, 0, []string{"l", "s", "none"}, func(d *DB) {
		l := &list{items: []string{"a"}}
		d.SetValue([]byte("l"), l)
		d.SetString([]byte("s"), []byte("str"))
		if v, found := d.Value([]byte("l")); v != l || !found {
			t.Errorf("Value: %v, %v", v, found)
		}
		if d.Type([]byte("l")) != "list" {
			t.Errorf("Type %q", d.Type([]byte("l")))
		}
		if _, _, err := d.String([]byte("l")); err != ErrWrongType {
			t.Errorf("String on a list: %v", err)
		}
		if v, found := d.Value([]byte("s")); v != nil || !found {
			t.Errorf("Value on a string: %v, %v", v, found)
		}
		if v, found := d.Value([]byte("none")); v != nil || found {
			t.Errorf("Value on a missing key: %v, %v", v, found)
		}

		// A string replaces a value and a value replaces a string.
		d.SetString([]byte("l"), []byte("now a string"))
		if v, _, err := d.String([]byte("l")); string(v) != "now a string" || err != nil {
			t.Errorf("string over a list: %q, %v", v, err)
		}
		d.SetValue([]byte("s"), l)
		if _, _, err := d.String([]byte("s")); err != ErrWrongType {
			t.Error("list over a string is still a string")
		}
		d.SetValue([]byte("s"), nil)
		if d.Exists([]byte("s")) {
			t.Error("SetValue nil didn't delete")
		}
	})
}

func TestDelete(t *testing.T) {
	ks, _ := newTestKeyspace()
	run(ks, 0, []string{"k"}, func(d *DB) {
		if d.Delete([]byte("k")) {
			t.Error("deleted a missing key")
		}
		d.SetString([]byte("k"), []byte("v"))
		if !d.Delete([]byte("k")) || d.Exists([]byte("k")) {
			t.Error("Delete didn't")
		}
	})
}

func TestExpire(t *testing.T) {
	ks, c := newTestKeyspace()
	k := []byte("k")
	run(ks, 0, []string{"k"}, func(d *DB) {
		if d.Expire(k, c.t.Add(time.Second)) {
			t.Error("Expire on a missing key")
		}
		if _, found := d.ExpireTime(k); found {
			t.Error("ExpireTime on a missing key")
		}
		d.SetString(k, []byte("v"))
		if at, found := d.ExpireTime(k); !at.IsZero() || !found {
			t.Errorf("no expiry: %v, %v", at, found)
		}
		at := c.t.Add(10 * time.Second)
		if !d.Expire(k, at) {
			t.Fatal("Expire failed")
		}
		if got, _ := d.ExpireTime(k); !got.Equal(at) {
			t.Errorf("ExpireTime %v, want %v", got, at)
		}
		// Past what UnixNano holds: kept as its last time, not
		// overflowing into the past.
		if !d.Expire(k, time.Date(2300, 1, 1, 0, 0, 0, 0, time.UTC)) || !d.Exists(k) {
			t.Fatal("Expire in 2300 deleted the key")
		}
		if got, _ := d.ExpireTime(k); !got.Equal(maxExpire) {
			t.Errorf("ExpireTime %v after Expire in 2300, want %v", got, maxExpire)
		}
		d.Expire(k, at)
	})
	c.t = c.t.Add(9 * time.Second)
	run(ks, 0, []string{"k"}, func(d *DB) {
		if !d.Exists(k) {
			t.Error("expired early")
		}
	})
	c.t = c.t.Add(time.Second)
	run(ks, 0, []string{"k"}, func(d *DB) {
		if d.Exists(k) {
			t.Error("didn't expire")
		}
	})
	if n := len(ks.shards[ks.shardOf(k)].dbs[0].volatile); n != 0 {
		t.Errorf("expired key left in volatile: %d", n)
	}

	run(ks, 0, []string{"k"}, func(d *DB) {
		// PERSIST, then SET clearing an expiry.
		d.SetString(k, []byte("v"))
		d.Expire(k, c.t.Add(time.Second))
		d.Expire(k, time.Time{})
		if at, _ := d.ExpireTime(k); !at.IsZero() {
			t.Errorf("Expire with a zero time left %v", at)
		}
		d.Expire(k, c.t.Add(time.Second))
		d.SetString(k, []byte("again"))
		if at, _ := d.ExpireTime(k); !at.IsZero() {
			t.Errorf("SetString kept the expiry %v", at)
		}
		d.Expire(k, c.t.Add(time.Second))
		d.SetValue(k, &list{})
		if at, _ := d.ExpireTime(k); !at.IsZero() {
			t.Errorf("SetValue kept the expiry %v", at)
		}

		// A time not in the future deletes the key.
		if !d.Expire(k, c.t) || d.Exists(k) {
			t.Error("Expire with the current time didn't delete")
		}
	})
	if n := len(ks.shards[ks.shardOf(k)].dbs[0].volatile); n != 0 {
		t.Errorf("volatile keys left: %d", n)
	}
}

func TestRename(t *testing.T) {
	ks, c := newTestKeyspace()
	keys := []string{"a", "b"}
	run(ks, 0, keys, func(d *DB) {
		if d.Rename([]byte("a"), []byte("b")) {
			t.Error("renamed a missing key")
		}
		d.SetString([]byte("a"), []byte("1"))
		d.SetString([]byte("b"), []byte("2"))
		at := c.t.Add(time.Hour)
		d.Expire([]byte("a"), at)
		if !d.Rename([]byte("a"), []byte("b")) {
			t.Fatal("Rename failed")
		}
		if d.Exists([]byte("a")) {
			t.Error("source still exists")
		}
		if v, _, _ := d.String([]byte("b")); string(v) != "1" {
			t.Errorf("destination holds %q", v)
		}
		if got, _ := d.ExpireTime([]byte("b")); !got.Equal(at) {
			t.Errorf("expiry %v, want %v", got, at)
		}
		if !d.Rename([]byte("b"), []byte("b")) || !d.Exists([]byte("b")) {
			t.Error("renaming a key to itself lost it")
		}
	})
	c.t = c.t.Add(2 * time.Hour)
	if n := ks.RemoveExpired(100); n != 1 {
		t.Errorf("RemoveExpired removed %d, want the renamed key", n)
	}
}

func TestWholeDatabase(t *testing.T) {
	ks, c := newTestKeyspace()
	var names []string
	for i := range 1000 {
		names = append(names, "key"+strconv.Itoa(i))
	}
	run(ks, 2, names, func(d *DB) {
		for _, k := range names {
			d.SetString([]byte(k), []byte("v"))
		}
		d.Expire([]byte("key0"), c.t.Add(time.Second))
	})
	c.t = c.t.Add(time.Second) // key0 has expired but is still stored
	runAll(ks, 2, func(d *DB) {
		if n := d.Len(); n != 1000 {
			t.Errorf("Len %d", n)
		}
		var got []string
		d.Keys(func(k string) bool {
			got = append(got, k)
			return true
		})
		slices.Sort(got)
		want := slices.Clone(names[1:])
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Errorf("Keys: %d keys", len(got))
		}
		n := 0
		d.Keys(func(string) bool { n++; return n < 3 })
		if n != 3 {
			t.Errorf("Keys went on after false: %d", n)
		}

		// SCAN covers every key once, in calls of at least count keys.
		seen := map[string]int{}
		calls := 0
		for cursor := uint64(0); ; {
			got := 0
			cursor = d.Scan(cursor, 100, func(k string) { seen[k]++; got++ })
			calls++
			if cursor == 0 {
				break
			}
			if got < 100 {
				t.Fatalf("Scan returned %d keys before the end", got)
			}
		}
		if len(seen) != 999 || calls < 2 {
			t.Errorf("Scan saw %d keys in %d calls", len(seen), calls)
		}
		for k, n := range seen {
			if n != 1 {
				t.Errorf("Scan saw %s %d times", k, n)
			}
		}
		if d.Scan(1<<20, 10, func(string) {}) != 0 {
			t.Error("Scan past the end didn't end")
		}

		d.Flush()
		if d.Len() != 0 {
			t.Error("Flush left keys")
		}
	})
	runAll(ks, 0, func(d *DB) {
		if d.Len() != 0 {
			t.Error("database 0 has keys")
		}
	})
}

func TestRemoveExpired(t *testing.T) {
	ks, c := newTestKeyspace()
	var names []string
	for i := range 100 {
		names = append(names, "k"+strconv.Itoa(i))
	}
	run(ks, 3, names, func(d *DB) {
		for i, k := range names {
			d.SetString([]byte(k), nil)
			if i < 50 {
				d.Expire([]byte(k), c.t.Add(time.Second))
			}
		}
	})
	if n := ks.RemoveExpired(1000); n != 0 {
		t.Errorf("removed %d before they expired", n)
	}
	c.t = c.t.Add(time.Second)
	removed := 0
	for range 100 {
		n := ks.RemoveExpired(10)
		if n > 10 {
			t.Fatalf("removed %d, over the limit", n)
		}
		removed += n
	}
	if removed != 50 {
		t.Errorf("removed %d, want 50", removed)
	}
	runAll(ks, 3, func(d *DB) {
		if d.Len() != 50 {
			t.Errorf("%d keys left", d.Len())
		}
	})
}

// TestRemoveExpiredFair checks that a database with keys that haven't
// expired doesn't keep RemoveExpired from those after it in the shard.
func TestRemoveExpiredFair(t *testing.T) {
	ks, c := newTestKeyspace()
	run(ks, 0, []string{"a"}, func(d *DB) {
		d.SetString([]byte("a"), nil)
		d.Expire([]byte("a"), c.t.Add(time.Hour))
	})
	run(ks, 1, []string{"a"}, func(d *DB) {
		d.SetString([]byte("a"), nil)
		d.Expire([]byte("a"), c.t.Add(time.Second))
	})
	c.t = c.t.Add(time.Second)
	for range 2 * Databases {
		if ks.RemoveExpired(1) == 1 {
			return
		}
	}
	t.Fatal("the expired key in database 1 was never removed")
}

func TestUndeclared(t *testing.T) {
	ks, _ := newTestKeyspace()
	panics := func(name string, f func()) {
		t.Helper()
		defer func() {
			if recover() == nil {
				t.Errorf("%s didn't panic", name)
			}
		}()
		f()
	}
	var names []string
	for i := range 1000 {
		names = append(names, strconv.Itoa(i))
	}
	run(ks, 0, []string{"a"}, func(d *DB) {
		// Some key falls in another shard.
		for _, k := range names {
			if ks.shardOf([]byte(k)) != ks.shardOf([]byte("a")) {
				panics("an undeclared key", func() { d.Exists([]byte(k)) })
				break
			}
		}
		panics("Len", func() { d.Len() })
		panics("Flush", func() { d.Flush() })
		panics("Keys", func() { d.Keys(func(string) bool { return true }) })
		panics("Scan", func() { d.Scan(0, 1, func(string) {}) })
	})
	var d DB
	panics("a DB with no command", func() { d.Exists([]byte("a")) })
	d.Begin(ks, 0)
	d.Lock()
	panics("a command with no keys", func() { d.Exists([]byte("a")) })
	d.Unlock()
}

// TestConcurrent runs commands that each read and write two random keys
// from many goroutines: the locks keep every update, and taking them in
// order avoids deadlock. Run it with -race.
func TestConcurrent(t *testing.T) {
	ks := New()
	const goroutines, updates, nkeys = 8, 2000, 16
	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			r := rand.New(rand.NewPCG(uint64(g), 1))
			for range updates {
				a, b := fmt.Sprint(r.IntN(nkeys)), fmt.Sprint(r.IntN(nkeys))
				run(ks, 0, []string{a, b}, func(d *DB) {
					for _, k := range []string{a, b} {
						v, _, _ := d.String([]byte(k))
						n, _ := strconv.Atoi(string(v))
						d.SetString([]byte(k), strconv.AppendInt(nil, int64(n+1), 10))
					}
				})
			}
		})
	}
	wg.Wait()
	total := 0
	runAll(ks, 0, func(d *DB) {
		d.Keys(func(k string) bool {
			v, _, _ := d.String([]byte(k))
			n, _ := strconv.Atoi(string(v))
			total += n
			return true
		})
	})
	if total != goroutines*updates*2 {
		t.Errorf("total %d, want %d", total, goroutines*updates*2)
	}
}

func TestNoAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector allocates")
	}
	ks, c := newTestKeyspace()
	key, val := []byte("key"), []byte("value")
	run(ks, 0, []string{"key"}, func(d *DB) { d.SetString(key, val); d.Expire(key, c.t.Add(time.Hour)) })
	var d DB
	n := testing.AllocsPerRun(100, func() {
		d.Begin(ks, 0)
		d.Declare(key)
		d.Lock()
		_, _, _ = d.String(key)
		d.SetString(key, val)
		d.Exists(key)
		d.ExpireTime(key)
		d.Unlock()
	})
	if n != 0 {
		t.Errorf("%v allocations", n)
	}
}
