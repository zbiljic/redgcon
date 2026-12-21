package keyspace

import (
	"strconv"
	"sync/atomic"
	"testing"
)

const benchKeys = 10000

// benchKeyspace returns a keyspace with n shards holding benchKeys keys
// with 100-byte values, and the keys.
func benchKeyspace(n int) (*Keyspace, [][]byte) {
	ks := newKeyspace(n)
	keys := make([][]byte, benchKeys)
	val := make([]byte, 100)
	var d DB
	for i := range keys {
		keys[i] = []byte("key:" + strconv.Itoa(i))
		d.Begin(ks, 0)
		d.Declare(keys[i])
		d.Lock()
		d.SetString(keys[i], val)
		d.Unlock()
	}
	return ks, keys
}

// BenchmarkCommand measures one command on one key: locking it, the
// operation and unlocking, as a command table runs it.
func BenchmarkCommand(b *testing.B) {
	ks, keys := benchKeyspace(shardCount)
	val := make([]byte, 100)
	ops := []struct {
		name string
		op   func(d *DB, key []byte)
	}{
		{"get", func(d *DB, key []byte) { _, _, _ = d.String(key) }},
		{"set", func(d *DB, key []byte) { d.SetString(key, val) }},
		{"exists", func(d *DB, key []byte) { d.Exists(key) }},
		{"lock only", func(*DB, []byte) {}},
	}
	for _, o := range ops {
		b.Run(o.name, func(b *testing.B) {
			var d DB
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				key := keys[i%benchKeys]
				i++
				d.Begin(ks, 0)
				d.Declare(key)
				d.Lock()
				o.op(&d, key)
				d.Unlock()
			}
		})
	}
}

// BenchmarkSetNew measures SET of new keys, which allocates the key and
// its entry.
func BenchmarkSetNew(b *testing.B) {
	ks := New()
	val := make([]byte, 100)
	var d DB
	key := make([]byte, 0, 32)
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		key = strconv.AppendInt(append(key[:0], "key:"...), int64(i), 10)
		i++
		d.Begin(ks, 0)
		d.Declare(key)
		d.Lock()
		d.SetString(key, val)
		d.Unlock()
	}
}

// BenchmarkParallel runs GET and SET from every CPU at once, with the
// keyspace's shards and with a single shard, which is one lock for every
// key.
func BenchmarkParallel(b *testing.B) {
	for _, shards := range []int{1, shardCount} {
		ks, keys := benchKeyspace(shards)
		val := make([]byte, 100)
		for _, op := range []string{"get", "set", "get90set10"} {
			b.Run(op+"/shards="+strconv.Itoa(shards), func(b *testing.B) {
				var seq atomic.Uint64
				b.ReportAllocs()
				b.RunParallel(func(pb *testing.PB) {
					var d DB
					i := int(seq.Add(1)) * 7919
					for pb.Next() {
						key := keys[i%benchKeys]
						i++
						d.Begin(ks, 0)
						d.Declare(key)
						d.Lock()
						switch {
						case op == "set", op == "get90set10" && i%10 == 0:
							d.SetString(key, val)
						default:
							_, _, _ = d.String(key)
						}
						d.Unlock()
					}
				})
			})
		}
	}
}
