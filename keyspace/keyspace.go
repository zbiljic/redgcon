// Package keyspace stores the keys and values of a server's databases, for
// the commands that share them.
//
// A [Keyspace] holds [Databases] numbered databases. Commands reach one of
// them through a [DB], a view that a command table locks for the keys the
// command declares, before the command runs. The keys are split into shards
// by hash, each with its own lock, so commands on different keys run at the
// same time on different event loops, and each command sees and changes its
// keys alone, as it would in Redis.
//
// A value is either a string, kept as bytes, or a [Value] of a type that
// a package of commands defines, such as a list. Keys may expire: an expired
// key is removed when a command looks it up, or by [Keyspace.RemoveExpired].
package keyspace

import (
	"hash/maphash"
	"sync"
	"time"
)

// Databases is the number of databases in a keyspace, numbered from 0, as
// in Redis.
const Databases = 16

// shardCount is the number of shards in a keyspace. A DB marks the shards
// it locks in a bitset of this size.
const shardCount = 256

// Value is a value of a type other than string, such as a list or a hash,
// which a package of commands defines.
type Value interface {
	// Type returns the name of the value's type, as TYPE reports it, such
	// as "list".
	Type() string
}

// Keyspace holds the keys of [Databases] databases. Create it with [New].
type Keyspace struct {
	// Now returns the current time, which decides whether a key has
	// expired. Nil means time.Now. Set it before use; tests set it to
	// control time.
	Now func() time.Time

	seed   maphash.Seed
	shards []shard
	mask   uint64 // len(shards)-1

	expireMu   sync.Mutex
	nextExpire int // the shard RemoveExpired starts with
	nextDB     int // and the database it starts each shard with
}

// shard holds the keys whose hash falls in it, in every database.
type shard struct {
	mu  sync.Mutex
	dbs [Databases]table
}

// table holds one database's keys in a shard. volatile holds those with an
// expiry, for RemoveExpired.
type table struct {
	keys     map[string]*entry
	volatile map[string]*entry
}

// entry is a key's value: a string in str when val is nil, or val. expire
// is when it expires, in Unix nanoseconds, or 0.
type entry struct {
	str    []byte
	val    Value
	expire int64
}

// New returns an empty keyspace.
func New() *Keyspace {
	return newKeyspace(shardCount)
}

// newKeyspace returns a keyspace with n shards, a power of two no larger
// than shardCount. Benchmarks use 1 to compare with a single lock.
func newKeyspace(n int) *Keyspace {
	return &Keyspace{
		seed:   maphash.MakeSeed(),
		shards: make([]shard, n),
		mask:   uint64(n - 1),
	}
}

// shardOf returns the index of the shard that holds key.
func (k *Keyspace) shardOf(key []byte) int {
	return int(maphash.Bytes(k.seed, key) & k.mask)
}

func (k *Keyspace) now() int64 {
	if k.Now != nil {
		return k.Now().UnixNano() //noalloc:exempt clock: the caller's clock, which tests set
	}
	return time.Now().UnixNano()
}

// RemoveExpired removes expired keys from every database, looking at up to
// limit keys that have an expiry, and returns how many it removed. It locks
// one shard at a time, so commands keep running meanwhile, and it carries
// on from where the last call stopped.
//
// Expired keys are also removed when a command looks them up, so this only
// reclaims the memory of keys that nobody asks for. A server calls it
// periodically.
func (k *Keyspace) RemoveExpired(limit int) int {
	k.expireMu.Lock()
	defer k.expireMu.Unlock()
	now := k.now()
	removed, seen := 0, 0
	for range len(k.shards) {
		if seen >= limit {
			break
		}
		s := &k.shards[k.nextExpire]
		s.mu.Lock()
		// Each round of the shards starts with the next database, so
		// one with many keys to look at doesn't starve those after it.
		for j := range s.dbs {
			t := &s.dbs[(k.nextDB+j)%len(s.dbs)]
			for key, e := range t.volatile {
				if seen >= limit {
					break
				}
				seen++
				if e.expire <= now {
					delete(t.keys, key)
					delete(t.volatile, key)
					removed++
				}
			}
		}
		s.mu.Unlock()
		k.nextExpire = (k.nextExpire + 1) % len(k.shards)
		if k.nextExpire == 0 {
			k.nextDB = (k.nextDB + 1) % len(s.dbs)
		}
	}
	return removed
}
