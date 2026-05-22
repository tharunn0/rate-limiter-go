package shard

import "sync"

const defaultNumShards = 128

// Shard holds a lock and a map of items for a specific partition.
type Shard[V any] struct {
	sync.RWMutex
	Entries map[string]V
}

// Map wraps multiple Shards to reduce lock contention.
type Map[V any] struct {
	shards [defaultNumShards]Shard[V]
}

// NewMap creates and initializes a new Map with sharded maps.
func NewMap[V any]() *Map[V] {
	var m Map[V]
	for i := 0; i < defaultNumShards; i++ {
		m.shards[i].Entries = make(map[string]V)
	}
	return &m
}

// GetShard retrieves the specific Shard instance for a given key.
func (m *Map[V]) GetShard(key string) *Shard[V] {
	idx := getShardIndex(key)
	return &m.shards[idx]
}

// GetShardByIndex retrieves the specific Shard instance for a given index.
func (m *Map[V]) GetShardByIndex(idx int) *Shard[V] {
	return &m.shards[idx]
}

// NumShards returns the total number of shards.
func (m *Map[V]) NumShards() int {
	return defaultNumShards
}

// Get retrieves the value for a key in a thread-safe way.
func (m *Map[V]) Get(key string) (V, bool) {
	shard := m.GetShard(key)
	shard.RLock()
	val, ok := shard.Entries[key]
	shard.RUnlock()
	return val, ok
}

// Set stores a value for a key in a thread-safe way.
func (m *Map[V]) Set(key string, val V) {
	shard := m.GetShard(key)
	shard.Lock()
	shard.Entries[key] = val
	shard.Unlock()
}

// Delete removes a key in a thread-safe way.
func (m *Map[V]) Delete(key string) {
	shard := m.GetShard(key)
	shard.Lock()
	delete(shard.Entries, key)
	shard.Unlock()
}