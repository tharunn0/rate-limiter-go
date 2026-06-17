package shard

import "sync"

const defaultNumShards = 128

type Shard[V any] struct {
	sync.RWMutex
	Entries map[string]V
}

type Map[V any] struct {
	shards [defaultNumShards]Shard[V]
}

func NewMap[V any]() *Map[V] {
	var m Map[V]
	for i := range defaultNumShards {
		m.shards[i].Entries = make(map[string]V)
	}
	return &m
}

func (m *Map[V]) GetShard(key string) *Shard[V] {
	idx := getShardIndex(key)
	return &m.shards[idx]
}

func (m *Map[V]) GetShardByIndex(idx int) *Shard[V] {
	return &m.shards[idx]
}

func (m *Map[V]) NumShards() int {
	return defaultNumShards
}
