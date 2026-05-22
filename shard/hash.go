package shard

const (
	shardMask = uint32(defaultNumShards - 1) // Pre-calculate mask for AND operation
)

// Inline FNV-1a implementation for zero allocation and maximum performance on short strings.
func getShardIndex(key string) uint32 {
	const prime32 = 16777619
	var hash uint32 = 2166136261

	for i := 0; i < len(key); i++ {
		hash ^= uint32(key[i])
		hash *= prime32
	}

	// Bitwise AND avoids the assembly DIV instruction entirely
	return hash & shardMask
}
