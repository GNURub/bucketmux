package router

// Weighted rendezvous (highest random weight) hashing over the object identity.
//
// THE ALGORITHM IS FROZEN. For every shard
//
//	h     = first 8 bytes, big endian, of SHA-256(shard id \x00 bucket \x00 key)
//	u     = (h>>12 + 0.5) / 2^52, which lies strictly inside (0,1)
//	score = weight / -ln(u)
//
// and the shard with the highest score ranks first, ties going to the lower id.
// Only the key may contain NUL bytes, and it comes last, so the input is
// unambiguous. Changing any of this moves keys between shards; the golden
// vectors in rendezvous_test.go guard it.
//
// Only new writes depend on the ranking: the index records where each object
// really is, so reads never recompute it.

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"slices"

	"github.com/gnurub/bucketmux/internal/domain"
)

// RankShards lists the shard providers of the key, best first.
func RankShards(shards []domain.PlacementShard, bucket, key string) []string {
	type ranked struct {
		id    string
		score float64
	}
	order := make([]ranked, len(shards))
	for i, shard := range shards {
		order[i] = ranked{id: shard.Provider, score: rendezvousScore(shard, bucket, key)}
	}
	slices.SortFunc(order, func(a, b ranked) int {
		return cmp.Or(cmp.Compare(b.score, a.score), cmp.Compare(a.id, b.id))
	})
	ids := make([]string, len(order))
	for i, entry := range order {
		ids[i] = entry.id
	}
	return ids
}

func rendezvousScore(shard domain.PlacementShard, bucket, key string) float64 {
	digest := sha256.Sum256([]byte(shard.Provider + "\x00" + bucket + "\x00" + key))
	// A stored weight below 1 counts as the default.
	return float64(max(shard.Weight, 1)) / -math.Log(hashUnit(binary.BigEndian.Uint64(digest[:8])))
}

// hashUnit keeps 52 bits, so that adding one half is exact and the result can
// reach neither 0 nor 1.
func hashUnit(hash uint64) float64 {
	return (float64(hash>>12) + 0.5) / (1 << 52)
}
