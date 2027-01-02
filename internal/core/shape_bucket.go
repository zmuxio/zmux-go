package core

import (
	"math"
	"math/bits"

	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/shaping"
)

func satAdd(a, b uint64) uint64 { return a + min(b, math.MaxUint64-a) }

// tokenBucket tracks byte credit on the microsecond session clock.
type tokenBucket struct {
	rate, rem, filled uint64
	burst, tokens     int64
}

func (b *tokenBucket) reset(us uint64) {
	b.tokens, b.rem, b.filled = b.burst, 0, us
}

func (b *tokenBucket) fill(us uint64) {
	if us <= b.filled {
		return
	}
	add := shapeacct.Refill(us-b.filled, b.rate, &b.rem)
	b.filled = us
	if add >= uint64(b.burst)+uint64(max(-b.tokens, 0)) || b.tokens+int64(add) >= b.burst {
		b.tokens, b.rem = b.burst, 0
		return
	}
	b.tokens += int64(add)
}

// quantum is what the bucket must hold to let data through; a burst is never
// below it (shapeBurstFloor), and data never goes a byte a record.
func (b *tokenBucket) quantum() int64 {
	return max(shaping.MinMaxLen, min(b.burst, int64(b.rate*1000/1_000_000)))
}

// shapeBurstFloor is the burst in force for a burst asked: 0 is a record, and
// less than shaping.MinMaxLen is raised to it and reported as clamped.
func shapeBurstFloor(burst uint64, recordMax int64) (int64, bool) {
	if burst == 0 {
		return max(recordMax, shaping.MinMaxLen), false
	}
	if burst < shaping.MinMaxLen {
		return shaping.MinMaxLen, true
	}
	return int64(min(burst, 1<<53)), false
}

func (b *tokenBucket) held() bool { return b.tokens < b.quantum() }

// take charges n bytes. The debt is at most a burst, so that an overload is
// not held against the traffic that follows it.
func (b *tokenBucket) take(n int64) { b.tokens = max(b.tokens-n, -b.burst) }

// release is the microsecond at which a held bucket reaches its quantum; ok
// false when it lies beyond any clock.
func (b *tokenBucket) release() (us uint64, ok bool) {
	return b.readyAt(b.quantum())
}

// readyAt computes when this bucket will reach a level above its current tokens.
func (b *tokenBucket) readyAt(level int64) (us uint64, ok bool) {
	need := uint64(level - b.tokens)
	hi, lo := bits.Mul64(need, 1_000_000)
	lo, br := bits.Sub64(lo, b.rem, 0)
	hi -= br
	lo, c := bits.Add64(lo, b.rate-1, 0)
	hi += c
	if hi >= b.rate {
		return 0, false
	}
	q, _ := bits.Div64(hi, lo, b.rate)
	if q > math.MaxUint64-b.filled {
		return 0, false
	}
	return b.filled + q, true
}
