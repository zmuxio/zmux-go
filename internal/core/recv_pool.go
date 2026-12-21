package core

import (
	"math/bits"
	"sync"
	"sync/atomic"
	"time"
)

// An idle block must not keep a listener, hook or budget alive. Pool
// locks are leaves, so record both edges without taking the ledger lock.
// Taking a stable pair also gives the snapshot its cache generation.
type cacheDomain struct {
	entered, left atomic.Uint64
	over          atomic.Bool
}

func (d *cacheDomain) cacheCut() (idle, generation uint64) {
	for {
		in := d.entered.Load()
		out := d.left.Load()
		if d.entered.Load() == in {
			return in - out, in + out
		}
	}
}

const (
	idleBufShift  = 8
	maxBufShift   = 17
	RecvIdleSize  = 1 << idleBufShift
	RecvBlockSize = 1 << maxBufShift // completes any legal byte-framed record
	poolBytes     = 8 << 20
	// RecvTrimPeriod is the receive pool's decay period: a block that stays
	// in a class's shared list for a whole period is released.
	RecvTrimPeriod = 5 * time.Second
)

// Each class has a lock-free single-slot cache. Further idle blocks share
// one byte limit across the classes so a burst can reuse the sizes it needs.
// An excess return lets GC reclaim the block.
type recvBin struct {
	hot      atomic.Pointer[Buf]
	detached atomic.Pointer[Buf]
	free     *Buf
	size     int
	nfree    int // blocks in free
	low      int // fewest blocks in free since the last trim
	mu       sync.Mutex
}

const typicalSealedClass = 1280 // carries a 1200-byte plaintext and its tag

var recvBins = func() [maxBufShift - idleBufShift + 2]*recvBin {
	var bins [maxBufShift - idleBufShift + 2]*recvBin
	for i := range bins {
		size := 1 << (i + idleBufShift)
		switch {
		case i == 3:
			size = typicalSealedClass
		case i > 3:
			size >>= 1
		}
		bins[i] = &recvBin{size: size}
	}
	return bins
}()

// The shared list budget excludes the space earmarked for hot slots.
var recvFreeLimit = func() int64 {
	limit := int64(poolBytes)
	for _, bin := range recvBins {
		limit -= int64(bin.size)
	}
	return limit
}()

var recvFreeBytes atomic.Int64

func recvClass(n int) *recvBin {
	i := max(idleBufShift, bits.Len(uint(n-1))) - idleBufShift
	if n > typicalSealedClass {
		i++
	}
	return recvBins[i]
}

// IdleHeader is true only for the reader's private prepaid scratch.
// A published or separately charged allocation must go through Unref.
func (b *Buf) IdleHeader() bool {
	return len(b.B) == RecvIdleSize && b.Refs() == 1 && b.memory.Load() == nil
}

// GetRecvBuf returns an exclusively held block from the shared receive allocator.
func GetRecvBuf(n int) *Buf {
	bin := recvClass(n)
	b := bin.hot.Swap(nil)
	if b == nil {
		b = bin.takeFree()
	}
	if b != nil {
		b.leaveCache()
		b.Reuse()
		return b
	}
	b = bin.detached.Swap(nil)
	if b == nil {
		b = NewBuf(make([]byte, bin.size))
		b.pool, b.Free = bin, putRecvBuf
		return b
	}
	b.B = make([]byte, bin.size)
	b.Free = putRecvBuf
	b.Reuse()
	return b
}

// A caller that took the bytes keeps the allocation. Retain at most one
// empty descriptor per class for its replacement.
func putDetachedBuf(b *Buf) {
	b.idleOwner = nil
	b.B = nil
	b.pool.detached.CompareAndSwap(nil, b)
}

func (b *Buf) leaveCache() {
	if o := b.idleOwner; o != nil {
		o.left.Add(uint64(cap(b.B)))
		b.idleOwner = nil
	}
}
func putRecvBuf(b *Buf) {
	o := b.idleOwner
	if o != nil {
		if o.over.Load() {
			b.idleOwner = nil
			return
		}
		o.entered.Add(uint64(cap(b.B)))
	}
	bin := b.pool
	if bin.hot.CompareAndSwap(nil, b) {
		if o != nil {
			if o.over.Load() && bin.hot.CompareAndSwap(b, nil) {
				b.leaveCache()
			} else {
				recvHotPending.Store(true)
				armRecvTrim()
			}
		}
		return
	}
	size := int64(bin.size)
	for n := recvFreeBytes.Load(); n <= recvFreeLimit-size; n = recvFreeBytes.Load() {
		if !recvFreeBytes.CompareAndSwap(n, n+size) {
			continue
		}
		bin.mu.Lock()
		if o != nil && o.over.Load() {
			b.leaveCache()
			bin.mu.Unlock()
			recvFreeBytes.Add(-size)
			return
		}
		b.poolNext, bin.free = bin.free, b
		bin.nfree++
		bin.mu.Unlock()
		armRecvTrim()
		return
	}
	b.leaveCache()
}

func (bin *recvBin) takeFree() *Buf {
	bin.mu.Lock()
	b := bin.free
	if b != nil {
		bin.free, b.poolNext = b.poolNext, nil
		bin.nfree--
		bin.low = min(bin.low, bin.nfree)
	}
	bin.mu.Unlock()
	if b != nil {
		recvFreeBytes.Add(-int64(bin.size))
	}
	return b
}

// Detach transfers an exclusively owned span out of the receive allocator.
func (v Span) Detach() []byte {
	if v.Buf == nil {
		return nil
	}
	out := v.Bytes()
	if v.Buf.pool != nil {
		v.Buf.Free = putDetachedBuf
	}
	v.Buf.Unref()
	return out
}

// Budget-owned hot returns participate even if the shared lists are empty.
// The flag records returns racing the sweep without inspecting a published Buf.
var (
	recvHotPending atomic.Bool
	recvTrimArmed  atomic.Bool
	recvTrimTimer  *time.Timer
)

func init() {
	recvTrimTimer = time.AfterFunc(time.Duration(1<<63-1), recvTrimTick)
}

func armRecvTrim() {
	if !recvTrimArmed.Load() && recvTrimArmed.CompareAndSwap(false, true) {
		recvTrimTimer.Reset(RecvTrimPeriod)
	}
}

// trimRecvPool releases the blocks each shared list kept unused since the
// previous pass and budget-owned hot slots; it reports the bytes still listed.
func trimRecvPool() int64 { return trimReceive(false) }
func trimReceive(force bool) int64 {
	var released int64
	for _, bin := range recvBins {
		bin.mu.Lock()
		// Take exclusive ownership before inspecting idleOwner. Preserve
		// the unowned single-block cache unless another return filled it.
		if b := bin.hot.Swap(nil); b != nil {
			if force || b.idleOwner != nil {
				b.leaveCache()
			} else {
				bin.hot.CompareAndSwap(nil, b)
			}
		}
		if force {
			bin.low = bin.nfree
		}
		for ; bin.low > 0; bin.low-- {
			b := bin.free
			bin.free, b.poolNext = b.poolNext, nil
			bin.nfree--
			b.leaveCache()
			released += int64(bin.size)
		}
		bin.low = bin.nfree
		bin.mu.Unlock()
	}
	return recvFreeBytes.Add(-released)
}

func recvTrimTick() {
	recvHotPending.Store(false)
	if trimRecvPool() > 0 {
		recvTrimTimer.Reset(RecvTrimPeriod)
		return
	}
	finishRecvTrim()
}

func finishRecvTrim() {
	recvTrimArmed.Store(false)
	if recvHotPending.Load() || recvFreeBytes.Load() > 0 {
		armRecvTrim()
	}
}
