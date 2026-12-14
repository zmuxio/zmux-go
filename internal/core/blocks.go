package core

import (
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"unsafe"
)

// blockSize is the size of a pooled send block; STREAM frames carry at most
// one block's worth (16 KiB frames).
const blockSize = 16384

// block is a pooled send buffer. refs counts the send queue's hold plus
// every batch and every other session's send queue that references it
// (nested sessions write their batches into an outer stream without a
// copy), so it is atomic; n changes only under the owning session's lock,
// and bytes below n never change while referenced.
type block struct {
	b      *[blockSize]byte
	budget *budgetAllowance
	next   *block // only while held by an uncommitted write reservation
	n      int    // bytes filled
	refs   atomic.Int32
}

// Keep the payload in its own allocation so the descriptor does not push
// it into a larger size class. The pool reuses the pair and GC trims it.
var blockPool = sync.Pool{New: func() any { return &block{b: new([blockSize]byte)} }}

const sendBlockCharge = blockSize + 64

// A block plan couples usable payload to its price. Quotes, reservations
// and refunds must all use the same plan, even after a pin changes hands.
type blockPlan struct {
	width, charge uint16
}

var pooledBlocks = blockPlan{blockSize, sendBlockCharge}

func (a *budgetAllowance) blockPlan() blockPlan {
	if a == nil {
		return pooledBlocks
	}
	return a.blocks
}

func getBlock(budget *budgetAllowance) *block {
	if !budget.adjust(int64(budget.blockPlan().charge)) {
		return nil
	}
	return getReservedBlock(budget)
}

func getReservedBlock(budget *budgetAllowance) *block {
	b := blockPool.Get().(*block)
	b.n = 0
	b.budget = budget
	b.refs.Store(1)
	return b
}

func (b *block) ref() { b.refs.Add(1) }

func (b *block) unref() {
	if budget := b.recycle(); budget != nil {
		budget.adjust(-int64(budget.blocks.charge))
	}
}

// recycle returns the released backing's charge to its caller. Returning
// the block to the pool first keeps the old charge live until settlement.
func (b *block) recycle() *budgetAllowance {
	switch r := b.refs.Add(-1); {
	case r > 0:
		return nil
	case r < 0:
		panic("zmux: block released twice")
	}
	budget := b.budget
	b.budget = nil
	blockPool.Put(b)
	return budget
}

// sendQ holds the retained bytes of a sending part, [base, end), as slices
// of pooled blocks or owned small buffers.
type sendQ struct {
	budget *budgetAllowance
	*sendSegments
	base, end uint64
}

// sendSegments exists only while the direction has queued payload.
// The fixed direction index fits a minimum dispatch plus its preamble.
// Larger tables are separate live allocations, including during replacement.
const inlineSegments = smallHeld/blockSize + 1

// A stream and its map and queue entries exist on both types of open.
// The multipath index can coexist with a full minimum dispatch.
const streamCost = uint64(unsafe.Sizeof(Stream{}) + unsafe.Sizeof(uint64(0)) + 2*unsafe.Sizeof((*Stream)(nil)))
const directionIndexCost = streamCost + uint64(unsafe.Sizeof(sendSegments{}))
const multipathIndexCost = uint64(unsafe.Sizeof(mpSend{}))
const segmentBytes = uint64(unsafe.Sizeof(seg{}))

type sendSegments struct {
	inline   [inlineSegments]seg
	leased   bool
	handoffs []queueHandoff
	tail     *block
	segs     []seg // a window of arr
	arr      []seg // the segment array, reused as the window moves on
}

var segmentPool = sync.Pool{New: func() any { return new(sendSegments) }}

func (q *sendQ) ensure() {
	if q.sendSegments == nil {
		q.sendSegments = segmentPool.Get().(*sendSegments)
		q.arr = q.inline[:]
		q.segs = q.arr[:0]
	}
}

func (q *sendQ) empty() {
	x := q.sendSegments
	x.tail = nil
	x.handoffs = nil
	x.segs = x.arr[:0]
	if x.leased {
		return
	}
	cost := indexBytes(len(x.arr))
	recycleIndex(x.arr)
	x.arr, x.segs = nil, nil
	q.sendSegments = nil
	segmentPool.Put(x)
	q.budget.adjust(-int64(cost))
}

func indexBytes(slots int) uint64 {
	if slots <= inlineSegments {
		return 0
	}
	return uint64(slots) * segmentBytes
}

// Always leave space for prepend, which can run during an outstanding
// write reservation. The old allocation cannot fund its replacement.
func (q *sendQ) indexGrowth(extra uint64) uint64 {
	used, capacity := 0, inlineSegments
	if q.sendSegments != nil {
		used, capacity = len(q.segs), len(q.arr)
	}
	need := uint64(used) + extra + 1
	if need <= uint64(capacity) {
		return 0
	}
	return max(fifoPage, 2*uint64(capacity), need) * segmentBytes
}

// The first dynamic tier uses the same disposable, typed pages as
// the ACK queues. It must be fully prepaid even on a cache hit.
func recycleIndex(arr []seg) {
	if len(arr) == fifoPage {
		pagePool[seg]().Put((*[fifoPage]seg)(arr))
	}
}

func (q *sendQ) replaceIndex(cost uint64) {
	q.ensure()
	old := indexBytes(len(q.arr))
	dst := q.inline[:]
	if cost == fifoPage*segmentBytes {
		dst = pagePool[seg]().Get().(*[fifoPage]seg)[:]
	} else if cost != 0 {
		dst = make([]seg, int(cost/segmentBytes))
	}
	copy(dst, q.segs)
	clear(q.segs)
	recycleIndex(q.arr)
	q.arr, q.segs = dst, dst[:len(q.segs)]
	q.budget.adjust(-int64(old))
}

func (q *sendQ) trimIndex() {
	if q.sendSegments == nil || q.leased || len(q.arr) <= inlineSegments {
		return
	}
	if len(q.segs) == 0 {
		q.empty()
		return
	}
	slots := shrinkCap(len(q.arr), len(q.segs)+1, fifoPage)
	if len(q.segs) < inlineSegments {
		slots = inlineSegments
	}
	if slots < len(q.arr) && q.budget.adjust(int64(indexBytes(slots))) {
		q.replaceIndex(indexBytes(slots))
	}
}

// Reserve the table before acquiring a shared or moving root. If the
// root cannot transfer, roll back without publishing a larger table.
func (q *sendQ) reserveIndex(root *Buf) bool {
	cost := q.indexGrowth(1)
	if !q.budget.adjust(int64(cost)) {
		return false
	}
	if root != nil && !root.charge(q.budget) && !root.move(q.budget) {
		q.budget.adjust(-int64(cost))
		return false
	}
	if cost != 0 {
		q.replaceIndex(cost)
	}
	return true
}

// Maximum whole blocks fitting both the payload and its complete index.
// A tail fill never requires another entry.
func (q *sendQ) fitBlocks(want, room uint64) uint64 {
	price := uint64(q.budget.blockPlan().charge)
	hi := min(want, room/price)
	if hi == 0 || q.indexGrowth(hi) <= room-hi*price {
		return hi
	}
	lo := uint64(0)
	for lo < hi {
		mid := lo + (hi-lo+1)/2
		if q.indexGrowth(mid) <= room-mid*price {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}

type seg struct {
	pin
	b      []byte
	end    uint64 // exclusive stream offset, stable across prefix releases
	gapEnd uint64 // highest ACK end above a hole in this segment, or zero
}

// pin keeps the memory of a frame's data alive while a batch references
// it: a pooled send block or a received buffer.
type pin struct {
	blk *block
	rb  *Buf
	raw bool // ordinary ownership when the backing has no receive lease
}

func (p pin) none() bool { return p.blk == nil && p.rb == nil }

func (p pin) ref() {
	switch {
	case p.blk != nil:
		p.blk.ref()
	case p.raw:
		p.rb.Ref()
	case p.rb != nil:
		p.rb.refLoan()
	}
}

func (p pin) unref() {
	switch {
	case p.blk != nil:
		p.blk.unref()
	case p.raw:
		p.rb.Unref()
	case p.rb != nil:
		p.rb.ReleaseLoan()
	}
}

// blockReturns amortizes the refund across contiguous blocks in one queue
// or output batch. Forwarded blocks can belong to a different allowance.
type blockReturns struct {
	budget *budgetAllowance
	charge int64
}

func (r *blockReturns) release(p pin) {
	if p.blk == nil {
		p.unref()
		return
	}
	if budget := p.blk.recycle(); budget != nil {
		if r.budget != budget {
			r.settle()
			r.budget = budget
		}
		r.charge += int64(budget.blocks.charge)
	}
}

func (r *blockReturns) settle() {
	r.budget.adjust(-r.charge)
	r.charge = 0
}

// add consumes a prepaid entry. A compacted window retains the same table.
func (q *sendQ) add(sg seg) {
	if q.budget == nil {
		if cost := q.indexGrowth(1); cost != 0 {
			q.replaceIndex(cost)
		}
	}
	q.ensure()
	if n := len(q.segs); n == cap(q.segs) {
		if n == len(q.arr) {
			panic("zmux: missing send index grant")
		}
		copy(q.arr, q.segs)
		clear(q.arr[n:])
		q.segs = q.arr[:n]
	}
	start := q.base
	if n := len(q.segs); n > 0 {
		start = q.segs[n-1].end
	}
	sg.end = start + uint64(len(sg.b))
	q.segs = append(q.segs, sg)
}

func newBacking(a *budgetAllowance, n int) *Buf {
	if !a.adjust(int64(n)) {
		return nil
	}
	return reservedBacking(a, n)
}

func reservedBacking(a *budgetAllowance, n int) *Buf {
	b := NewBuf(make([]byte, n))
	b.memory.Store(a)
	return b
}

func copyBacking(a *budgetAllowance, p []byte) *Buf {
	b := newBacking(a, len(p))
	if b != nil {
		copy(b.B, p)
	}
	return b
}

// writeRef appends a received buffer's bytes without copying; the queue
// takes one reference of rb.
func (q *sendQ) writeRef(p []byte, rb *Buf) {
	q.end += uint64(len(p))
	pn := pin{rb: rb, raw: !rb.tryRefLoan()}
	if pn.raw {
		rb.Ref()
	}
	q.add(seg{b: p, pin: pn})
	q.tail = nil
}

func (q *sendQ) writeAccounted(p []byte, rb *Buf, h *Handoff) {
	q.ensure()
	q.handoffs = append(q.handoffs, queueHandoff{start: q.end, end: q.end + uint64(len(p)), receipt: h})
	if rb != nil {
		q.writeRef(p, rb)
	} else {
		q.end += uint64(len(p))
		q.add(seg{b: p})
		q.tail = nil
	}
}

// writePin appends p, which pn keeps alive, without a copy.
func (q *sendQ) writePin(p []byte, pn pin) {
	q.end += uint64(len(p))
	pn.ref()
	q.add(seg{b: p, pin: pn})
	q.tail = nil
}

func (q *sendQ) tailRoom() int {
	_, room := q.writableTail()
	return room
}

// writableTail returns the copy tail only when it has space left.
// A borrower must pin it after reserving the rest of the prefix.
func (q *sendQ) writableTail() (*block, int) {
	if q.sendSegments == nil || q.tail == nil {
		return nil, 0
	}
	if n := len(q.segs); n > 0 && q.segs[n-1].blk == q.tail {
		if room := int(q.tail.budget.blockPlan().width) - q.tail.n; room > 0 {
			return q.tail, room
		}
	}
	return nil, 0
}

// write appends p by copying into blocks.
func (q *sendQ) write(p []byte) int { return q.writeBlocks(p, false) }

// prefixForBlocks gives the largest copy prefix and the number of backing
// blocks it needs. A short minimum leaves both the tail and budget untouched.
func prefixForBlocks(maximum, minimum, tail, blocks, blockBytes int) (int, int) {
	tail = min(tail, maximum)
	need := 0
	if maximum > tail {
		need = 1 + (maximum-tail-1)/blockBytes
	}
	if blocks >= need {
		return maximum, need
	}
	n := tail + blocks*blockBytes
	if n < minimum {
		return 0, 0
	}
	return n, blocks
}

func (q *sendQ) reserveBlocks(maximum, minimum, tail int) int {
	if maximum < minimum {
		return 0
	}
	a := q.budget
	if maximum <= tail {
		return maximum
	}
	if a == nil {
		if cost := q.indexGrowth(uint64(1 + (maximum-tail-1)/blockSize)); cost != 0 {
			q.replaceIndex(cost)
		}
		return maximum
	}
	var growth uint64
	defer func() {
		if growth != 0 {
			q.replaceIndex(growth)
		}
	}()
	available := a.lock()
	defer a.mu.Unlock()
	b := a.b
	b.mu.Lock()
	defer b.unlock()
	room := min(a.roomLocked(available), uint64(math.MaxInt64))
	if available < 0 {
		room = min(room, uint64(math.MaxInt64+available))
	}
	n, blocks := prefixForBlocks(maximum, minimum, tail, int(q.fitBlocks(uint64(1+(maximum-tail-1)/int(a.blocks.width)), room)), int(a.blocks.width))
	if blocks == 0 {
		return n
	}
	cost := q.indexGrowth(uint64(blocks))
	charge := int64(blocks)*int64(a.blocks.charge) + int64(cost)
	if charge != 0 {
		prepaid, private, ok := a.spendGrant(available, charge)
		if !ok {
			return 0
		}
		a.replaceGrant(available, available-charge, a.floor, a.credit, prepaid, private)
		growth = cost
	}
	return n
}

// Reserve backing once, before changing the tail or publishing any data.
func (q *sendQ) writeBlocks(p []byte, all bool) int {
	minimum, tail := 0, q.tailRoom()
	if all {
		minimum = len(p)
	}
	n := q.reserveBlocks(len(p), minimum, tail)
	if n == 0 {
		return 0
	}
	p = p[:n]
	if tail > 0 {
		last := &q.segs[len(q.segs)-1]
		c := copy(q.tail.b[q.tail.n:q.tail.n+tail], p)
		last.b = last.b[:len(last.b)+c]
		last.end += uint64(c)
		q.tail.n += c
		p = p[c:]
	}
	for len(p) > 0 {
		blk := getReservedBlock(q.budget)
		width := blk.budget.blockPlan().width
		c := copy(blk.b[:width], p)
		blk.n = c
		lease := pin{blk: blk}
		q.add(seg{b: blk.b[:c:width], pin: lease})
		q.tail = blk
		p = p[c:]
	}
	q.end += uint64(n)
	return n
}

// commitTail appends n bytes the borrower wrote at blk.b[blk.n:] and takes
// over its reference. The block is still the tail unless the bytes before
// it were all released meanwhile; then it starts a new segment.
func (q *sendQ) commitTail(blk *block, n int) {
	q.ensure()
	q.end += uint64(n)
	at := blk.n
	blk.n += n
	if k := len(q.segs); k > 0 && q.tail == blk && q.segs[k-1].blk == blk {
		last := &q.segs[k-1]
		last.b = last.b[:len(last.b)+n]
		last.end += uint64(n)
		blk.unref()
		return
	}
	q.tail = blk
	lease := pin{blk: blk}
	q.add(seg{b: blk.b[at : at+n : blk.budget.blockPlan().width], pin: lease})
}

// prepend inserts owned bytes before base (the preamble at ID allocation).
func (q *sendQ) prepend(p []byte, owner *Buf) {
	q.add(seg{})
	copy(q.segs[1:], q.segs)
	hold := pin{rb: owner, raw: owner != nil}
	// No data can have been acknowledged before ID allocation.
	q.segs[0] = seg{b: p, pin: hold, end: q.base + uint64(len(p))}
	for i := 1; i < len(q.segs); i++ {
		q.segs[i].end += uint64(len(p))
	}
	for i := range q.handoffs {
		q.handoffs[i].start += uint64(len(p))
		q.handoffs[i].end += uint64(len(p))
	}
	q.end += uint64(len(p))
}

// segmentAt skips retained data without walking the flight on every
// lookup. Both retransmissions and ACKs can visit offsets out of order.
func (q *sendQ) segmentAt(off uint64) int {
	return sort.Search(len(q.segs), func(i int) bool { return q.segs[i].end > off })
}

// peek returns up to limit bytes at offset off (base <= off < end) as one
// contiguous slice and its block (to pin).
func (q *sendQ) peek(off uint64, limit int) ([]byte, pin) {
	if q.sendSegments == nil {
		return nil, pin{}
	}
	i := q.segmentAt(off)
	if i == len(q.segs) {
		return nil, pin{}
	}
	sg := &q.segs[i]
	b := sg.b[len(sg.b)-int(sg.end-off):]
	return b[:min(len(b), limit)], sg.pin
}

// release drops bytes below off. An empty queue returns its index to the pool.
func (q *sendQ) release(off uint64) {
	if q.sendSegments == nil {
		q.base = off
		return
	}
	q.releaseHandoffs(off)
	var returned blockReturns
	defer returned.settle()
	k := 0
	for q.base < off && k < len(q.segs) {
		sg := &q.segs[k]
		l := uint64(len(sg.b))
		if q.base+l <= off {
			if sg.blk != nil && sg.blk == q.tail {
				q.tail = nil
			}
			returned.release(sg.pin)
			q.base += l
			*sg = seg{}
			k++
			continue
		}
		cut := off - q.base
		sg.b = sg.b[cut:]
		q.base = off
	}
	if k == len(q.segs) {
		q.empty()
		q.base = off
		return
	}
	q.segs = q.segs[k:]
	q.trimIndex()
}

// drop releases everything.
func (q *sendQ) drop() {
	if q.sendSegments == nil {
		q.base = q.end
		return
	}
	q.releaseHandoffs(q.end)
	var returned blockReturns
	defer returned.settle()
	for _, sg := range q.segs {
		returned.release(sg.pin)
	}
	clear(q.segs)
	q.empty()
	q.base = q.end
}
