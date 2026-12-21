package core

import (
	"errors"
	"sync"
	"sync/atomic"
	"unsafe"
)

// Buf owns a receive allocation. The producer writes only unpublished
// ranges. Consumers retain immutable views; Free returns the allocation
// to its allocator and must perform only internal bookkeeping.
type Buf struct {
	descriptor uint16
	capsule    bool
	Free       func(*Buf)
	account    atomic.Pointer[recvAccount]
	pool       *recvBin
	poolNext   *Buf
	idleOwner  *cacheDomain
	memory     atomic.Pointer[budgetAllowance]
	B          []byte
	// The low word counts driver and receive-queue references. The high
	// word counts loans, including their references in forwarded writes.
	// Keep this first for 64-bit atomic alignment on 32-bit hosts.
	refs    uint64
	message atomic.Uint64
}

func NewBuf(data []byte) *Buf {
	return &Buf{B: data, refs: 1}
}

// Reuse takes the initial reference after an exclusive checkout from the
// allocator. The previous lifetime ended before the block entered the pool.
func (b *Buf) Reuse() {
	b.refs = 1
}

// Span is an immutable published range in an owned backing.
type Span struct {
	Buf        *Buf
	Start, End int
}

func (v Span) Len() int { return v.End - v.Start }

func (v Span) Bytes() []byte {
	if v.Buf == nil {
		return nil
	}
	return v.Buf.B[v.Start:v.End:v.End]
}

func (b *Buf) Span(start, end int) Span { return Span{b, start, end} }

// BeginMessage reads the generation for the unique producer's message.
// EndMessage advances it before the corresponding reference is released.
func (b *Buf) BeginMessage() uint64 {
	return b.message.Load()
}

// EndMessage consumes the producer's ownership of the given generation.
func (b *Buf) EndMessage(token uint64) bool {
	return b.message.CompareAndSwap(token, token+1)
}

// Ref adds an independent owner, such as the receive queue.
func (b *Buf) Ref() { atomic.AddUint64(&b.refs, 1) }

// Unref releases an independent owner.
func (b *Buf) Unref() {
	if atomic.LoadUint64(&b.refs) == 1 {
		// The remaining owner has exclusive access until recycle publishes
		// the block to the allocator. No other holder can add a reference.
		b.refs = 0
		b.recycle()
		return
	}
	switch n := atomic.AddUint64(&b.refs, ^uint64(0)); {
	case n&(loanRef-1) == loanRef-1:
		panic("zmux: receive buffer released twice")
	case n == 0:
		b.recycle()
	}
}

// Refs returns the total number of independent owners.
func (b *Buf) Refs() int32 {
	n := atomic.LoadUint64(&b.refs)
	return int32(uint32(n) + uint32(n>>32))
}

// charge assigns the physical storage to one ledger, even if the view
// subsequently crosses a session or changes from a receive to a send.
func (b *Buf) charge(memory *budgetAllowance) bool {
	return b.chargeIndex(memory, 0)
}

func (b *Buf) chargeIndex(memory *budgetAllowance, index int64) bool {
	if current := b.memory.Load(); current != nil || memory == nil {
		return sameDomain(current, memory) && memory.adjust(index)
	}
	n := int64(cap(b.B))
	if memory.adjust(n + index) {
		if b.memory.CompareAndSwap(nil, memory) {
			return true
		}
		memory.adjust(-n - index)
	}
	current := b.memory.Load()
	return current != nil && sameDomain(current, memory) && memory.adjust(index)
}

func (b *Buf) recycle() {
	n := int64(cap(b.B))
	if a := b.account.Swap(nil); a != nil {
		a.bytes.Add(-n)
	}
	// Free may publish b to a different owner immediately. Capture every
	// field before that call. Keep the commitment until the storage has
	// returned and exclude snapshots across the cache/ledger handoff.
	a := b.memory.Swap(nil)
	meta, capsule := int64(b.descriptor), b.capsule
	if a != nil && b.pool != nil {
		a.b.returning.RLock()
		defer a.b.returning.RUnlock()
		b.idleOwner = a.b.cacheDomain
	}
	if b.Free != nil {
		b.Free(b)
	}
	if a != nil {
		a.adjustBacking(-n-meta, capsule, -meta)
	}
}

const loanRef = uint64(1) << 32

func (b *Buf) borrow() bool {
	a := b.account.Load()
	if !a.reserveView() {
		return false
	}
	if b.borrowRoot(a) {
		return true
	}
	a.releaseView()
	return false
}

// A stack-scoped splice peek needs the root loan but no external view.
func (b *Buf) borrowRoot(a *recvAccount) bool {
	n := int64(cap(b.B))
	for refs := atomic.LoadUint64(&b.refs); ; refs = atomic.LoadUint64(&b.refs) {
		if refs >= loanRef {
			if atomic.CompareAndSwapUint64(&b.refs, refs, refs+loanRef) {
				return true
			}
			continue
		}
		if !a.reserveLoan(n) {
			return false
		}
		if atomic.CompareAndSwapUint64(&b.refs, refs, refs+loanRef) {
			return true
		}
		a.releaseLoan(n)
	}
}

// tryRefLoan retains an existing loan while keeping its charge live.
func (b *Buf) tryRefLoan() bool {
	for n := atomic.LoadUint64(&b.refs); n >= loanRef; n = atomic.LoadUint64(&b.refs) {
		if atomic.CompareAndSwapUint64(&b.refs, n, n+loanRef) {
			return true
		}
	}
	return false
}

func (b *Buf) refLoan() { atomic.AddUint64(&b.refs, loanRef) }

// ReleaseLoan releases a borrowed view, including one taken by a write.
func (b *Buf) ReleaseLoan() { b.returnLoan(false) }

// ReturnView releases a lease issued by ReadChunk. Send queues and other
// holders that retain that lease account for their own descriptors.
func (b *Buf) ReturnView() { b.returnLoan(true) }

func (b *Buf) returnLoan(view bool) {
	a, n := b.account.Load(), int64(cap(b.B))
	refs := atomic.AddUint64(&b.refs, ^(loanRef - 1))
	if refs>>32 == uint64(^uint32(0)) {
		panic("zmux: receive loan released twice")
	}

	// Publish the final loan, descriptor and locally owned capacity
	// together. A foreign backing still has its own return path.
	var change, refund int64
	if view {
		a.leases.Add(-1)
		refund = pieceCost
	}
	if refs < loanRef {
		change = -n
	}
	if refs == 0 && a.memory != nil && b.descriptor == 0 && !b.capsule && b.memory.CompareAndSwap(a.memory, nil) {
		refund += n
		if b.pool != nil {
			a.memory.b.returning.RLock()
			defer a.memory.b.returning.RUnlock()
			b.idleOwner = a.memory.b.cacheDomain
		}
	}
	if refs == 0 {
		b.recycle()
	}
	if change != 0 || refund != 0 {
		a.changeLoan(change, refund)
	}
}

// recvAccount can outlive the session while an application or a forwarded
// write still holds its input. Account for each root capacity until recycle.
type recvAccount struct {
	// Indexed under the shared ledger lock, detached at session close.
	turn       uint64
	turnIndex  int
	spliceMu   sync.Mutex
	splicePins map[*Buf]int
	memory     *budgetAllowance
	bytes      atomic.Int64
	loaned     atomic.Int64
	leases     atomic.Int64
	loanCap    int64
	loanMu     sync.Mutex
}

// Descriptor count has its own quota even when the views share one root.
func (a *recvAccount) leaseLimit() int64 { return max(4, a.loanCap/compactSlot) }

func (a *recvAccount) reserveView() bool {
	limit := a.leaseLimit()
	for n := a.leases.Load(); n < limit; n = a.leases.Load() {
		if a.leases.CompareAndSwap(n, n+1) {
			if !a.memory.adjust(pieceCost) {
				a.leases.Add(-1)
				return false
			}
			return true
		}
	}
	return false
}

func (a *recvAccount) releaseView() {
	a.leases.Add(-1)
	a.memory.adjust(-pieceCost)
}

func (a *recvAccount) reserveLoan(n int64) bool { return a.changeLoan(n, 0) }

func (a *recvAccount) releaseLoan(n int64) { a.changeLoan(-n, 0) }

// A snapshot takes the same loan lock. Publish the loan and any change of
// replacement credit together, including releases after the session closes.
func (a *recvAccount) changeLoan(d, refund int64) bool {
	a.loanMu.Lock()
	defer a.loanMu.Unlock()
	n := a.loaned.Load()
	if d > a.loanCap-n {
		return false
	}
	next := n + d
	if w := a.memory; w != nil {
		change := max(next-receiveLoanFloor, 0) - max(n-receiveLoanFloor, 0)
		avail := w.lock()
		defer w.mu.Unlock()
		b := w.b
		b.mu.Lock()
		defer b.unlock()
		if w.floor == 0 {
			change = 0
		}
		delta := change + debt(avail+change+refund) - debt(avail)
		if delta > 0 && uint64(delta) > b.room() {
			return false
		}
		b.reserves.loaned += uint64(d)
		w.replace(avail, avail+change+refund, w.floor+change, w.credit)
	}
	a.loaned.Store(next)
	return true
}

// recvRoot belongs to a single session, even when the backing is flowing
// through another session. Its references can be found without taking
// any other session's lock.
type recvRoot struct {
	buf        *Buf
	first      *recvPiece
	prev, next *recvRoot
	live       uint64
	appendAt   int // next unpublished byte of a private compact page, zero on input buffers
	borrowed   bool
	loan       bool
}

// Keep only the account and gauges on a session without stream data.
type recvMemory struct {
	*recvIndex
	account           *recvAccount
	queued            uint64 // capacities of local and forwarded backings in the queue
	foreign           uint64 // forwarded capacity reserved in the originating ledger
	pressure, refused bool
}

func (m *recvMemory) ensureIndex() {
	if m.recvIndex == nil {
		m.recvIndex = new(recvIndex)
	}
}

type recvIndex struct {
	partial      *fragmentSlab
	receiptSpare *receiptIndex
	piecesBytes  uint64
	spareCount   int
	spare        *recvPieces // hot index for alternating insert/consume
	roots        map[*Buf]*recvRoot
	first        *recvRoot
	last         *recvRoot // the last backing seen by insert
	compactNext  *recvRoot
	free         *recvPiece
	rootFree     *recvRoot
	live         uint64
	compacted    uint64 // bytes moved to compact pages
	pageMeta     uint64
	nodes        uint64
	nfree        int
	nrootFree    int
}

func (m *recvMemory) metadata() uint64 {
	if m.recvIndex == nil {
		return 0
	}
	return m.liveMetadata() + uint64(m.spareCount)*uint64(piecesCost) + uint64(m.nfree)*pieceCost + uint64(m.nrootFree)*rootCost
}

func (m *recvMemory) liveMetadata() uint64 {
	if m.recvIndex == nil {
		return 0
	}
	return m.pageMeta + m.piecesBytes - uint64(m.spareCount)*uint64(piecesCost) + m.nodes*pieceCost + uint64(len(m.roots))*rootCost
}

// accountFor charges each physical allocation in exactly one ledger.
func (m *recvMemory) accountFor(b *Buf) *recvAccount {
	if a := b.account.Load(); a != nil {
		return a
	}
	if m.account == nil {
		m.account = &recvAccount{loanCap: defaultLoanCap}
	}
	if !b.charge(m.account.memory) {
		return nil
	}
	if b.account.CompareAndSwap(nil, m.account) {
		m.account.bytes.Add(int64(cap(b.B)))
	}
	return b.account.Load()
}

func (m *recvMemory) root(b *Buf) *recvRoot {
	m.ensureIndex()
	if m.last != nil && m.last.buf == b {
		return m.last
	}
	r := m.roots[b]
	if r == nil {
		a := m.accountFor(b)
		if a == nil {
			return nil
		}
		r = m.rootFree
		if r == nil {
			if !m.account.memory.adjust(rootCost) {
				return nil
			}
			r = new(recvRoot)
		} else {
			m.rootFree = r.next
			m.nrootFree--
		}
		*r = recvRoot{buf: b, next: m.first, borrowed: a != m.account}
		if r.borrowed {
			m.foreign += uint64(cap(b.B))
			r.loan = b.tryRefLoan()
		}
		if !r.loan {
			b.Ref()
		}
		m.queued += uint64(cap(b.B))
		if m.first != nil {
			m.first.prev = r
		}
		m.first = r
		if m.roots == nil {
			m.roots = make(map[*Buf]*recvRoot)
		}
		m.roots[b] = r
	}
	m.last = r
	return r
}

const (
	// Two default send buffers leave room for backing slack during a relay
	// while bounding retention by an application that holds its views.
	defaultLoanCap = 8 << 20
	pieceCost      = 64
	rootCost       = 64
	compactSlot    = 256
)

func (m *recvMemory) link(p *recvPiece, r *recvRoot, n uint64) {
	p.root = r
	if r.first != nil {
		r.first.prev = p
	}
	p.next, r.first = r.first, p
	r.live += n
	m.live += n
}

func (m *recvMemory) resize(p *recvPiece, n uint64) {
	p.root.live -= n
	m.live -= n
}

func (m *recvMemory) unlink(p *recvPiece) {
	r := p.root
	m.resize(p, uint64(p.n))
	if p.prev == nil {
		r.first = p.next
	} else {
		p.prev.next = p.next
	}
	if p.next != nil {
		p.next.prev = p.prev
	}
	p.prev, p.next = nil, nil
	if r.first != nil {
		return
	}
	if r.prev == nil {
		m.first = r.next
	} else {
		r.prev.next = r.next
	}
	if r.next != nil {
		r.next.prev = r.prev
	}
	if m.last == r {
		m.last = nil
	}
	if m.compactNext == r {
		m.compactNext = r.next
	}
	b := r.buf
	m.queued -= uint64(cap(b.B))
	delete(m.roots, b)
	if r.borrowed {
		m.foreign -= uint64(cap(b.B))
	}
	if r.loan {
		b.ReleaseLoan()
	} else {
		b.Unref()
	}
	*r = recvRoot{}
	if m.nrootFree < seqChunk {
		r.next = m.rootFree
		m.rootFree = r
		m.nrootFree++
	} else {
		m.account.memory.adjust(-rootCost)
	}
}

func (m *recvMemory) alloc() *recvPiece {
	p := m.free
	if p == nil {
		if !m.account.memory.adjust(pieceCost) {
			return nil
		}
		m.nodes++
		return new(recvPiece)
	}
	m.free = p.next
	m.nfree--
	m.nodes++
	*p = recvPiece{}
	return p
}

func (m *recvMemory) put(p *recvPiece) {
	m.nodes--
	*p = recvPiece{}
	if m.nfree < seqChunk {
		p.next = m.free
		m.free = p
		m.nfree++
	} else {
		m.account.memory.adjust(-pieceCost)
	}
}

// compact packs sparse, exclusively held roots when physical backing is
// more than twice the logical data. One pass copies at most one allocator
// block and reuses the interval nodes. At least one slot must be reclaimed.
func (m *recvMemory) compact(current *Buf) {
	if m.recvIndex == nil || m.first == nil || m.queued <= receiveCreditCost*m.live || m.queued-m.live < compactSlot ||
		m.first.next == nil && m.first.buf == current {
		return
	}
	first := m.compactNext
	if first == nil {
		first = m.first
	}
	// In one pass examine at most as many roots as a receive block can
	// contain allocator slots. Resume at the next root if there are more.
	const scanLimit = RecvBlockSize / compactSlot
	var copied, reclaimed, scanned int
	r := first
	for ; r != nil && scanned < scanLimit && copied < RecvBlockSize; r = r.next {
		scanned++
		if r.compactable(current) && r.live <= uint64(RecvBlockSize-copied) {
			copied += int(r.live)
			reclaimed += cap(r.buf.B)
		}
	}
	m.compactNext = r
	if copied == 0 || reclaimed-recvClass(copied).size < compactSlot {
		return
	}
	if !m.account.memory.adjust(int64(recvClass(copied).size)) {
		return
	}
	b := GetRecvBuf(copied)
	b.memory.Store(m.account.memory)
	defer b.Unref()
	dest := m.root(b)
	if dest == nil {
		return
	}
	pos := 0
	for r := first; scanned > 0 && pos < copied; scanned-- {
		next := r.next
		if r.compactable(current) && r.live <= uint64(copied-pos) {
			for piece := r.first; piece != nil; {
				nextPiece := piece.next
				n := copy(b.B[pos:], piece.data())
				m.unlink(piece)
				piece.start = pos
				m.link(piece, dest, uint64(n))
				pos += n
				piece = nextPiece
			}
		}
		r = next
	}
	m.compacted += uint64(pos)
}

func (r *recvRoot) compactable(current *Buf) bool {
	return r.buf != current && !r.borrowed && r.live > 0 &&
		r.live < uint64(cap(r.buf.B))/receiveCreditCost && atomic.LoadUint64(&r.buf.refs) == 1
}

type recvPiece struct {
	root       *recvRoot
	prev, next *recvPiece // reverse membership on buf
	off        uint64
	start, n   int
}

func (p *recvPiece) end() uint64 { return p.off + uint64(p.n) }

func (p *recvPiece) data() []byte {
	end := p.start + p.n
	return p.root.buf.B[p.start:end:end]
}

// recvBuf is the ordered set of unread intervals. The sequence moves
// pointers, so the backing's reverse links stay valid during reassembly.
type recvBuf struct {
	slab             *fragmentSlab
	cellNext         *recvBuf
	pos, packedBytes int32
	base, present    uint64
	memory           *recvMemory
	ps               *recvPieces
}

// Idle indexes share the same reuse horizon as their piece nodes. Avoid
// depending on runtime pool eviction for steady-state receive cycles.
func (rb *recvBuf) buffered() uint64 {
	if rb.ps != nil {
		return rb.ps.bytes
	}
	return uint64(rb.packedBytes)
}

type recvPieces struct {
	bytes uint64
	seq[*recvPiece]
	pages     payloadPages
	seed      [8]*recvPiece
	directory [warmChunks][]*recvPiece
	freeNext  *recvPieces
}

// The seed and warm directory stay paid while the index is reusable.
const piecesCost = int64(unsafe.Sizeof(recvPieces{}))

func (m *recvMemory) pricePieces(delta int64) bool {
	if m.account != nil && !m.account.memory.adjust(delta) {
		m.refused = true
		return false
	}
	m.piecesBytes += uint64(delta)
	return true
}

func (rb *recvBuf) recyclePieces() {
	ps := rb.ps
	rb.ps = nil
	ps.pages = nil
	ps.bytes = 0
	clear(ps.seed[:])
	ps.n = 0
	// A short tail can still pin a large directory after front pops.
	clear(ps.directory[:])
	ps.cs = ps.directory[:0]
	m := rb.memory
	if m.spareCount < seqChunk && !m.pressure {
		ps.freeNext, m.spare = m.spare, ps
		m.spareCount++
	} else {
		m.pricePieces(-piecesCost)
	}
}

func (rb *recvBuf) after(off uint64) seqPos {
	q := rb.ps
	if q.n == 0 || (*q.first()).end() > off {
		return q.begin()
	}
	return q.search(func(p **recvPiece) bool { return (*p).end() > off })
}

// insert saves the previously unseen parts of a range. start refers to
// the validated bytes in buf; the producer never overwrites those bytes.
func (rb *recvBuf) insert(off uint64, buf *Buf, start, n int) uint64 {
	rb.memory.ensureIndex()
	if rb.ps == nil && rb.memory.account != nil && rb.memory.account.memory != nil {
		if n > 0 && (n <= pageSize || rb.slab != nil && n <= packedLimit) {
			if added, ok := rb.pack(off, buf.B[start:start+n]); ok {
				return added
			}
		}
		if rb.slab != nil && !rb.promotePacked() {
			rb.memory.refused = true
			return 0
		}
	}
	return rb.insertIntervals(off, buf, start, n)
}
func (rb *recvBuf) insertIntervals(off uint64, buf *Buf, start, n int) uint64 {
	end := off + uint64(n)
	if rb.ps == nil {
		if m := rb.memory; m.spare != nil {
			rb.ps, m.spare = m.spare, m.spare.freeNext
			rb.ps.freeNext = nil
			m.spareCount--
		} else {
			if !m.pricePieces(piecesCost) {
				return 0
			}
			rb.ps = new(recvPieces)
			rb.ps.cs = rb.ps.directory[:0]
		}
	}
	q := rb.ps
	// A short contiguous list of zero-copy views can share roots
	// with other readers. Holes trigger packing at the inline seed.
	fragmented := q.n >= len(q.seed) && rb.ps.bytes < uint64(q.n*pageSize) &&
		((*q.last()).end()-(*q.first()).off > rb.ps.bytes || q.n >= 2*len(q.seed))
	if q.pages != nil || fragmented && rb.pageOut() {
		added := q.pages.insert(rb.memory, off, buf.B[start:start+n])
		rb.ps.bytes += added
		return added
	}
	if q.n == 0 || off >= (*q.last()).end() {
		if q.n != 0 {
			last := *q.last()
			if last.end() == off && (last.root.buf == buf && last.start+last.n == start ||
				rb.appendFragment(last, buf.B[start:start+n])) {
				last.n += n
				last.root.live += uint64(n)
				rb.memory.live += uint64(n)
				rb.ps.bytes += uint64(n)
				return uint64(n)
			}
		}
		if rb.put(q.end(), off, buf, start, n) {
			return uint64(n)
		}
		return 0
	}
	var added uint64
	for cur := off; cur < end; {
		i := rb.after(cur)
		gapEnd := end
		if q.valid(i) {
			p := *q.at(i)
			if p.off <= cur {
				cur = p.end()
				continue
			}
			gapEnd = min(end, p.off)
		}
		if !rb.put(i, cur, buf, start+int(cur-off), int(gapEnd-cur)) {
			break
		}
		added += gapEnd - cur
		cur = gapEnd
	}
	return added
}

// appendFragment keeps tiny consecutive frames from spending one interval
// and one backing descriptor per byte of funded credit. A compact page
// belongs to this queue. Only its unpublished suffix can ever be written,
// even if a reader or a forwarded write still holds its prefix.
func (rb *recvBuf) appendFragment(p *recvPiece, data []byte) bool {
	r := p.root
	if r.appendAt != 0 {
		if p.start+p.n != r.appendAt || len(data) > len(r.buf.B)-r.appendAt {
			return false
		}
		r.appendAt += copy(r.buf.B[r.appendAt:], data)
		return true
	}
	m := rb.memory
	if p.n+len(data) > compactSlot || m.account.memory == nil {
		return false
	}
	b := GetRecvBuf(compactSlot)
	dest := m.root(b)
	b.Unref()
	if dest == nil {
		return false
	}
	dest.appendAt = copy(dest.buf.B, p.data())
	dest.appendAt += copy(dest.buf.B[dest.appendAt:], data)
	m.unlink(p)
	p.start = 0
	m.link(p, dest, uint64(p.n))
	return true
}

func (rb *recvBuf) put(i seqPos, off uint64, buf *Buf, start, n int) bool {
	m := rb.memory
	if m.account == nil {
		m.account = &recvAccount{loanCap: defaultLoanCap}
	}
	p := m.alloc()
	if p == nil {
		m.refused = true
		return false
	}
	var r *recvRoot
	if m.account == nil || sameDomain(buf.memory.Load(), m.account.memory) {
		r = m.root(buf)
	}
	if r == nil {
		// The input backing belongs to the transient reader reservation.
		// Retain only what this new interval actually needs.
		if packed := copyBacking(m.account.memory, buf.B[start:start+n]); packed != nil {
			r = m.root(packed)
			packed.Unref()
			start = 0
		}
	}
	if r == nil {
		m.put(p)
		m.refused = true
		return false
	}
	*p = recvPiece{off: off, start: start, n: n}
	m.link(p, r, uint64(n))
	rb.ps.bytes += uint64(n)
	if rb.ps.n == 0 {
		rb.ps.seed[0] = p
		rb.ps.cs = append(rb.ps.cs, rb.ps.seed[:1])
		rb.ps.n = 1
	} else {
		rb.ps.insert(i, p)
	}
	return true
}

func (rb *recvBuf) contiguous(off uint64) uint64 {
	if rb.slab != nil {
		if off < rb.base || off-rb.base >= uint64(rb.slab.width) {
			return off
		}
		b := rb.packedBits()
		return off + uint64(b.run(int(off-rb.base)))
	}
	q := rb.ps
	if q == nil {
		return off
	}
	if q.pages != nil {
		for {
			p := q.pages[off/pageSize]
			if p == nil {
				break
			}
			n := p.run(int(off % pageSize))
			if n == 0 {
				break
			}
			off += uint64(n)
		}
		return off
	}
	for i := rb.after(off); q.valid(i); i = q.next(i) {
		p := *q.at(i)
		if p.off > off {
			break
		}
		off = p.end()
	}
	return off
}

var ErrReceiveLoanLimit = errors.New("zmux: receive chunk loan budget exhausted")

// consume takes the available leading data. With a destination it copies
// into that destination, otherwise it lends a single immutable view.
func (rb *recvBuf) consume(off uint64, dst []byte, limit int, loan bool) (int, Span, error) {
	n := 0
	for n < limit {
		pos := off + uint64(n)
		v := rb.front(pos, limit-n)
		take := v.Len()
		if take == 0 {
			break
		}
		if loan {
			return rb.consumeLoan(pos, take, v)
		}
		copy(dst[n:], v.Bytes())
		rb.advance(pos, take)
		n += take
	}
	return n, Span{}, nil
}

func (rb *recvBuf) consumeLoan(pos uint64, take int, v Span) (int, Span, error) {
	if rb.slab != nil {
		v = rb.loanSpan(v)
		if v.Buf == nil {
			return 0, Span{}, ErrReceiveLoanLimit
		}
		defer v.Buf.Unref()
	}
	if !v.Buf.borrow() {
		return 0, Span{}, ErrReceiveLoanLimit
	}
	rb.advance(pos, take)
	return take, v, nil
}

func (rb *recvBuf) consumeFirst(p *recvPiece, n int) {
	rb.ps.bytes -= uint64(n)
	if n == p.n {
		rb.ps.popFirst()
		if rb.ps.n == 0 {
			rb.recyclePieces()
		}
		rb.drop(p)
		return
	}
	rb.memory.resize(p, uint64(n))
	p.start += n
	p.n -= n
	p.off += uint64(n)
}

func (rb *recvBuf) drop(p *recvPiece) {
	rb.memory.unlink(p)
	rb.memory.put(p)
}

func (rb *recvBuf) discard(off uint64) uint64 {
	if rb.slab != nil {
		return rb.removePacked(0, off)
	}
	before := rb.buffered()
	if rb.ps != nil && rb.ps.pages != nil {
		return rb.removePageRange(0, off)
	}
	for rb.ps != nil && rb.ps.n > 0 {
		p := *rb.ps.first()
		if p.off >= off {
			break
		}
		rb.consumeFirst(p, int(min(off-p.off, uint64(p.n))))
	}
	return before - rb.buffered()
}

func (rb *recvBuf) discardFrom(off uint64) uint64 {
	if rb.slab != nil {
		return rb.removePacked(off, ^uint64(0))
	}
	before := rb.buffered()
	if rb.ps != nil && rb.ps.pages != nil {
		return rb.removePageRange(off, ^uint64(0))
	}
	for rb.ps != nil && rb.ps.n > 0 {
		p := *rb.ps.last()
		if p.end() <= off {
			break
		}
		if p.off >= off {
			rb.ps.bytes -= uint64(p.n)
			rb.ps.popLast()
			if rb.ps.n == 0 {
				rb.recyclePieces()
			}
			rb.drop(p)
			continue
		}
		n := p.end() - off
		rb.memory.resize(p, n)
		rb.ps.bytes -= n
		p.n -= int(n)
	}
	return before - rb.buffered()
}

func (rb *recvBuf) clear() uint64 {
	if rb.slab != nil {
		return rb.removePacked(0, ^uint64(0))
	}
	if rb.ps == nil {
		return 0
	}
	if rb.ps.pages != nil {
		return rb.removePageRange(0, ^uint64(0))
	}
	d := rb.ps.bytes
	for _, c := range rb.ps.cs {
		for _, p := range c {
			rb.drop(p)
		}
	}
	rb.recyclePieces()

	return d
}

func (rb *recvBuf) front(off uint64, limit int) Span {
	if rb.slab != nil {
		n := min(int(rb.contiguous(off)-off), limit)
		if n == 0 {
			return Span{}
		}
		i := int(rb.pos) + int(off-rb.base)
		return rb.slab.Span(i, i+n)
	}
	if rb.ps == nil || limit == 0 {
		return Span{}
	}
	if pages := rb.ps.pages; pages != nil {
		p := pages[off/pageSize]
		if p == nil {
			return Span{}
		}
		i := int(off % pageSize)
		return p.buf.Span(i, i+min(p.run(i), limit))
	}
	p := *rb.ps.first()
	if p.off != off {
		return Span{}
	}
	return p.root.buf.Span(p.start, p.start+min(p.n, limit))
}
func (rb *recvBuf) advance(off uint64, n int) {
	if rb.slab != nil {
		rb.removePacked(off, off+uint64(n))
		return
	}
	pages := rb.ps.pages
	if pages == nil {
		rb.consumeFirst(*rb.ps.first(), n)
		return
	}
	k := off / pageSize
	p := pages[k]
	p.n -= n
	rb.ps.bytes -= uint64(n)
	rb.memory.live -= uint64(n)
	if p.n == 0 {
		pages.drop(rb.memory, k)
		if len(pages) == 0 {
			rb.recyclePieces()
		}
	} else {
		i := int(off % pageSize)
		for j := i; j < i+n; j++ {
			p.pageBits[j/64] &^= 1 << (j % 64)
		}
	}
}
