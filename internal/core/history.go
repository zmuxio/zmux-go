package core

import (
	"sync"
	"unsafe"
)

// Each of two independent paths can dispatch a complete first page at
// zero headroom. Extra pages and larger batches never use either floor.
// A batch owns the lane until its last frozen part has been submitted.
type historyFunding struct {
	base, growth *budgetAllowance
}

const (
	historyPageCost      = int64(unsafe.Sizeof(historyPage{}))
	historyEntryCost     = int64(unsafe.Sizeof(recDesc{}))
	historyUnit          = int64(unsafe.Sizeof(historyStore{})) + historyPageCost + 2*fifoPage*historyEntryCost
	historySchedulerCost = int64(unsafe.Sizeof(prefixScheduler{}))
	historyFloor         = 2*historyUnit + historySchedulerCost
)

type historyPage struct {
	next    *historyPage
	entries [fifoPage]retained
}

var historyPool = sync.Pool{New: func() any { return new(historyPage) }}

// A segmented lane log needs no growing directory. ACK, retirement and
// estimator scans walk forward. The finger makes each scan linear.
type historyLog struct {
	*historyStore
	n     int
	trial uint64 // bytes of measurement copies
}
type historyStore struct {
	base, growth        *budgetAllowance
	first, last, finger *historyPage
	head, pages, index  int
	chargeAt            int
	remap               []recDesc // selection and layout remapping, equal halves
}

func (q *historyLog) at(i int) *retained {
	x := q.head + i
	page := x / fifoPage
	switch page {
	case 0:
		return &q.first.entries[x%fifoPage]
	case q.pages - 1:
		return &q.last.entries[x%fifoPage]
	}
	if q.finger == nil || page < q.index {
		q.finger, q.index = q.first, 0
	}
	for q.index < page {
		q.finger = q.finger.next
		q.index++
	}
	return &q.finger.entries[x%fifoPage]
}

// A resend can split or combine entries. Keep the cursor on a partial
// entry and wrap on a miss if streams were replayed out of order.
func (q *historyLog) resendEnd(id, lo, hi uint64, scan bool) uint64 {
	if q.n == 0 {
		return lo
	}
	at, count := q.chargeAt, q.n
	if !scan {
		count = 1
	}
	for range count {
		if at == q.n {
			at = 0
		}
		d := &q.at(at).d
		at++
		if d.trial || !d.reinjected || d.kind != dStream || d.id != id || d.off > lo || d.off+d.n <= lo {
			continue
		}
		q.chargeAt = at
		if hi < d.off+d.n {
			q.chargeAt--
		}
		return min(hi, d.off+d.n)
	}
	return lo
}

func (q *historyLog) start(h *historyFunding) bool {
	var base, growth *budgetAllowance
	if h != nil {
		base, growth = h.base, h.growth
		if base.available.Load() < historyUnit {
			base = growth
		}
		if !base.adjust(historyUnit) {
			return false
		}
	}
	first := historyPool.Get().(*historyPage)
	q.historyStore = &historyStore{base: base, growth: growth, first: first, last: first, pages: 1, remap: make([]recDesc, 2*fifoPage)}
	return true
}

// Preflight before selecting a frame. All new pages plus both halves of
// the replacement remap buffer are acquired in one grant, while the old remap is
// still live. The old capacity returns only after its last reference moves.
func (w *recWriter) historyRoom(n int) bool {
	if !w.retain || n <= 0 {
		return true
	}
	q := w.history
	if q.historyStore == nil && !q.start(w.funding) {
		return false
	}
	missing := max(0, (q.head+q.n+n+fifoPage-1)/fifoPage-q.pages)
	size := len(q.remap) / 2
	next := 0
	if n > size {
		next = max(n, 2*size)
	}
	if missing != 0 || next != 0 {
		if !q.growth.adjust(int64(missing)*historyPageCost + int64(2*next)*historyEntryCost) {
			return false
		}
		for range missing {
			q.last.next = historyPool.Get().(*historyPage)
			q.last = q.last.next
			q.pages++
		}
		if next != 0 {
			dst := make([]recDesc, 2*next)
			copy(dst, w.descs)
			q.remap = dst
			w.descs = dst[:len(w.descs):next]
			q.growth.adjust(-int64(2*size) * historyEntryCost)
			return true
		}
	}
	w.descs = q.remap[:len(w.descs):size]
	return true
}

func (q *historyLog) commit(v retained) *retained {
	entry := q.at(q.n)
	*entry = v
	q.n++
	if v.d.trial {
		q.trial += v.d.n
	}
	return entry
}

func (q *historyLog) drop(n int) {
	// Acknowledging ABANDON can retire this lane and release its entire log.
	if n == 0 || q.historyStore == nil {
		return
	}
	q.head += n
	q.n -= n
	q.chargeAt = max(0, q.chargeAt-n)
	q.finger = nil
	var freed int64
	for q.head >= fifoPage && q.pages > 1 {
		old := q.first
		q.first = old.next
		old.next = nil
		historyPool.Put(old)
		freed += historyPageCost
		q.pages--
		q.head -= fifoPage
	}
	if q.n == 0 {
		q.head = 0
	}
	q.growth.adjust(-freed)
}

// A minimum page on a prepaid path has no shared charge.
func (q *historyLog) optional() bool {
	return q.historyStore != nil && q.growth != nil && (q.base == q.growth || q.pages > 1 || len(q.remap) > 2*fifoPage)
}

func (q *historyLog) release() {
	if q.historyStore == nil {
		return
	}
	base, growth := q.base, q.growth
	extra := int64(q.pages-1)*historyPageCost + int64(len(q.remap)-2*fifoPage)*historyEntryCost
	for p := q.first; p != nil; {
		next := p.next
		p.next = nil
		historyPool.Put(p)
		p = next
	}
	*q = historyLog{}
	growth.adjust(-extra)
	base.adjust(-historyUnit)
}
func (s *Session) releaseHistory(p *Pipe) {
	if p.out == nil {
		return
	}
	for _, l := range p.out.lanes {
		if l.prefixCount != 0 {
			for i := range l.log.n {
				s.unlinkOriginal(l.log.at(i))
			}
		}
		l.prefixCount = 0
		for i := range l.log.n {
			s.cancelAckSlot(&l.log.at(i).d)
		}
		l.log.release()
	}
}

// Prepay a cursor for the first sample and grow by whole pages.
// Two directory headers per page also fund
// replacement while the old directory is still reachable.
type ackSpace[T any] struct {
	*ackCursor[T]
}

// The fixed cursor is only needed after the first eliciting handoff.
// An empty queue can drop it on idle without keeping per-pipe arrays.
type ackCursor[T any] struct {
	store  fifoPages[T]
	paid   uint64
	idle   bool
	one    [1]T
	inline [1][]T
}

func (a *ackSpace[T]) price(pages int) uint64 {
	return uint64(unsafe.Sizeof(ackCursor[T]{})) + uint64(pages)*uint64(unsafe.Sizeof([fifoPage]T{})+2*unsafe.Sizeof([]T(nil)))
}

func (a *ackSpace[T]) push(s *Session, q *fifo[T], value T) bool {
	if s == nil || s.cfg.Budget == nil {
		q.push(value)
		return true
	}
	if a.ackCursor == nil {
		if !s.fundObservation(a.price(0)) {
			return false
		}
		a.ackCursor = storagePool[ackCursor[T]]().Get().(*ackCursor[T])
		a.paid = a.price(0)
		a.inline[0] = a.one[:]
		a.store.pages = a.inline[:]
		q.fifoPages = &a.store
		a.one[0] = value
		q.n = 1
		return true
	}
	a.idle = false
	if a.paid == a.price(0) {
		if !s.fundObservation(a.price(1) - a.paid) {
			return false
		}
		a.paid = a.price(1)
		page := pagePool[T]().Get().(*[fifoPage]T)
		page[0] = a.one[0]
		clear(a.one[:])
		a.inline[0] = page[:]
	} else if q.head%fifoPage+q.n == len(q.pages)*fifoPage {
		next := a.price(2 * len(q.pages))
		if !s.fundObservation(next - a.paid) {
			return false
		}
		a.paid = next
		q.resize(2*len(q.pages), false)
		// The inline directory must not pin a page after a later shrink.
		a.inline[0] = nil
	}
	q.push(value)
	return true
}

// The ring trims large bursts on drop. Keep its remaining pages funded
// across short gaps until the writer parks or the budget needs the space.
func (a *ackSpace[T]) settle(s *Session, q *fifo[T]) {
	if a.ackCursor == nil {
		return
	}
	// A lone bootstrap ACK never needs a page or a lasting reservation.
	if q.n == 0 && (a.paid == a.price(0) || a.idle || s.underPressure()) {
		a.release(s, q)
		return
	}
	if a.paid != a.price(0) {
		before := a.paid
		a.paid = a.price(len(q.pages))
		s.refundObservation(before - a.paid)
	}
}

// The final ACK may arrive after the writer has already retired.
func (a *ackSpace[T]) park(s *Session, q *fifo[T]) {
	if q.n == 0 {
		a.release(s, q)
	} else if a.ackCursor != nil {
		a.idle = true
	}
}

func (a *ackSpace[T]) reclaim(s *Session, q *fifo[T]) {
	if q.n == 0 {
		a.release(s, q)
		return
	}
	q.reclaim()
	a.settle(s, q)
}

// Detach both the directory and its cursor before refunding. Retirement
// can discard live entries, unlike a normal drop which has cleared them.
func (a *ackSpace[T]) release(s *Session, q *fifo[T]) {
	c := a.ackCursor
	*q = fifo[T]{}
	if c == nil {
		return
	}
	a.ackCursor = nil
	paid := c.paid
	if !s.underPressure() {
		if paid != a.price(0) {
			pool := pagePool[T]()
			for _, page := range c.store.pages {
				if len(page) == fifoPage {
					clear(page)
					pool.Put((*[fifoPage]T)(page))
				}
			}
		}
		*c = ackCursor[T]{}
		storagePool[ackCursor[T]]().Put(c)
	}
	s.refundObservation(paid)
}

func (s *Session) releaseAckStorage(p *Pipe) {
	s.releaseDatagramEvidence(p)
	if a := p.mp; a != nil {
		a.replyAck = nil
		releaseObservations(s, &a.pingEnds)
		a.pingThrough, a.combinedPings = 0, 0
	}
	if p.out == nil {
		return
	}
	ps := &p.out.snd
	releaseObservations(s, &p.path().re.samples)
	ps.sampleSpace.release(s, &ps.samples)
	ps.deliverySpace.release(s, &ps.deliveryEnds)
	for _, l := range p.out.lanes {
		l.activitySpace.release(s, &l.activity)
	}
}
