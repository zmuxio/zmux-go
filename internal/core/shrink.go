package core

import (
	"maps"
	"sync"
)

// shrinkCap retains headroom for the next burst. Shrink repeatedly after
// a large drop. Small allocations stay hot until pressure evicts them.
func shrinkCap(capacity, used, floor int) int {
	for capacity > floor && used <= capacity/4 {
		capacity = max(floor, capacity/2)
	}
	return capacity
}

func shrinkSlice[T any](s []T) []T {
	if n := shrinkCap(cap(s), len(s), 8); n < cap(s) {
		out := make([]T, len(s), n)
		copy(out, s)
		return out
	}
	return s
}

// recycle drops references and sizes scratch for the last actual workload,
// before resetting its length to zero for the next operation.
func recycle[T any](s []T) []T {
	// Multiple resets can follow a handoff. An already empty slice
	// gives no new information about the size of the last operation.
	if len(s) == 0 {
		return s
	}
	if n := shrinkCap(cap(s), len(s), 8); n < cap(s) {
		return make([]T, 0, n)
	}
	clear(s)
	return s[:0]
}

// fifo is a ring of pages. Only the page directory moves on a resize.
// Pages grow on demand so a lone ACK does not buy a page of samples.
const fifoPage = 32

// Full pages discarded by a shrinking directory can serve another
// burst. The key is a typed nil, so the pool never mixes element types.
// Only the fixed set of cursor and page types in this package creates keys.
var pagePools sync.Map

func pagePool[T any]() *sync.Pool {
	return storagePool[[fifoPage]T]()
}

func storagePool[T any]() *sync.Pool {
	key := (*T)(nil)
	if p, ok := pagePools.Load(key); ok {
		return p.(*sync.Pool)
	}
	p, _ := pagePools.LoadOrStore(key, &sync.Pool{New: func() any { return new(T) }})
	return p.(*sync.Pool)
}

type fifo[T any] struct {
	*fifoPages[T]
	n int
}

// Empty lane logs and ACK histories need no page directory.
type fifoPages[T any] struct {
	pages [][]T
	head  int
}

func (q *fifo[T]) at(i int) *T {
	x := q.head + i
	return &q.pages[(x/fifoPage)%len(q.pages)][x%fifoPage]
}

func (q *fifo[T]) resize(size int, reuse bool) {
	pages := make([][]T, size)
	// Copy only page headers, including spare pages within the new size.
	// A repeating ACK burst then reuses both sides of the page boundary.
	first := q.head / fifoPage
	q.head %= fifoPage
	for i := range min(size, len(q.pages)) {
		pages[i] = q.pages[(first+i)%len(q.pages)]
	}
	if reuse && size < len(q.pages) {
		pool := pagePool[T]()
		for i := size; i < len(q.pages); i++ {
			p := q.pages[(first+i)%len(q.pages)]
			if len(p) == fifoPage {
				// drop cleared all references in this inactive page.
				pool.Put((*[fifoPage]T)(p))
			}
		}
	}
	q.pages = pages
}

func (q *fifo[T]) push(v T) {
	if q.fifoPages == nil {
		q.fifoPages = new(fifoPages[T])
	}
	if q.head%fifoPage+q.n == len(q.pages)*fifoPage {
		q.resize(max(1, len(q.pages)*2), false)
	}
	x := q.head + q.n
	p := &q.pages[(x/fifoPage)%len(q.pages)]
	off := x % fifoPage
	if len(*p) == 0 && len(q.pages) > 1 {
		*p = pagePool[T]().Get().(*[fifoPage]T)[:]
	}
	if off >= len(*p) {
		*p = append((*p)[:off], v)
	} else {
		(*p)[off] = v
	}
	q.n++
}

func (q *fifo[T]) drop(n int) {
	if n == 0 {
		return
	}
	q.n -= n
	for n > 0 {
		p := q.pages[q.head/fifoPage]
		off := q.head % fifoPage
		k := min(n, fifoPage-off)
		clear(p[off : off+k])
		q.head = (q.head + k) % (len(q.pages) * fifoPage)
		n -= k
	}
	q.trim()
}

func (q *fifo[T]) trim() {
	if q.fifoPages == nil {
		return
	}
	if q.n == 0 {
		q.head = 0
	}
	if size := shrinkCap(len(q.pages), (q.head%fifoPage+q.n+fifoPage-1)/fifoPage, 2); size < len(q.pages) {
		q.resize(size, true)
	}
}

func (q *fifo[T]) pop() T {
	if q.n == 0 {
		var zero T
		return zero
	}
	v := *q.at(0)
	q.drop(1)
	return v
}

// Go maps don't shrink on delete. Track the high water mark including
// reserved growth space after a rebuild, so a single delete cannot cause
// another rebuild after a small fluctuation.
func (s *Session) trimStreams(pressure bool) {
	n := len(s.streams)
	target := shrinkCap(s.streamCapacity, n, 8)
	if pressure {
		target = n
	}
	if target >= s.streamCapacity {
		return
	}
	out := make(map[uint64]*Stream, target)
	maps.Copy(out, s.streams)
	s.streams, s.streamCapacity = out, target
}

// reclaim drops pages outside the occupied interval, including cached pages
// in an otherwise empty ring. Live entries stay at the same addresses.
func (q *fifo[T]) reclaim() {
	if q.n == 0 {
		q.fifoPages = nil
		return
	}
	used := (q.head%fifoPage + q.n + fifoPage - 1) / fifoPage
	if used < len(q.pages) {
		q.resize(used, false)
	}
}

// TrimIdleWriter drops only empty workspaces when the driver retires an
// idle writer. Other lanes may still be busy. Neither ACK evidence nor
// retained frames can be discarded merely because a writer is parked.
func (s *Session) TrimIdleWriter(pipe, lane uint64) {
	if len(s.events) == 0 {
		s.events = nil
	}
	p := s.pipe(pipe)
	if p == nil || p.out == nil {
		return
	}
	p.out.snd.sampleSpace.park(s, &p.out.snd.samples)
	if p.mp != nil {
		p.mp.deliverySpace.park(s, &p.mp.deliveryEnds)
	}
	if l := p.out.lane(lane); l != nil {
		if l.log.n == 0 && l.frozen == nil {
			l.log.release()
		}
		l.activitySpace.park(s, &l.activity)
		if l.answers.n == 0 {
			l.answers.reclaim()
		}
		if l.segs.n == 0 {
			l.segs.reclaim()
		}
	}
}

// A single pressure edge trims even stores that have not yet fallen below
// the normal low water mark. A batch owned by a carrier is never touched.
func (s *Session) trimPeak() {
	pagePools.Clear()
	s.trimStreams(true)
	if s.conn.rx.recvIndex != nil {
		n := s.conn.rx.spareCount
		s.conn.rx.spare, s.conn.rx.spareCount = nil, 0
		s.conn.rx.pricePieces(-int64(n) * piecesCost)
		if x := s.conn.rx.receiptSpare; x != nil {
			s.conn.rx.receiptSpare = nil
			s.conn.rx.receiptCost(-indexCost - int64(cap(x.runs))*runCost)
		}
	}
	if s.streamQueues != nil {
		for i := range s.acceptQ {
			s.acceptQ[i].reclaim()
		}
	}
	for _, p := range s.pipes {
		if p.out != nil {
			p.out.snd.sampleSpace.reclaim(s, &p.out.snd.samples)
			for _, l := range p.out.lanes {
				l.segs.reclaim()
				if l.log.n == 0 && l.frozen == nil {
					l.log.release()
				}
				l.answers.reclaim()
				l.activitySpace.reclaim(s, &l.activity)
			}
		}
		if p.mp != nil {
			p.mp.deliverySpace.reclaim(s, &p.mp.deliveryEnds)
		}
	}
	if m := s.mp; m != nil && len(m.gaps.refs) == 0 {
		m.gaps.refs = nil
	}
}
