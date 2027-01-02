package core

import (
	"container/heap"
	"container/list"
	"unsafe"
)

// One heap entry per nonempty receive FIFO. The arrival wins a tie at
// eviction time only, so changing the destination never rebuilds the heap.
type recvRank struct {
	size, order uint64
	index       int
	st          *Stream
	pending     *pendingFlow
}
type recvHeap []*recvRank

func (h *recvHeap) Len() int { return len(*h) }
func (h *recvHeap) Less(i, j int) bool {
	return (*h)[i].size > (*h)[j].size || (*h)[i].size == (*h)[j].size && (*h)[i].order < (*h)[j].order
}
func (h *recvHeap) Swap(i, j int) {
	(*h)[i], (*h)[j] = (*h)[j], (*h)[i]
	(*h)[i].index, (*h)[j].index = i+1, j+1
}
func (h *recvHeap) Push(v any) { q := v.(*recvRank); *h = append(*h, q); q.index = len(*h) }
func (h *recvHeap) Pop() any {
	i := len(*h) - 1
	q := (*h)[i]
	(*h)[i] = nil
	*h = (*h)[:i]
	q.index = 0
	return q
}

func pendingHead(items *list.List) *pendingItem {
	if first := items.Front(); first != nil {
		return first.Value.(*pendingItem)
	}
	return nil
}

func (d *dgramState) resize(q *recvRank, n, head uint64) {
	if p := q.pending.head(); p != nil {
		first := p.e.order
		if head == 0 || first < head {
			head = first
		}
	}
	d.recvSize = d.recvSize - q.size + n
	q.size, q.order = n, head
	switch {
	case head == 0:
		if q.index != 0 {
			heap.Remove(&d.largest, q.index-1)
		}
	case q.index == 0:
		heap.Push(&d.largest, q)
	default:
		heap.Fix(&d.largest, q.index-1)
	}
}

func (d *dgramState) order() uint64 { d.recvOrder++; return d.recvOrder }
func headOrder(items []receivedDgram) uint64 {
	if len(items) == 0 {
		return 0
	}
	return items[0].order
}

func (s *Session) overflow(st *Stream) {
	s.stats.DatagramReceiveDrops.QueueOverflow++
	if st != nil {
		st.x().dgDropped++
	}
	s.dropRecv(1)
}

// trimRecvBytes evicts from the largest destination until receive_bytes
// holds. An arrival that is alone stays: its payload fits by itself.
func (s *Session) trimRecvBytes(arrival *recvRank, cost uint64) {
	d := s.dg
	for d.recvSize > max(s.cfg.DgramRecvSize, cost) {
		q := d.largest[0]
		if arrival.size == q.size {
			q = arrival
		}
		s.evictReceive(q)
		s.overflow(q.st)
	}
}

func (s *Session) evictReceive(q *recvRank) {
	if p := q.pending.head(); p != nil && p.e.order == q.order {
		s.removePending(p, true)
	} else if q.st != nil {
		s.dropReceivedDatagram(q.st.dg.pop(s.dg))
	} else {
		s.dropReceivedDatagram(s.dg.popRecv())
	}
}

func (d *dgramState) readyEntries(q *recvRank) []receivedDgram {
	if q.st != nil {
		return q.st.dg.q
	}
	if q == &d.session {
		return d.recv
	}
	return nil
}

func (s *Session) trimDestination(q *recvRank, cost uint64) {
	limit, bytes := s.cfg.DgramStreamQ, s.cfg.DgramStreamSize
	d := s.dg
	if q == nil || d == nil {
		panic("zmux: missing datagram receive destination")
	}
	if q == &d.session {
		limit, bytes = s.cfg.DgramRecvQ, 0
	}
	n := len(d.readyEntries(q))
	if pending := q.pending; pending != nil {
		n += pending.items.Len()
	}
	for n > 1 && (limit > 0 && n > limit || bytes > 0 && q.size > bytes) {
		s.evictReceive(q)
		s.overflow(q.st)
		n--
	}
	s.trimRecvBytes(q, cost)
}

// Held and limiter queues have two orders: per destination for admission,
// and global for expiry or delivery to the limiter. A ticket outside the
// lock carries only the length and identity, never the payload.
type pendingFlow struct {
	*recvRank
	id    uint64
	items list.List
	held  bool
}

func (f *pendingFlow) head() *pendingItem {
	if f == nil {
		return nil
	}
	return pendingHead(&f.items)
}

type pendingItem struct {
	flow          *pendingFlow
	local, global *list.Element
	e             receivedDgram
	seq           uint64
	until         Time
	channel       bool
}

type PendingDatagram struct {
	Expires Time
	item    *pendingItem
	n       int
}

func (p *PendingDatagram) Len() int { return p.n }

// Charge both the pending ticket (including its embedded datagram) and
// the ready queue slot so delivery needs no additional grant.
const receiveEntryCost = int64(unsafe.Sizeof(pendingItem{}) + 2*unsafe.Sizeof(list.Element{}) +
	unsafe.Sizeof(pendingFlow{}) + unsafe.Sizeof(receivedDgram{}) + unsafe.Sizeof(Time(0)))

// DatagramReceiveCost is the charge of n bytes waiting for the session,
// the same as in its own receive queues.
func DatagramReceiveCost(n int) uint64 { return uint64(n) + uint64(receiveEntryCost) }

// cost is what the datagram takes of receive_bytes and of its stream's
// share, so that empty payloads cannot pile up either.
func (p receivedDgram) cost() uint64 { return DatagramReceiveCost(len(p.data)) }

func (s *Session) stageReceive(st *Stream, id, seq uint64, e receivedDgram, until Time, ch bool) {
	d := s.dg
	held := until != 0
	if uint64(len(e.data)) > s.cfg.DgramRecvSize {
		s.dropReceivedDatagram(e)
		s.overflow(st)
		return
	}
	var f *pendingFlow
	if held {
		if d.heldIDs == nil {
			d.heldIDs = make(map[uint64]*pendingFlow)
		}
		f = d.heldIDs[id]
	} else {
		if d.limited == nil {
			d.limited = make(map[*Stream]*pendingFlow)
		}
		f = d.limited[st]
	}
	if f == nil {
		f = &pendingFlow{id: id, held: held}
		switch {
		case held:
			f.recvRank = new(recvRank)
		case st == nil:
			f.recvRank = &d.session
		default:
			if st.dg == nil {
				st.dg = new(streamDgrams)
				st.dg.st = st
			}
			f.recvRank = &st.dg.recvRank
		}
		f.pending = f
		if held {
			d.heldIDs[id] = f
		} else {
			d.limited[st] = f
		}
	}
	if e.order == 0 {
		e.order, e.at = d.order(), s.now
	}
	item := &pendingItem{flow: f, e: e, seq: seq, until: until, channel: ch}
	item.local = f.items.PushBack(item)
	if held {
		item.global = d.held.PushBack(item)
		d.window.set(seq, true)
	} else {
		item.global = d.requests.PushBack(item)
	}
	d.resize(f.recvRank, f.size+e.cost(), headOrder(d.readyEntries(f.recvRank)))
	s.trimDestination(f.recvRank, e.cost())
}

func (s *Session) removePending(p *pendingItem, drop bool) receivedDgram {
	d, f, e := s.dg, p.flow, p.e
	f.items.Remove(p.local)
	if f.held {
		d.held.Remove(p.global)
		d.window.set(p.seq, false)
	} else if p.global != nil {
		d.requests.Remove(p.global)
	}
	if f.items.Len() == 0 {
		f.pending = nil
		if f.held {
			delete(d.heldIDs, f.id)
		} else {
			delete(d.limited, f.st)
		}
	}
	d.resize(f.recvRank, f.size-e.cost(), headOrder(d.readyEntries(f.recvRank)))
	*p = pendingItem{}
	if drop {
		s.dropReceivedDatagram(e)
	}
	return e
}

func (s *Session) TakeLimitedDatagrams(dst []PendingDatagram) []PendingDatagram {
	if d := s.dg; d != nil {
		for d.requests.Len() > 0 {
			item := d.requests.Remove(d.requests.Front()).(*pendingItem)
			item.global = nil
			dst = append(dst, PendingDatagram{item: item, n: len(item.e.data)})
		}
	}
	return dst
}

// DeliverDatagram consumes a limiter ticket once. Eviction invalidates it.
func (s *Session) DeliverDatagram(p PendingDatagram, drop bool) bool {
	item := p.item
	if item == nil || item.flow == nil {
		return false
	}
	st, seq := item.flow.st, item.seq
	e := s.removePending(item, drop)
	if drop {
		s.stats.DatagramsDroppedLimit++
		s.stats.DatagramReceiveDrops.Limiter++
		return false
	}
	if s.feat.Family && s.duplicateDatagram(seq) {
		s.dropReceivedDatagram(e)
		return false
	}
	e.expires = p.Expires
	ok := s.queueDatagram(st, e)
	if ok && s.feat.Family {
		s.dg.window.set(seq, true)
	}
	return ok
}

func (s *Session) releaseHeld(st *Stream) {
	if s.dg == nil {
		return
	}
	f := s.dg.heldIDs[st.id]
	for p := f.head(); p != nil; p = f.head() {
		s.countReceived(p.channel)
		seq := p.seq
		e := s.removePending(p, false)
		s.receivedDatagram(st, seq, e)
	}
}
func (s *Session) dropHeld(p *pendingItem) {
	s.removePending(p, true)
	s.dropRecv(1)
}

func (q *streamDgrams) shrink(d *dgramState, n uint64) {
	if q.detached {
		q.size -= n
		return
	}
	d.resize(&q.recvRank, q.size-n, headOrder(q.q))
}
