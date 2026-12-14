package core

import "unsafe"

// Each outstanding STREAM can add at most one interval to the ACK set.
// Parts split by the carrier stay adjacent and are acknowledged in order
// on one lane. Reserve before selection so ACK processing needs no grant.
type ackStorage struct {
	pending int
	seed    [inlineSegments + 1]rng
	dir     [1][]rng
}

const (
	ackHeaderCost = int64(unsafe.Sizeof([]rng(nil)))
	ackChunkCost  = int64(unsafe.Sizeof([seqChunk]rng{})) + ackHeaderCost
)

func (m *mpSend) ackCost() int64 {
	if q := &m.acked.q; q.fixed && cap(q.cs) > 1 {
		return int64(cap(q.cs)) * ackChunkCost
	}
	return 0
}

// The directory owns every chunk, including spares after the live prefix.
// Return them only after copying any surviving ranges into the seed.
func (m *mpSend) releaseAckPages() int64 {
	cost := m.ackCost()
	if cost != 0 {
		cs := m.acked.q.cs
		pool := storagePool[[seqChunk]rng]()
		for _, c := range cs[:cap(cs)] {
			pool.Put((*[seqChunk]rng)(c[:seqChunk]))
		}
	}
	return cost
}

// Pack in order. A full directory may still contain many partial
// chunks after holes merged. The spare headers own the unused chunks.
func (m *mpSend) packAckIndex() {
	q := &m.acked.q
	if !q.fixed || len(q.cs) < cap(q.cs) || len(q.cs) < 2 {
		return
	}
	dest := 0
	for i := range q.cs {
		c := q.cs[i]
		if dest < i {
			n := min(seqChunk-len(q.cs[dest]), len(c))
			q.cs[dest] = append(q.cs[dest], c[:n]...)
			c = c[:copy(c, c[n:])]
			q.cs[i] = c
			if len(q.cs[dest]) == seqChunk {
				dest++
			}
		}
		if i > dest && len(c) > 0 {
			q.cs[dest], q.cs[i] = c, q.cs[dest][:0]
		}
		if len(q.cs[dest]) == seqChunk {
			dest++
		}
	}
	q.cs = q.cs[:(q.n+seqChunk-1)/seqChunk]
}

// Keep one additional place for the contiguous prefix. A repair at
// the first hole must always be able to run, including when all slots
// for out-of-order data are occupied and the host is full.
func (st *Stream) planAck(w *recWriter, off, n uint64) (slot, ok bool) {
	if !w.retain || n == 0 || !st.snd.indexFunded {
		return false, true
	}
	m := st.snd.mpState()
	if !m.acked.q.fixed {
		m.dir[0] = m.seed[:0]
		m.acked.q = seq[rng]{cs: m.dir[:0], fixed: true}
	}
	if off <= m.acked.prefix() {
		return false, true
	}
	return true, st.ackRoom()
}

// Keep the external array at most half full so a directory compaction
// leaves room for splits. The seed belongs to the fixed direction index.
func (st *Stream) ackRoom() bool {
	m := st.snd.mpState()
	q := &m.acked.q
	need := q.n + m.pending + 1
	if need <= inlineSegments || need <= (cap(q.cs)-1)*seqChunk/2 {
		return true
	}
	// Keep existing chunks in place. Fund all new chunks and the entire
	// replacement directory while the old directory is still reachable.
	pages := 2 * cap(q.cs)
	kept := cap(q.cs)
	if kept == 1 {
		kept = 0 // the seed is part of the direction, not a full chunk
	}
	oldHeaders := int64(kept) * ackHeaderCost
	if !st.snd.q.budget.adjust(int64(pages-kept)*ackChunkCost + oldHeaders) {
		return false
	}
	headers := make([][]rng, pages)
	copy(headers, q.cs[:kept])
	pool := storagePool[[seqChunk]rng]()
	for i := kept; i < pages; i++ {
		headers[i] = pool.Get().(*[seqChunk]rng)[:0]
	}
	if kept == 0 && len(q.cs) != 0 {
		headers[0] = append(headers[0], q.cs[0]...)
	}
	q.cs = headers[:len(q.cs)]
	st.snd.q.budget.adjust(-oldHeaders)
	return true
}

func (st *Stream) finishAckSlot(d *frameDesc) {
	m := st.snd.mps
	if d.ackSlot {
		d.ackSlot = false
		m.pending--
	}
	q := &m.acked.q
	if q.fixed && m.pending == 0 && q.n <= inlineSegments && cap(q.cs) > 1 {
		v := m.seed[:0]
		for _, c := range q.cs {
			v = append(v, c...)
		}
		cost := m.releaseAckPages()
		m.dir[0] = v
		q.cs = m.dir[:min(q.n, 1)]
		st.snd.q.budget.adjust(-cost)
	}
}

func (s *Session) cancelAckSlot(d *frameDesc) {
	if d.ackSlot && s.state != StateClosed {
		if st := s.sendOf(d); st != nil {
			st.finishAckSlot(d)
		}
	}
}
