package core

import (
	"math/bits"
	"unsafe"
)

// One bit per position. Offset keys are absolute so sliding a window
// never moves a page or aliases an outstanding loan.
const pageSize = 1024

type pageBits [pageSize / 64]uint64

type bitWords []uint64

func (b bitWords) has(i int) bool                 { return b[i/64]&(1<<(i%64)) != 0 }
func (b *pageBits) has(i int) bool                { return bitWords(b[:]).has(i) }
func (b *pageBits) mark(i, end int, set bool) int { return bitWords(b[:]).mark(i, end, set) }
func (b *pageBits) run(i int) int                 { return bitWords(b[:]).run(i) }

// mark counts previously clear bits and optionally sets them.
func (b bitWords) mark(i, end int, set bool) int {
	n := 0
	for i < end {
		next := min(end, (i/64+1)*64)
		mask := (uint64(1)<<(next-i) - 1) << (i % 64)
		n += bits.OnesCount64(mask &^ b[i/64])
		if set {
			b[i/64] |= mask
		}
		i = next
	}
	return n
}

func (b bitWords) run(i int) int {
	start := i
	for i < len(b)*64 {
		word := b[i/64] | (uint64(1)<<(i%64) - 1)
		if word != ^uint64(0) {
			return i/64*64 + bits.TrailingZeros64(^word) - start
		}
		i = (i/64 + 1) * 64
	}
	return i - start
}

// The receipt history can outlive the payload (STOP, RESET). Fold
// complete runs into end so its cost depends only on outstanding holes.
type receiptIndex struct {
	memory *recvMemory
	*receiptDetail
	extra []uint64
}
type receiptDetail struct {
	pages       map[uint64]*pageBits
	runs        []rng
	high, total uint64
}

func (r *receivedRanges) visit(lo, hi uint64, set bool) uint64 {
	var fresh uint64
	for lo = max(lo, r.end); lo < hi; {
		key := lo / pageSize
		end := min(hi, (key+1)*pageSize)
		b := r.sparse.pages[key]
		if b == nil && set {
			if m := r.sparse.memory; m != nil {
				m.ensureIndex()
				if !m.account.memory.adjust(receiptMetadata) {
					m.refused = true
					return fresh
				}
				m.pageMeta += receiptMetadata
			}
			b = new(pageBits)
			r.sparse.pages[key] = b
		}
		if b == nil {
			fresh += end - lo
		} else {
			fresh += uint64(b.mark(int(lo%pageSize), int(end-key*pageSize), set))
		}
		lo = end
	}
	return fresh
}

// Charge the directory and the actual capacity of the interval vector.
// An empty session can retain one warm vector, still charged to its
// workspace, until pressure or close.
func (m *recvMemory) receiptCost(delta int64) bool {
	if m == nil {
		return true
	}
	m.ensureIndex()
	if !m.account.memory.adjust(delta) {
		m.refused = true
		return false
	}
	m.pageMeta += uint64(delta)
	return true
}

const smallIndexCost = int64(unsafe.Sizeof(receiptIndex{}))
const indexCost = smallIndexCost + int64(unsafe.Sizeof(receiptDetail{}))
const runCost = int64(unsafe.Sizeof(rng{}))

func (r *receivedRanges) freeIndex() {
	if x := r.sparse; x != nil {
		r.sparse = nil
		if x.receiptDetail == nil {
			x.memory.receiptCost(-smallIndexCost - int64(len(x.extra))*8)
			return
		}
		x.refund(len(x.pages))
		m := x.memory
		if m != nil && x.pages == nil && !m.pressure && m.receiptSpare == nil && m.account != nil && m.account.memory != nil && !m.account.memory.b.Pressure() {
			x.runs = x.runs[:0]
			m.receiptSpare = x
			return
		}
		m.receiptCost(-indexCost - int64(cap(x.runs))*runCost)
	}
}

// A reordered record can cover many pages. Keep whole intervals until
// holes would make their descriptors more expensive than a bitmap.
func (r *receivedRanges) addRun(lo, hi uint64) (uint64, bool) {
	x := r.sparse
	v := x.runs
	lo = max(lo, r.end)
	i := 0
	for i < len(v) && v[i].hi < lo {
		i++
	}
	j := i
	fresh := hi - lo
	a, z := lo, hi
	for j < len(v) && v[j].lo <= hi {
		fresh -= min(hi, v[j].hi) - max(lo, v[j].lo)
		a, z = min(a, v[j].lo), max(z, v[j].hi)
		j++
	}
	switch {
	case a == r.end:
		r.end = z
		v = v[:copy(v, v[j:])]
	case i < j:
		v[i] = rng{a, z}
		v = v[:i+1+copy(v[i+1:], v[j:])]
	default:
		// Switch on density, not a fixed run count. A few dozen
		// reordered records can span thousands of otherwise full pages.
		if len(v) >= 8 && max(x.high, hi)-r.end <= uint64(len(v))*pageSize {
			return 0, false
		}
		if len(v) == cap(v) {
			next := max(1, cap(v)*2)
			if !x.memory.receiptCost(int64(next) * runCost) {
				return 0, true
			}
			grown := make([]rng, len(v), next)
			copy(grown, v)
			x.memory.receiptCost(-int64(cap(v)) * runCost)
			v = grown
		}
		v = append(v, rng{})
		copy(v[i+1:], v[i:])
		v[i] = rng{a, z}
	}
	x.high = max(x.high, hi)
	x.total += fresh
	x.runs = v
	if len(v) == 0 {
		r.freeIndex()
	}
	return fresh, true
}

func (x *receiptIndex) refund(n int) {
	if m := x.memory; m != nil && n > 0 {
		cost := int64(n) * receiptMetadata
		m.pageMeta -= uint64(cost)
		m.account.memory.adjust(-cost)
	}
}

func (r *receivedRanges) add(lo, hi uint64, m *recvMemory) uint64 {
	if lo >= hi || hi <= r.end {
		return 0
	}
	if r.sparse == nil {
		if lo <= r.end && r.near == 0 {
			n := hi - r.end
			r.end = hi
			return n
		}
		if hi-r.end <= 64 {
			mask := bitRange(max(lo, r.end)-r.end, hi-r.end)
			n := bits.OnesCount64(mask &^ r.near)
			r.near |= mask
			advance := bits.TrailingZeros64(^r.near)
			r.near >>= advance
			r.end += uint64(advance)
			return uint64(n)
		}
	}
	if r.sparse == nil || r.sparse.receiptDetail == nil {
		mask := r.localBits()
		if hi-r.end <= pageSize {
			n := mask.mark(int(max(lo, r.end)-r.end), int(hi-r.end), true)
			advance := mask.run(0)
			mask = mask.shift(-advance)
			size := (mask.size() + 63) / 64
			if size <= 1 {
				r.freeIndex()
			} else {
				if r.sparse == nil {
					if !m.receiptCost(smallIndexCost) {
						return 0
					}
					r.sparse = &receiptIndex{memory: m}
				}
				x := r.sparse
				if size-1 > len(x.extra) {
					if !m.receiptCost(int64(size-1) * 8) {
						return 0
					}
					m.receiptCost(-int64(len(x.extra)) * 8)
					x.extra = make([]uint64, size-1)
				}
				copy(x.extra, mask[1:])
			}
			r.near = mask[0]
			r.end += uint64(advance)
			return uint64(n)
		}
		var x *receiptIndex
		if m != nil && m.recvIndex != nil && m.receiptSpare != nil {
			x, m.receiptSpare = m.receiptSpare, nil
		} else {
			if !m.receiptCost(indexCost) {
				return 0
			}
			x = &receiptIndex{memory: m, receiptDetail: new(receiptDetail)}
		}
		x.total, x.high = r.total(), r.highest()
		r.freeIndex()
		r.sparse = x
		if mask.size() > 64 {
			x.pages = make(map[uint64]*pageBits)
			for i, word := range mask {
				for word != 0 {
					pos := r.end + uint64(64*i+bits.TrailingZeros64(word))
					r.visit(pos, pos+1, true)
					word &= word - 1
				}
			}
			r.near = 0
			m.receiptCost(-int64(cap(x.runs)) * runCost)
			x.runs = nil
		}
	}
	x := r.sparse
	if x.pages == nil {
		if r.near == 0 {
			if added, ok := r.addRun(lo, hi); ok {
				return added
			}
		}
		x.pages = make(map[uint64]*pageBits)
		for _, run := range x.runs {
			r.visit(run.lo, run.hi, true)
		}
		m.receiptCost(-int64(cap(x.runs)) * runCost)
		x.runs = nil
		for r.near != 0 {
			pos := r.end + uint64(bits.TrailingZeros64(r.near))
			r.visit(pos, pos+1, true)
			r.near &= r.near - 1
		}
	}
	n := r.visit(lo, hi, true)
	x.total += n
	x.high = max(x.high, hi)
	if lo <= r.end {
		for r.end < x.high {
			k := r.end / pageSize
			b := x.pages[k]
			if b == nil {
				break
			}
			r.end += uint64(b.run(int(r.end % pageSize)))
			if r.end%pageSize != 0 || r.end == k*pageSize {
				break
			}
			delete(x.pages, k)
			x.refund(1)
		}
		if r.end == x.high {
			r.freeIndex()
		}
	}
	return n
}

func (r *receivedRanges) localBits() (b packedMask) {
	b[0] = r.near
	if r.sparse != nil {
		copy(b[1:], r.sparse.extra)
	}
	return b
}
func (r *receivedRanges) highest() uint64 {
	if r.sparse != nil && r.sparse.receiptDetail == nil {
		b := r.localBits()
		return r.end + uint64(b.size())
	}
	if r.sparse != nil {
		return r.sparse.high
	}
	return r.end + uint64(bits.Len64(r.near))
}
func (r *receivedRanges) total() uint64 {
	if r.sparse != nil && r.sparse.receiptDetail == nil {
		return r.covered(0, r.highest())
	}
	if r.sparse != nil {
		return r.sparse.total
	}
	return r.end + uint64(bits.OnesCount64(r.near))
}
func (r *receivedRanges) covered(lo, hi uint64) uint64 {
	if lo >= hi {
		return 0
	}
	if r.sparse == nil {
		return min(hi, r.end) - min(lo, r.end) + uint64(bits.OnesCount64(r.near&bitRange(max(lo, r.end)-r.end, max(hi, r.end)-r.end)))
	}
	if r.sparse.receiptDetail == nil {
		mask := r.localBits()
		i := int(min(pageSize, max(lo, r.end)-r.end))
		j := int(min(pageSize, max(hi, r.end)-r.end))
		return min(hi, r.end) - min(lo, r.end) + uint64(j-i-mask.mark(i, j, false))
	}
	if x := r.sparse; x.pages == nil {
		n := min(hi, r.end) - min(lo, r.end)
		for _, run := range x.runs {
			if run.lo >= hi {
				break
			}
			if run.hi > lo {
				n += min(run.hi, hi) - max(lo, run.lo)
			}
		}
		return n
	}
	// RESET can cover an entire advertised window, including huge
	// holes. Visit only allocated pages for a wide query.
	if (hi-lo)/pageSize > uint64(len(r.sparse.pages)) {
		n := min(hi, r.end) - min(lo, r.end)
		for k, b := range r.sparse.pages {
			start := k * pageSize
			a, z := max(start, lo, r.end), min(start+pageSize, hi)
			if a < z {
				n += z - a - uint64(b.mark(int(a-start), int(z-start), false))
			}
		}
		return n
	}
	return hi - lo - r.visit(lo, hi, false)
}

type payloadPage struct {
	pageBits
	buf *Buf
	n   int
}
type payloadPages map[uint64]*payloadPage

// History can survive STOP and payload disposal. Charge its bitmap
// separately and retire it as soon as the contiguous prefix catches up.
const (
	receiptMetadata = 192
	pageMetadata    = 320
)

func (pages payloadPages) insert(m *recvMemory, off uint64, data []byte) uint64 {
	var added uint64
	for len(data) > 0 {
		k, i := off/pageSize, int(off%pageSize)
		page := pages[k]
		if page == nil {
			a := m.account.memory
			if !a.adjust(pageSize + pageMetadata) {
				m.refused = true
				break
			}
			b := GetRecvBuf(pageSize)
			b.memory.Store(a)
			m.accountFor(b)
			page = &payloadPage{buf: b}
			pages[k] = page
			m.queued += pageSize
			m.pageMeta += pageMetadata
		}
		n := min(len(data), pageSize-i)
		fresh := page.mark(i, i+n, false)
		if fresh == n {
			copy(page.buf.B[i:], data[:n])
		} else if fresh != 0 {
			for j, v := range data[:n] {
				if !page.has(i + j) {
					page.buf.B[i+j] = v
				}
			}
		}
		page.mark(i, i+n, true)
		page.n += fresh
		added += uint64(fresh)
		off += uint64(n)
		data = data[n:]
	}
	m.live += added
	return added
}

func (pages payloadPages) drop(m *recvMemory, k uint64) {
	p := pages[k]
	delete(pages, k)
	p.buf.Unref()
	m.account.memory.adjust(-pageMetadata)
	m.pageMeta -= pageMetadata
	m.queued -= pageSize
}

// Switch while the old index still fits its inline seed. Fund the
// destination before unlinking any source, including shared input roots.
func (rb *recvBuf) pageOut() bool {
	m := rb.memory
	pages := make(payloadPages)
	for _, c := range rb.ps.cs {
		for _, p := range c {
			if pages.insert(m, p.off, p.data()) != uint64(p.n) {
				for k, q := range pages {
					m.live -= uint64(q.n)
					pages.drop(m, k)
				}
				m.refused = false
				return false
			}
		}
	}
	for _, c := range rb.ps.cs {
		for _, p := range c {
			rb.drop(p)
		}
	}
	rb.ps.pages = pages
	clear(rb.ps.seed[:])
	rb.ps.cs = nil
	rb.ps.n = 0
	return true
}

func (rb *recvBuf) removePageRange(lo, hi uint64) uint64 {
	pages := rb.ps.pages
	var removed uint64
	for k, p := range pages {
		base := k * pageSize
		start, end := max(lo, base), min(hi, base+pageSize)
		if start >= end {
			continue
		}
		n := p.n
		if start != base || end != base+pageSize {
			for j := int(start - base); j < int(end-base); j++ {
				if p.has(j) {
					p.pageBits[j/64] &^= 1 << (j % 64)
					p.n--
				}
			}
			n -= p.n
		} else {
			p.n = 0
		}
		removed += uint64(n)
		if p.n == 0 {
			pages.drop(rb.memory, k)
		}
	}
	rb.ps.bytes -= removed
	rb.memory.live -= removed
	if len(pages) == 0 {
		rb.recyclePieces()
	}
	return removed
}
