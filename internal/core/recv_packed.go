package core

import (
	"math/bits"
	"sync"
	"unsafe"
)

// Small unread spans share a session slab. The map of occupied cells lives
// with the slab. Only the location and receipt bits live in a direction.
// No pointer into this storage escapes the session lock.
// Keep both boundary pages compact until the interior of the span
// covers the cost of page rounding, two bitmaps and their directories.
// The larger mask is scratch space. Slabs store only the words used.
const packedLimit = 4 * pageSize

type packedMask [packedLimit / 64]uint64

func (b *packedMask) has(i int) bool                { return bitWords(b[:]).has(i) }
func (b *packedMask) mark(i, end int, set bool) int { return bitWords(b[:]).mark(i, end, set) }
func (b *packedMask) run(i int) int                 { return bitWords(b[:]).run(i) }

type fragmentSlab struct {
	*Buf
	prev, next  *fragmentSlab
	first       *recvBuf
	extra       []uint64
	occupied    [pageSize / 64]uint64
	used, width int
}

const slabCharge = int64(unsafe.Sizeof(fragmentSlab{}) + unsafe.Sizeof(Buf{}))

// Only detached metadata enters the cache. Classes match the exact bitmap
// charge, and GC can discard unused objects independently of a session.
var fragmentSlabs [packedLimit/64 + 1]sync.Pool

func takeFragmentSlab(width, words int) *fragmentSlab {
	if cached := fragmentSlabs[words].Get(); cached != nil {
		s := cached.(*fragmentSlab)
		s.width = width
		return s
	}
	s := &fragmentSlab{width: width}
	if words != 0 {
		s.extra = make([]uint64, words)
	}
	return s
}

func (m *recvMemory) linkSlab(s *fragmentSlab) {
	s.next = m.partial
	if m.partial != nil {
		m.partial.prev = s
	}
	m.partial = s
}
func (m *recvMemory) unlinkSlab(s *fragmentSlab) {
	if s.prev != nil {
		s.prev.next = s.next
	} else {
		m.partial = s.next
	}
	if s.next != nil {
		s.next.prev = s.prev
	}
	s.next, s.prev = nil, nil
}
func cellWidth(n int) int {
	// Quarter powers keep tail waste below 25%, including just
	// above a word boundary. Avoid paying for an unused full page.
	step := max(1, 1<<bits.Len(uint(n-1))/8)
	if n > 64 && n <= 128 {
		step = 4
	}
	return (n + step - 1) / step * step
}

// One page rounded up to whole cells keeps full slabs within the
// span charge. Summing the holes in one partial slab per width still
// leaves room for a whole record and a migration (TestFragmentSlabPeak).
func slabCells(width int) int {
	// A multi-page span also pays for its receipt directory. Amortize
	// the slab header over as many such cells as one packed span holds.
	if width > pageSize {
		return packedLimit / width
	}
	return (pageSize + width - 1) / width
}

func (m *recvMemory) packCell(n int) (*fragmentSlab, int) {
	width := cellWidth(n)
	s := m.partial
	for s != nil && s.width != width {
		s = s.next
	}
	if s == nil {
		cells := slabCells(width)
		size := cells * width
		words := cells * ((width - 1) / 64)
		if !m.account.memory.adjust(int64(size+8*words) + slabCharge) {
			return nil, 0
		}
		s = takeFragmentSlab(width, words)
		// Only reuse exact classes: the reservation covers the actual
		// backing, and the cell directory covers every byte of it.
		if recvClass(size).size == size {
			s.Buf = GetRecvBuf(size)
		} else {
			s.Buf = NewBuf(make([]byte, size))
		}
		s.memory.Store(m.account.memory)
		m.accountFor(s.Buf)
		m.queued += uint64(size)
		m.pageMeta += uint64(slabCharge) + uint64(words*8)
		m.linkSlab(s)
	}
	i := 0
	for s.occupied[i] == ^uint64(0) {
		i++
	}
	bit := bits.TrailingZeros64(^s.occupied[i])
	s.occupied[i] |= 1 << bit
	s.used += width
	if s.used == len(s.B) {
		m.unlinkSlab(s)
	}
	return s, (64*i + bit) * width
}
func (rb *recvBuf) attachCell(s *fragmentSlab, pos int) {
	rb.slab, rb.pos, rb.cellNext = s, int32(pos), s.first
	s.first = rb
}

// A class has at most one non-full slab. On a hole in a full slab,
// move one cell from that class's partial slab directly into the hole.
// Neither the payload nor its bitmap needs temporary storage. The
// intrusive list uses direction metadata even for one-byte cells.
func (rb *recvBuf) freeCell() {
	m, s, pos := rb.memory, rb.slab, int(rb.pos)
	link := &s.first
	for *link != rb {
		link = &(*link).cellNext
	}
	*link = rb.cellNext
	rb.slab, rb.cellNext = nil, nil
	if s.used == len(s.B) && s.width != len(s.B) {
		for donor := m.partial; donor != nil; donor = donor.next {
			if donor.width != s.width {
				continue
			}
			moved := donor.first
			src := int(moved.pos)
			copy(s.B[pos:pos+s.width], donor.B[src:src+s.width])
			words := (s.width - 1) / 64
			dst := pos / s.width * words
			copy(s.extra[dst:dst+words], moved.extraBits())
			donor.first = moved.cellNext
			moved.attachCell(s, pos)
			m.releaseCell(donor, src)
			return
		}
	}
	m.releaseCell(s, pos)
}
func (m *recvMemory) releaseCell(s *fragmentSlab, pos int) {
	i := pos / s.width
	s.occupied[i/64] &^= 1 << (i % 64)
	if s.used == len(s.B) {
		m.linkSlab(s)
	}
	s.used -= s.width
	if s.used == 0 {
		m.unlinkSlab(s)
		m.queued -= uint64(len(s.B))
		cost := slabCharge + int64(len(s.extra)*8)
		m.pageMeta -= uint64(cost)
		s.Unref()
		extra := s.extra
		clear(extra)
		*s = fragmentSlab{extra: extra}
		fragmentSlabs[len(extra)].Put(s)
		m.account.memory.adjust(-cost)
	}
}

func bitRange(lo, hi uint64) uint64 { return (uint64(1)<<hi - 1) &^ (uint64(1)<<lo - 1) }

func (rb *recvBuf) extraBits() []uint64 {
	n := (rb.slab.width - 1) / 64
	i := int(rb.pos) / rb.slab.width * n
	return rb.slab.extra[i : i+n]
}
func (rb *recvBuf) packedBits() (b packedMask) {
	b[0] = rb.present
	if rb.slab != nil {
		copy(b[1:], rb.extraBits())
	}
	return b
}
func (rb *recvBuf) storeBits(b *packedMask) {
	rb.present = b[0]
	copy(rb.extraBits(), b[1:])
}
func (b *packedMask) size() int {
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] != 0 {
			return 64*i + bits.Len64(b[i])
		}
	}
	return 0
}
func (b *packedMask) shift(n int) (out packedMask) {
	if n == 0 {
		return *b
	}
	if n < 0 {
		for i := range out {
			j := i + (-n)/64
			if j >= len(b) {
				break
			}
			k := (-n) % 64
			out[i] = b[j] >> k
			if j+1 < len(b) {
				out[i] |= b[j+1] << (64 - k)
			}
		}
	} else {
		for i := n / 64; i < len(b); i++ {
			j, k := i-n/64, n%64
			out[i] = b[j] << k
			if j > 0 {
				out[i] |= b[j-1] >> (64 - k)
			}
		}
	}
	return out
}

// A cell's mask and payload share its lifetime. Only the first mask
// word is inline. Copy the visible bytes before retiring the old cell.
func (rb *recvBuf) pack(off uint64, data []byte) (uint64, bool) {
	b := rb.packedBits()
	size := b.size()
	base, top := off, off+uint64(len(data))
	if rb.slab != nil {
		base = min(base, rb.base)
		top = max(top, rb.base+uint64(size))
	}
	if top-base > packedLimit {
		return 0, false
	}
	if rb.slab != nil && int(top-base) <= rb.slab.width && base < rb.base {
		shift := int(rb.base - base)
		cell := rb.slab.B[rb.pos : int(rb.pos)+rb.slab.width]
		copy(cell[shift:], cell[:size])
		b = b.shift(shift)
		rb.base = base
	} else if rb.slab == nil || int(top-base) > rb.slab.width {
		s, pos := rb.memory.packCell(int(top - base))
		if s == nil {
			return 0, false
		}
		if rb.slab != nil {
			shift := int(rb.base - base)
			copy(s.B[pos+shift:], rb.slab.B[int(rb.pos):int(rb.pos)+size])
			b = b.shift(shift)
			rb.freeCell()
		}
		rb.attachCell(s, pos)
		rb.base = base
	}
	i := int(off - base)
	n := b.mark(i, i+len(data), false)
	dst := rb.slab.B[int(rb.pos)+i : int(rb.pos)+i+len(data)]
	if n == len(data) {
		copy(dst, data)
	} else if n != 0 {
		for j, v := range data {
			if !b.has(i + j) {
				dst[j] = v
			}
		}
	}
	b.mark(i, i+len(data), true)
	rb.storeBits(&b)
	rb.memory.live += uint64(n)
	rb.packedBytes += int32(n)
	return uint64(n), true
}

func (rb *recvBuf) removePacked(lo, hi uint64) uint64 {
	b := rb.packedBits()
	start := min(max(lo, rb.base)-rb.base, uint64(rb.slab.width))
	end := min(max(hi, rb.base)-rb.base, uint64(rb.slab.width))
	var n uint64
	for i := start; i < end; {
		j := min(end, (i/64+1)*64)
		mask := bitRange(i%64, j-i+i%64)
		n += uint64(bits.OnesCount64(b[i/64] & mask))
		b[i/64] &^= mask
		i = j
	}
	rb.storeBits(&b)
	rb.packedBytes -= int32(n)
	rb.memory.live -= n
	if rb.packedBytes == 0 {
		rb.freeCell()
	} else if n > 0 {
		// Trim consumed edges before returning credit. The single new
		// partial slab fits in the receive workspace alongside the old one.
		lo := 0
		for b[lo/64] == 0 {
			lo += 64
		}
		lo += bits.TrailingZeros64(b[lo/64])
		size := b.size() - lo
		if cellWidth(size) < rb.slab.width {
			if s, pos := rb.memory.packCell(size); s != nil {
				start := int(rb.pos) + lo
				copy(s.B[pos:pos+size], rb.slab.B[start:start+size])
				rb.freeCell()
				rb.attachCell(s, pos)
				rb.base += uint64(lo)
				b = b.shift(-lo)
				rb.storeBits(&b)
			}
		}
	}
	return n
}

func (rb *recvBuf) promotePacked() bool {
	m := rb.memory
	dst := recvBuf{memory: m}
	mask := rb.packedBits()
	size := mask.size()
	b := copyBacking(m.account.memory, rb.slab.B[int(rb.pos):int(rb.pos)+size])
	if b == nil {
		return false
	}
	defer b.Unref()
	for i := 0; i < size; {
		if !mask.has(i) {
			i++
			continue
		}
		n := mask.run(i)
		if dst.insertIntervals(rb.base+uint64(i), b, i, n) != uint64(n) {
			dst.clear()
			return false
		}
		i += n
	}
	rb.clear()
	*rb = dst
	return true
}

// A successful loan consumes the run. If it occupies the entire backing,
// releasing the last cell retires the slab, so no cell can overwrite the
// loan. Otherwise detach the run before granting it. In either case the
// caller drops the temporary reference even if admission fails.
func (rb *recvBuf) loanSpan(v Span) Span {
	if v.Len() == len(rb.slab.B) {
		v.Buf.Ref()
		return v
	}
	b := copyBacking(rb.memory.account.memory, v.Bytes())
	if b == nil {
		return Span{}
	}
	rb.memory.accountFor(b)
	return b.Span(0, len(b.B))
}
