package core

import (
	"math"
	"unsafe"

	"github.com/zmuxio/zmux-go/varint"
)

const (
	datagramSequenceSpace = varint.MaxVarint + 1
	// Leave room for each unset field without moving the payload later.
	datagramVarintRoom = 8
)

const (
	dedupBlockBits  = 448 // sequences per block
	dedupBaseBlocks = 4   // the unfunded start, 1,345 sequences
	dedupEpoch      = datagramObservationWindow / 2
	// A width follows the packets that arrived, never the numbers they
	// carry. Eight positions per arrival leave room for seven lost packets
	// in eight and cost about one byte.
	dedupPerArrival = 8
)

// dedupBlock is one cache line of delivered sequences. The number names
// the range it covers, so a slot left behind by the window reads as empty
// and an advance never clears memory.
type dedupBlock struct {
	number uint64 // one plus sequence / dedupBlockBits, zero when unused
	bits   [dedupBlockBits / 64]uint64
}

// dedupEpochMark counts the arrivals since an epoch began and keeps the
// highest sequence of that moment.
type dedupEpochMark struct{ highest, arrivals uint64 }

// datagramWindow remembers the delivered sequences in [low, highest] on a
// ring of blocks. The automatic width covers what arrived during the last
// one to two epochs. A configured width stays fixed.
type datagramWindow struct {
	blocks       []dedupBlock // length a power of two
	highest, low uint64
	width        uint64
	fixed        uint64 // configured width, zero for automatic
	retry        uint64 // no growth is tried below this sequence
	epoch        Time
	marks        [2]dedupEpochMark // previous and current epoch
}

// dedupWidth is the window that n blocks hold at any alignment.
func dedupWidth(n int) uint64 { return uint64(n-1)*dedupBlockBits + 1 }

func (w *datagramWindow) start(seq uint64, fixed int, now Time) {
	w.blocks = make([]dedupBlock, dedupBaseBlocks)
	w.fixed = uint64(max(fixed, 0))
	w.setWidth()
	w.highest, w.epoch = seq, now
	w.marks = [2]dedupEpochMark{{highest: seq}, {highest: seq}}
}

func (w *datagramWindow) setWidth() {
	w.width = dedupWidth(len(w.blocks))
	if w.fixed != 0 {
		w.width = min(w.width, w.fixed)
	}
}

// wanted is the width that recent arrivals justify at seq.
func (w *datagramWindow) wanted(seq uint64) uint64 {
	if w.fixed != 0 {
		return w.fixed
	}
	return min(seq-w.marks[0].highest, dedupPerArrival*(w.marks[0].arrivals+w.marks[1].arrivals)) + 1
}

// advanceDatagramWindow counts an arrival and makes seq the highest
// sequence if it is new. The window grows before it forgets a position
// that recent traffic can still repeat.
func (s *Session) advanceDatagramWindow(seq uint64) {
	w := &s.dg.window
	if w.blocks == nil {
		w.start(seq, s.cfg.DgramWindow, s.now)
	}
	if s.now.Sub(w.epoch) >= dedupEpoch {
		s.turnDatagramWindow()
	}
	w.marks[1].arrivals++
	if seq < w.highest {
		return
	}
	if seq-w.low >= w.width {
		if n := w.wanted(seq); n > w.width && seq >= w.retry && !s.resizeDatagramWindow(n) {
			w.retry = seq + w.width
		}
		if seq-w.low >= w.width {
			w.low = seq + 1 - w.width
		}
	}
	w.highest = seq
}

// turnDatagramWindow starts an epoch and returns a width that the last two
// no longer needed.
func (s *Session) turnDatagramWindow() {
	w := &s.dg.window
	mark := dedupEpochMark{highest: w.highest}
	w.marks[0], w.marks[1] = w.marks[1], mark
	if s.now.Sub(w.epoch) >= 2*dedupEpoch {
		w.marks[0] = mark
	}
	w.epoch = s.now
	if w.fixed == 0 && 4*w.wanted(w.highest) < w.width {
		s.resizeDatagramWindow(2 * w.wanted(w.highest))
	}
}

// resizeDatagramWindow moves the window to the smallest ring that holds
// width sequences. Growth keeps every remembered position and needs memory
// for both rings. It reports false when the budget refuses.
func (s *Session) resizeDatagramWindow(width uint64) bool {
	w := &s.dg.window
	n, old := dedupBaseBlocks, len(w.blocks)
	for n < math.MaxInt/(2*dedupBlockCost) && dedupWidth(n) < width {
		n *= 2
	}
	if n == old {
		return true
	}
	if n > old && !s.fundObservation(dedupCost(n)) {
		return false
	}
	blocks := make([]dedupBlock, n)
	w.low = max(w.low, w.highest+1-min(w.highest+1, dedupWidth(n)))
	for _, b := range w.blocks {
		if b.number > w.low/dedupBlockBits {
			blocks[(b.number-1)&uint64(n-1)] = b
		}
	}
	w.blocks = blocks
	w.setWidth()
	if n > old {
		s.refundObservation(dedupCost(old))
	} else {
		s.refundObservation(dedupCost(old) - dedupCost(n))
	}
	return true
}

const dedupBlockCost = int(unsafe.Sizeof(dedupBlock{}))

func dedupCost(blocks int) uint64 {
	if blocks <= dedupBaseBlocks {
		return 0
	}
	return uint64(blocks) * uint64(dedupBlockCost)
}

// trimDatagramWindow returns the headroom of the automatic width, after
// the epochs that ended since the last arrival. The result is when the next
// one ends if the width can still shrink.
func (s *Session) trimDatagramWindow() Time {
	w := &s.dg.window
	if w.blocks == nil || w.fixed != 0 {
		return Never
	}
	if s.now.Sub(w.epoch) >= dedupEpoch {
		s.turnDatagramWindow()
	}
	if n := w.wanted(w.highest); n < w.width {
		s.resizeDatagramWindow(n)
	}
	if len(w.blocks) == dedupBaseBlocks {
		return Never
	}
	return w.epoch.Add(dedupEpoch)
}

func (s *Session) releaseDatagramWindow() {
	s.refundObservation(dedupCost(len(s.dg.window.blocks)))
	s.dg.window = datagramWindow{}
}

func (w *datagramWindow) has(seq uint64) bool {
	number, bit := seq/dedupBlockBits, seq%dedupBlockBits
	b := &w.blocks[number&uint64(len(w.blocks)-1)]
	return b.number == number+1 && b.bits[bit/64]&(1<<(bit%64)) != 0
}

func (w *datagramWindow) set(seq uint64, keep bool) {
	if w.blocks == nil || seq < w.low || seq > w.highest {
		return
	}
	number, bit := seq/dedupBlockBits, seq%dedupBlockBits
	b := &w.blocks[number&uint64(len(w.blocks)-1)]
	if b.number != number+1 {
		*b = dedupBlock{number: number + 1}
	}
	if keep {
		b.bits[bit/64] |= 1 << (bit % 64)
	} else {
		b.bits[bit/64] &^= 1 << (bit % 64)
	}
}

func (s *Session) duplicateDatagram(seq uint64) bool {
	w := &s.dg.window
	if w.blocks == nil || seq > w.highest {
		return false
	}
	if seq < w.low {
		s.stats.DatagramStaleDropped++
		return true
	}
	if w.has(seq) {
		s.stats.DatagramDuplicatesDropped++
		return true
	}
	return false
}

func (s *Session) datagramSequenceWidth() int {
	if s.feat.Family {
		var next uint64
		if s.dg != nil {
			next = s.dg.nextSequence
		}
		if next < datagramSequenceSpace {
			return varint.SizeVarint(next)
		}
	}
	return 0
}

func (s *Session) datagramData(o *outDgram) dgramView {
	if !s.feat.Family || o.opts.Carrier == datagramRecordOnly {
		return o.data
	}
	n := s.datagramSequenceWidth()
	if n == 0 {
		return dgramView{}
	}
	data := o.data
	b := data.head[datagramVarintRoom-n:]
	data.head = varint.AppendVarint(b[:0], s.dg.nextSequence)[:len(b)]
	return data
}

func (s *Session) datagramDispatched() {
	if s.feat.Family {
		d := s.dg
		d.nextSequence++
		if d.nextSequence == datagramSequenceSpace {
			s.noteDatagramRoute(false) // the head being sent is still queued
		}
	}
}

func (s *Session) datagramExhausted() bool {
	return s.feat.Family && s.dg != nil && s.dg.nextSequence == datagramSequenceSpace
}

func (s *Session) datagramDataLen(o *outDgram) int {
	if !s.feat.Family || o.opts.Carrier == datagramRecordOnly {
		return o.data.len()
	}
	return o.data.len() - datagramVarintRoom + s.datagramSequenceWidth()
}
