package core

import (
	"container/heap"
	"container/list"
	"net/netip"
	"sync/atomic"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// Carrier classification of a listener.

// Class is the kind of a new carrier.
type Class uint8

const (
	ClassMore Class = iota // more bytes needed
	ClassSession
	ClassJoin
	ClassLane
	ClassReject
)

var lanePrefix = [4]byte{0xba, 0x05, 0xa1, 0xc9}

// Classify inspects the first bytes of a carrier incrementally and rejects a prefix
// as soon as it cannot begin a valid first record or Hello. First byte 02 is a Hello,
// whose parser takes over; recLen stays 0. For another class recLen is the length of
// the first record (Size field included) once it is complete.
func Classify(b []byte, maxRecord uint64) (Class, int) {
	return ClassifyParts(wire.Parts{Head: b}, maxRecord)
}

// ClassifyParts classifies an owned byte prefix without gathering its body.
func ClassifyParts(b wire.Parts, maxRecord uint64) (Class, int) {
	if b.Len() == 0 {
		return ClassMore, 0
	}
	if b.Byte(0) == join.ProfileJoin {
		return ClassJoin, 0
	}
	size, n := b.Varint()
	if n == 0 {
		return ClassMore, 0
	}
	c, body := classifyRecord(b.Slice(n, b.Len()), size, maxRecord)
	if body != 0 {
		return c, n + body
	}
	return c, 0
}

// ClassifyMessage classifies a complete record or Join unit with implicit Size.
func ClassifyMessage(body []byte, maxRecord uint64) Class {
	if join.IsHello(body) {
		return ClassJoin
	}
	c, _ := classifyRecord(wire.Parts{Head: body}, uint64(len(body)), maxRecord)
	return c
}

func classifyRecord(body wire.Parts, size, maxRecord uint64) (Class, int) {
	if size > maxRecord {
		return ClassReject, 0
	}
	match := func(p []byte) bool {
		for i := 0; i < len(p) && i < body.Len(); i++ {
			if body.Byte(i) != p[i] {
				return false
			}
		}
		return true
	}
	var c Class
	switch {
	case size >= 9 && match(tpTypeBytes[:]):
		c = ClassSession
		if body.Len() < 8 {
			return ClassMore, 0
		}
	case size >= 22 && match(lanePrefix[:]):
		c = ClassLane
		if body.Len() < 4 {
			return ClassMore, 0
		}
	default:
		return ClassReject, 0
	}
	if uint64(body.Len()) < size {
		return c, 0
	}
	return c, int(size)
}

// Locator returns the session's own locator (joins name it).
func (s *Session) Locator() []byte { return s.cfg.Local.Locator }

// Recommended limits on pending and unverified carriers.
const (
	DefaultMaxPending         = 1024
	DefaultFirstRecordTimeout = 2 * Second
	DefaultHandshakeTimeout   = 10 * Second
)

// Session defaults; the public package exports them.
const (
	DefaultKeepAlive   = 15 * Second // keep-alive period
	DefaultIdleTimeout = 30 * Second // max_idle_timeout
	DefaultProbeJitter = 0.25        // probe jitter j
	DefaultMaxLanes    = 258         // lanes accepted per inbound pipe
	// DefaultRecoveryRatio is the capacity floor's recovery ratio.
	DefaultRecoveryRatio = 1.25
	// DefaultMinInterval is the least time between two quality events of a pipe.
	DefaultMinInterval = Second
)

// PendingCarriers bounds the carriers of one listener before they belong
// to a session: at most MaxTotal, from a carrier's arrival until it enters
// a session, is closed or is handed to a fallback, a stall included. While
// slots are free every source may take them. Once all are taken, a new
// carrier displaces the oldest stalled carrier, or else a carrier of a
// source that holds the most, provided the new carrier's source does not
// end up with more: the newest carrier of a source at least two ahead, the
// oldest carrier among those one ahead. A source therefore keeps its equal
// share however many carriers the others open, and sources that hold one
// each, however many, do not keep a new one out. Callers serialise access
// except for Peak.
//
// A displaced carrier gives up its slot at once, but the work it has under
// way, a host callback included, may run on. Until its owner calls Leave it
// counts as leaving, and at most MaxTotal carriers leave at a time: beyond
// that none is displaced and a new carrier is refused.
type PendingCarriers struct {
	sources  map[netip.Prefix]*pendingSource
	levels   []sourceHeap // levels[n-1]: the sources that hold n slots
	stalls   list.List    // of *PendingSlot, the stalled ones, oldest first
	arrivals uint64
	MaxTotal int // 0: DefaultMaxPending; negative: unlimited
	total    int
	leaving  int
	peak     atomic.Uint64
}

// pendingSource is a source that holds at least one slot.
type pendingSource struct {
	slots  list.List // of *PendingSlot, oldest first
	key    netip.Prefix
	oldest uint64 // the arrival of its oldest carrier, while in a level
	index  int    // in its level
}

// sourceHeap orders sources by their oldest carrier, the oldest first.
type sourceHeap []*pendingSource

func (h *sourceHeap) Len() int           { return len(*h) }
func (h *sourceHeap) Less(i, j int) bool { return (*h)[i].oldest < (*h)[j].oldest }
func (h *sourceHeap) Swap(i, j int) {
	s := *h
	s[i], s[j] = s[j], s[i]
	s[i].index, s[j].index = i, j
}

// Push implements heap.Interface.
func (h *sourceHeap) Push(x any) {
	src := x.(*pendingSource)
	src.index = len(*h)
	*h = append(*h, src)
}

// Pop implements heap.Interface.
func (h *sourceHeap) Pop() any {
	old := *h
	n := len(old) - 1
	src := old[n]
	old[n] = nil
	*h = old[:n]
	return src
}

// PendingSlot is the slot that one carrier holds.
type PendingSlot struct {
	stall   *list.Element // non-nil while stalled
	place   *list.Element // in source.slots; nil once given back
	source  *pendingSource
	evict   func()
	arrival uint64
	leaving bool // displaced, its owner's work not ended
}

// maxTotal is the bound of the total; 0: none.
func (p *PendingCarriers) maxTotal() int {
	switch {
	case p.MaxTotal < 0:
		return 0
	case p.MaxTotal == 0:
		return DefaultMaxPending
	}
	return p.MaxTotal
}

// Enter takes a slot for a carrier that arrived from source; evict ends
// that carrier if another displaces it. A nil slot refuses the carrier.
// The slot of a displaced carrier is free at once; its evict function is
// returned for the caller to call outside its lock. Leave gives the slot
// back.
func (p *PendingCarriers) Enter(source netip.Prefix, evict func()) (s *PendingSlot, evicted func()) {
	if m := p.maxTotal(); m > 0 && p.total >= m {
		old := p.displaceable(source)
		if old == nil || p.leaving >= m {
			return nil, nil
		}
		evicted = old.evict
		p.vacate(old)
		old.leaving = true
		p.leaving++
	}
	src := p.sources[source]
	if src == nil {
		if p.sources == nil {
			p.sources = map[netip.Prefix]*pendingSource{}
		}
		src = &pendingSource{key: source}
		p.sources[source] = src
	}
	p.arrivals++
	s = &PendingSlot{source: src, evict: evict, arrival: p.arrivals}
	p.unlevel(src)
	s.place = src.slots.PushBack(s)
	p.level(src)
	p.total++
	if total := uint64(p.total); total > p.peak.Load() {
		p.peak.Store(total)
	}
	return s, evicted
}

// displaceable is the carrier that gives way to a new one of source when
// every slot is taken; nil: none.
func (p *PendingCarriers) displaceable(source netip.Prefix) *PendingSlot {
	if f := p.stalls.Front(); f != nil {
		return f.Value.(*PendingSlot)
	}
	ahead := len(p.levels) - p.Held(source)
	if ahead < 1 {
		return nil
	}
	most := p.levels[len(p.levels)-1][0]
	if ahead == 1 {
		//goland:noinspection GoMaybeNil // a source on a level holds a slot
		return most.slots.Front().Value.(*PendingSlot)
	}
	//goland:noinspection GoMaybeNil // a source on a level holds a slot
	return most.slots.Back().Value.(*PendingSlot)
}

func (p *PendingCarriers) unlevel(src *pendingSource) {
	if n := src.slots.Len(); n > 0 {
		heap.Remove(&p.levels[n-1], src.index)
	}
}

func (p *PendingCarriers) level(src *pendingSource) {
	n := src.slots.Len()
	if n > len(p.levels) {
		p.levels = append(p.levels, nil)
	}
	if n > 0 {
		//goland:noinspection GoMaybeNil // n counts its slots
		src.oldest = src.slots.Front().Value.(*PendingSlot).arrival
		heap.Push(&p.levels[n-1], src)
	}
	// A source moves by one slot at a time, so only the last level empties.
	if last := len(p.levels); last > 0 && len(p.levels[last-1]) == 0 {
		p.levels[last-1] = nil
		p.levels = p.levels[:last-1]
	}
}

// Held is the number of slots source holds.
func (p *PendingCarriers) Held(source netip.Prefix) int {
	if src := p.sources[source]; src != nil {
		return src.slots.Len()
	}
	return 0
}

// Total is the number of slots taken.
func (p *PendingCarriers) Total() int { return p.total }

// Peak is the highest concurrent slot occupancy since the pool was made.
// It can be read concurrently with slot changes.
func (p *PendingCarriers) Peak() uint64 { return p.peak.Load() }

// Leave gives back the slot s, ending its stall, once its owner's work has
// ended. Leaving a slot again does nothing.
func (p *PendingCarriers) Leave(s *PendingSlot) {
	switch {
	case s == nil:
	case s.leaving:
		s.leaving = false
		p.leaving--
	case s.place != nil:
		p.vacate(s)
	}
}

func (p *PendingCarriers) vacate(s *PendingSlot) {
	p.Unstall(s)
	src := s.source
	p.unlevel(src)
	src.slots.Remove(s.place)
	p.level(src)
	if src.slots.Len() == 0 {
		delete(p.sources, src.key)
	}
	s.place, s.source, s.evict = nil, nil, nil
	p.total--
}

// Stall marks the carrier of s stalled: it keeps its slot and is the first
// to be displaced. False: it holds no slot any more or stalls already.
// Unstall ends the stall; Leave ends it too.
func (p *PendingCarriers) Stall(s *PendingSlot) bool {
	if s == nil || s.place == nil || s.stall != nil {
		return false
	}
	s.stall = p.stalls.PushBack(s)
	return true
}

// Unstall ends the stall of s; it does nothing for a slot not stalled.
func (p *PendingCarriers) Unstall(s *PendingSlot) {
	if s == nil || s.stall == nil {
		return
	}
	p.stalls.Remove(s.stall)
	s.stall = nil
}

// SplitPairing pairs the two unidirectional carriers of a split bootstrap
// by their pairing token. The listener holds the first carrier of a pair
// until the opposite one arrives; a token is used for exactly one pair.
// The waiting carriers are bounded by the slots they hold
// (PendingCarriers). Callers serialise access.
type SplitPairing struct {
	wait map[[16]byte]pairWait
	used map[[16]byte]bool
}

type pairWait struct {
	carrier any
	up      bool
}

// PairResult is the outcome of offering a carrier.
type PairResult uint8

const (
	PairWait   PairResult = iota // held until its partner arrives
	PairDone                     // paired: start the session on both carriers
	PairReject                   // close the carrier
)

// Waiting returns the half still available for pairing. The caller can
// withdraw an expired wait before offering another half under the same lock.
func (sp *SplitPairing) Waiting(token [16]byte) any { return sp.wait[token].carrier }

// Offer presents a carrier with its pairing token and direction (up: the
// initiator writes on it). On PairDone it returns the partner's carrier
// value.
func (sp *SplitPairing) Offer(token [16]byte, up bool, carrier any) (PairResult, any) {
	if sp.wait == nil {
		sp.wait, sp.used = map[[16]byte]pairWait{}, map[[16]byte]bool{}
	}
	if sp.used[token] {
		return PairReject, nil
	}
	if w, ok := sp.wait[token]; ok {
		if w.up == up {
			return PairReject, nil
		}
		delete(sp.wait, token)
		sp.used[token] = true
		return PairDone, w.carrier
	}
	sp.wait[token] = pairWait{up: up, carrier: carrier}
	return PairWait, nil
}

// Withdraw removes a held carrier that gave up waiting (timeout or
// cancel): true when it was still held, false when a partner already took
// it (the session then owns the carrier).
func (sp *SplitPairing) Withdraw(token [16]byte, carrier any) bool {
	w, ok := sp.wait[token]
	if !ok || w.carrier != carrier {
		return false
	}
	delete(sp.wait, token)
	return true
}

// Forget releases a used token when its paired carrier ends.
func (sp *SplitPairing) Forget(token [16]byte) { delete(sp.used, token) }
