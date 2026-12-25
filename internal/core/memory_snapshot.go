package core

import (
	"math"
	"math/bits"
	"slices"
	"sync"
)

type allowanceKind uint8

const (
	coreAllowance allowanceKind = iota
	datagramAllowance
	historyGrowth
	beyondCredit
)

type reserveTotals struct {
	indices                                                    uint64
	descriptor                                                 uint64
	capsule, workspaceUse                                      uint64
	workspace, credit, slotBytes, slotBytesHigh, subscriptions uint64
	carrier, datagram, loaned                                  uint64
}

// One unlimited session can grant 2^61 slots. Accumulate the high
// word across sessions so that even a saturated snapshot has the
// correct split between metadata and live backing.
func (r *reserveTotals) grantSlots(n, cost uint64) {
	hi, lo := bits.Mul64(n, cost)
	var carry uint64
	r.slotBytes, carry = bits.Add64(r.slotBytes, lo, 0)
	r.slotBytesHigh += hi + carry
}
func (r *reserveTotals) refundSlots(n, cost uint64) {
	hi, lo := bits.Mul64(n, cost)
	var borrow uint64
	r.slotBytes, borrow = bits.Sub64(r.slotBytes, lo, 0)
	r.slotBytesHigh -= hi + borrow
}

// replace converts the available part of a floor into live backing or
// restores it. Both the workspace and shared ledger are locked. Only
// the uncovered delta changes Used, even on a floor change at close.
func (a *budgetAllowance) replace(old, next, floor, credit int64) {
	a.replaceGrant(old, next, floor, credit, 0, 0)
}
func (a *budgetAllowance) replaceGrant(old, next, floor, credit, prepaid int64, private uint64) {
	b := a.b
	r := &b.reserves
	before := int64(a.heldBytes())
	if private > 0 {
		a.held -= private
	}
	after := before - int64(private)
	delta := floor + debt(next-after) - a.floor - debt(old-before) - prepaid

	live := uint64((floor - next) - (a.floor - old))
	switch a.kind {
	case coreAllowance, historyGrowth, beyondCredit:
		// Core backing is the remainder after the carrier share.
	case datagramAllowance:
		r.datagram += live
	}
	c0, c1 := min(a.credit, max(old, 0)), min(credit, max(next, 0))
	r.credit += uint64(c1 - c0)
	workspace := max(next, after) - max(old, before) - (c1 - c0)
	r.workspace += uint64(workspace)
	r.workspaceUse += uint64(max(floor-max(next, after), 0) - max(a.floor-max(old, before), 0))
	a.floor, a.credit = floor, credit
	// Publish private room before offering the shared refund. Otherwise
	// a younger shared-only request could overtake a mixed one.
	a.available.Store(next)
	waiting := a.writerGrants != nil && len(a.local) != 0
	if waiting {
		a.repriceLocked()
	}
	switch {
	case delta < 0:
		b.releaseLocked(uint64(-delta))
	case delta > 0:
		b.chargeLocked(uint64(delta))
	default:
		b.generation++
	}
	if waiting && delta >= 0 {
		b.signalRelease()
	}
}

type logicalMemory struct {
	preQueued, gapPinned                                          uint64
	reserved, preFlight, flight, send, recv, outstanding, foreign uint64
	entries, received, sending, capacity                          uint64
}

// SessionMemory is a detached cut. Capacity gauges can overlap each
// other but never contribute to the sum of the four physical terms.
type SessionMemory struct {
	PreambleUnsent, GapPinned, CapsuleBacking, WorkspaceInUse                              uint64
	Generation, Committed, NetReleasable                                                   uint64
	Overflow                                                                               bool
	CoreCommitted, CarrierCommitted                                                        uint64
	LiveUniqueBacking, UnfulfilledCreditReserve, MetadataReserve, UnspentProgressWorkspace uint64
	ReservedUncommitted, PreambleInFlight, FlightBytes, Foreign                            uint64
	Loaned, CarrierBacking, DatagramBacking, DatagramMetadata, ReceiveDescriptorCapacity   uint64
	SendBuffered, Retained, RecvBuffered, OutstandingCredit                                uint64
	DatagramSendBytes, DatagramReceiveBytes, DatagramReceiveEntries                        uint64
}

type MemorySnapshot struct {
	SessionMemory
	Limit                                                            int64
	Pressure                                                         bool
	Sequence, PressureCoalesced, IdleCache                           uint64
	WaitingConsumers, WaitingObservers, OfferedBytes, ProtectedBytes uint64
}

func (s *Session) logicalCut() logicalMemory {
	if s.state == StateClosed {
		return logicalMemory{}
	}
	c := &s.conn
	v := logicalMemory{preQueued: c.preQueued, reserved: c.leased, send: s.unsent - min(s.unsent, c.leased), recv: c.buffered, foreign: c.rx.foreign,
		outstanding: c.adv - min(c.adv, c.settled+c.buffered)}
	if s.mp != nil {
		v.gapPinned = s.mp.gaps.bytes
		v.flight, v.preFlight = s.mp.retained, s.mp.preFlight
	}
	if d := s.dg; d != nil {
		v.entries, v.received = d.recvEntries, d.recvSize
		v.sending = uint64(d.sendBytes + d.copyBytes + d.nativeBytes + d.capsuleBytes)
		v.capacity = s.descriptorCapacity() * uint64(receiveEntryCost)
	}
	return v
}

// PublishMemory replaces just this session's logical contribution at
// the drive boundary. The ledger never retains a session reference.
func (s *Session) PublishMemory() {
	b := s.cfg.Budget
	if s.sendMemory == nil {
		return
	}
	// Warm receive indexes can reuse prepaid space. Never carry
	// a shared charge for spare entries across owner turns.
	if m := &s.conn.rx; m.recvIndex != nil && m.account != nil && m.account.memory != nil && m.account.memory.available.Load() < 0 {
		m.trimSpare()
	}
	next := s.logicalCut()
	old := logicalMemory{outstanding: s.initConnWin}
	if s.published != nil {
		old = *s.published
	}
	if next == old {
		return
	}
	if s.published == nil {
		s.published = &logicalMemory{}
	}
	b.mu.Lock()
	if b.logical == nil {
		b.logical = &logicalMemory{}
	}
	t := b.logical
	t.preQueued += next.preQueued - old.preQueued
	t.gapPinned += next.gapPinned - old.gapPinned
	t.reserved += next.reserved - old.reserved
	t.preFlight += next.preFlight - old.preFlight
	t.flight += next.flight - old.flight
	t.send += next.send - old.send
	t.recv += next.recv - old.recv
	b.outstanding += next.outstanding - old.outstanding
	t.foreign += next.foreign - old.foreign
	t.entries += next.entries - old.entries
	t.received += next.received - old.received
	t.sending += next.sending - old.sending
	t.capacity += next.capacity - old.capacity
	*s.published = next
	b.generation++
	b.unlock()
}

func project(hi, lo uint64) uint64 {
	if hi != 0 || lo > math.MaxInt64 {
		return math.MaxInt64
	}
	return lo
}

func (r *reserveTotals) snapshot(generation, hi, lo uint64, v logicalMemory) SessionMemory {
	mh, ml := r.slotBytesHigh, r.slotBytes
	ml, carry := bits.Add64(ml, r.subscriptions, 0)
	mh += carry
	ml, borrow := bits.Sub64(ml, r.indices, 0)
	mh, _ = bits.Sub64(mh, 0, borrow)
	live, borrow := bits.Sub64(lo, ml, 0)
	upper, _ := bits.Sub64(hi, mh, borrow)
	live, borrow = bits.Sub64(live, r.workspace+r.credit, 0)
	upper, _ = bits.Sub64(upper, 0, borrow)
	n := project(hi, lo)
	metadata := v.entries * uint64(receiveEntryCost)
	return SessionMemory{
		PreambleUnsent: v.preQueued, GapPinned: v.gapPinned, CapsuleBacking: r.capsule, WorkspaceInUse: r.workspaceUse,
		Generation: generation, Committed: n, Overflow: hi != 0 || lo > math.MaxInt64, NetReleasable: n - min(n, r.loaned+r.carrier),
		CoreCommitted: n - min(n, r.carrier), CarrierCommitted: r.carrier,
		LiveUniqueBacking: project(upper, live), UnfulfilledCreditReserve: r.credit, MetadataReserve: project(mh, ml), UnspentProgressWorkspace: r.workspace,
		ReservedUncommitted: v.reserved, PreambleInFlight: v.preFlight, FlightBytes: v.flight, Foreign: v.foreign,
		Loaned: r.loaned, CarrierBacking: r.carrier, DatagramBacking: r.datagram - min(r.datagram, metadata), DatagramMetadata: metadata + r.descriptor, ReceiveDescriptorCapacity: v.capacity,
		SendBuffered: v.send, Retained: v.flight - min(v.flight, v.preFlight), RecvBuffered: v.recv, OutstandingCredit: v.outstanding,
		DatagramSendBytes: v.sending, DatagramReceiveBytes: v.received, DatagramReceiveEntries: v.entries,
	}
}

// BeginMemory and CommitMemory bracket a serialized driver turn. Writers
// for unrelated sessions run concurrently. A host observer waits outside
// the ledger for the last unfinished turn before taking the ledger lock.
func (s *Session) BeginMemory() {
	if s != nil && s.sendMemory != nil {
		s.cfg.Budget.cut.RLock()
	}
}

// CommitMemory releases the session before opening the notification cut.
func (s *Session) CommitMemory(owner *sync.Mutex) {
	if s != nil && s.sendMemory != nil {
		defer s.cfg.Budget.cut.RUnlock()
	}
	if owner != nil {
		defer owner.Unlock()
	}
	if s != nil {
		s.PublishMemory()
	}
}

func (b *Budget) Snapshot() MemorySnapshot {
	b.cut.Lock()
	defer b.cut.Unlock()
	b.returning.Lock()
	defer b.returning.Unlock()
	b.mu.Lock()
	defer b.unlock()
	var v logicalMemory
	if b.logical != nil {
		v = *b.logical
	}
	v.outstanding = b.outstanding
	idle, epoch := b.cacheCut()
	return MemorySnapshot{
		WaitingConsumers: b.consumers, WaitingObservers: b.watching, OfferedBytes: b.offered, ProtectedBytes: min(b.protected(), b.free()),
		SessionMemory: b.reserves.snapshot(b.generation+epoch, b.high, b.low, v),
		Limit:         int64(b.Limit()), Pressure: b.Pressure(), Sequence: b.sequence.Load(), PressureCoalesced: b.notifications.coalescedCount(), IdleCache: idle,
	}
}

func (s *Session) Memory() SessionMemory {
	if b := s.cfg.Budget; b != nil {
		b.returning.Lock()
		defer b.returning.Unlock()
	}
	v := s.logicalCut()
	var r reserveTotals
	r.indices = s.peerIndices
	r.grantSlots(s.rem[0].slots+s.rem[1].slots, s.cfg.slotCost())
	hi, lo := r.slotBytesHigh, r.slotBytes
	lo, observationCarry := bits.Add64(lo, s.observationBytes, 0)
	hi += observationCarry
	a := s.conn.rx.account
	if a != nil {
		a.loanMu.Lock()
		defer a.loanMu.Unlock()
		r.loaned = uint64(a.loaned.Load())
	}
	var rx *budgetAllowance
	if a != nil {
		rx = a.memory
	}
	var base, growth *budgetAllowance
	if s.history != nil {
		base, growth = s.history.base, s.history.growth
	}
	// Keep the entire cut locked through the ledger read below.
	var beyond *budgetAllowance
	if s.sendMemory != nil {
		beyond = s.sendMemory.beyond
	}
	allowances := [...]*budgetAllowance{rx, s.sendMemory, beyond, s.openMemory, s.datagramMemory, base, growth}
	locked := allowances[:0]
	defer func() {
		for _, w := range slices.Backward(locked) {
			w.mu.Unlock()
		}
	}()
	for _, w := range allowances {
		if w == nil {
			continue
		}
		w.mu.Lock()
		locked = append(locked, w)
		n := w.available.Load()
		c := min(w.credit, max(n, 0))
		r.credit += uint64(c)
		r.workspace += uint64(max(n, 0) - c)
		r.workspaceUse += uint64(w.floor - w.credit - max(n, 0) + c)
		var descriptor int64
		if w.packets != nil {
			r.capsule += uint64(w.packets.capsule)
			descriptor = w.packets.descriptor
			r.descriptor += uint64(descriptor)
		}
		var carry uint64

		lo, carry = bits.Add64(lo, uint64(w.floor+debt(n)), 0)
		hi += carry
		switch w.kind {
		case coreAllowance, historyGrowth, beyondCredit:
			// Already included in the session total above.
		case datagramAllowance:
			r.datagram = uint64(w.floor - n - descriptor)
		}
	}
	var generation, classified uint64
	if b := s.cfg.Budget; b != nil {
		b.mu.Lock()
		_, epoch := b.cacheCut()
		generation = b.generation + epoch
		free := s.readers.spare()
		// Only the net decrease in idle workspace would be refunded.
		// A classifier can outlive the session whose floor it borrowed.
		classified = uint64(free - min(free, max(0, b.readerBalance)))
		r.workspace += uint64(free)
		r.workspaceUse += uint64(s.readers.floor - free)
		r.carrier = uint64(s.readers.bootstrap + s.readers.additional)
		var readerCarry uint64
		lo, readerCarry = bits.Add64(lo, r.carrier+uint64(free), 0)
		hi += readerCarry
		for _, w := range [...]*budgetAllowance{s.sendMemory, s.openMemory, s.datagramMemory} {
			if w == nil || w.writerGrants == nil {
				continue
			}
			n := w.available.Load()
			gap := uint64(debt(n-int64(w.held)) - debt(n))
			r.workspace += w.granted + gap
			r.workspaceUse -= min(gap, uint64(w.floor-max(n, 0)))
			var carry uint64
			lo, carry = bits.Add64(lo, w.granted+gap, 0)
			hi += carry
		}
		b.unlock()
	}
	m := r.snapshot(generation, hi, lo, v)
	m.NetReleasable -= min(m.NetReleasable, classified)
	return m
}

// gapCharges is maintained by ACK and release, never by the observer.
// Each segment with an ACK above a hole holds one reference to its root.
// Repeated views and ACKs on different directions count capacity once.
type gapCharges struct {
	refs  map[pin]int
	bytes uint64
}

func (p pin) capacity() uint64 {
	if p.blk != nil {
		return blockSize
	}
	if p.rb != nil {
		return uint64(cap(p.rb.B))
	}
	return 0
}

// Ownership of a view does not change the identity of its backing.
func (p pin) root() pin {
	p.raw = false
	return p
}

func (g *gapCharges) mark(q *sendQ, lo, hi uint64) {
	if q.sendSegments == nil {
		return
	}
	for i := q.segmentAt(lo); i < len(q.segs); i++ {
		sg := &q.segs[i]
		if !sg.none() && len(sg.b) != 0 {
			if sg.gapEnd == 0 {
				if g.refs == nil {
					g.refs = make(map[pin]int)
				}
				root := sg.root()
				n := g.refs[root]
				if n == 0 {
					g.bytes += root.capacity()
				}
				g.refs[root] = n + 1
			}
			sg.gapEnd = max(sg.gapEnd, min(sg.end, hi))
		}
		if sg.end >= hi {
			break
		}
	}
}

// Called before the send queue drops its pins. Only the newly covered
// prefix can lose references, including part of its last segment.
func (g *gapCharges) release(q *sendQ, prefix uint64) {
	if q.sendSegments == nil || len(g.refs) == 0 {
		return
	}
	for i := range q.segs {
		sg := &q.segs[i]
		if sg.gapEnd != 0 && sg.gapEnd <= prefix {
			sg.gapEnd = 0
			root := sg.root()
			if n := g.refs[root]; n == 1 {
				delete(g.refs, root)
				g.bytes -= root.capacity()
			} else {
				g.refs[root] = n - 1
			}
		}
		if sg.end >= prefix {
			break
		}
	}
}
