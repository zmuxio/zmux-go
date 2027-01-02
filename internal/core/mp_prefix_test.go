package core

import (
	"bytes"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

type prefixReplay struct {
	t           *testing.T
	sim         *cwSim
	st          *Stream
	source, alt *Pipe
}

func newPrefixReplay(t *testing.T) prefixReplay {
	t.Helper()
	return newSeededPrefixReplay(t, [2]uint64{15, 23})
}

func newSeededPrefixReplay(t *testing.T, seeds [2]uint64) prefixReplay {
	t.Helper()
	cfg := cwMPConfigs()
	for i := range cfg {
		cfg[i].Policy, cfg[i].TraceStreams, cfg[i].Probation = PolicySpreadETA, true, -1
		cfg[i].SessionPolicy.StabilityHold = -1
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, Millisecond)
	m.seed(seeds)
	m.established()
	alt := m.join()
	m.run(500*Millisecond, func() bool { return false })
	// A record sent on the last tick can arrive on the next tick.
	// Deliver queued records before switching to manual delivery.
	for _, link := range m.links {
		if n := len(link.q); n != 0 {
			m.now = maxT(m.now, link.q[n-1].at)
		}
	}
	for i := range 2 {
		m.end[i].SetNow(m.now)
		m.deliver(i)
	}
	for from, end := range m.end {
		for _, p := range end.pipes {
			sent := p.out.lanes[0].pos
			received := m.end[from^1].pipe(p.id).in.lanes[0].pos
			if sent != received {
				t.Fatalf("replay handoff side %d pipe %d: sent=%d received=%d", from, p.id, sent, received)
			}
		}
	}
	s := m.end[0]
	s.workProbe = &workProbe{uncertainty: 1}
	st, err := s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range s.pipes {
		p.mp.rtt = rttEst{}
		*p.mp.quality = pathQuality{pathSignals: &p.path().signals, path: p.path()}
		p.path().signals = pathSignals{}
		rtt := 277 * Millisecond
		if p.id == alt {
			rtt = 300 * Millisecond
		}
		routingReading(s, p, 2e6, rtt, 0)
		p.mp.rtt.rttvar = 0
		s.healthProof(p, DirOut)
		p.mp.measuredGen = p.mp.health.send.generation
		// Complete setup records already delivered to the peer.
		if e := s.mpAckEntry(wire.AckEntry{PipeID: p.id, Position: p.out.lanes[0].pos}, s.now, p); e != nil {
			t.Fatal(e)
		}
		routingReading(s, p, 2e6, rtt, 0)
	}
	return prefixReplay{t: t, sim: m, st: st, source: s.pipe(0), alt: s.pipe(alt)}
}

func (x prefixReplay) put(p *Pipe, b []byte) [][]byte {
	x.t.Helper()
	if len(b) > 0 {
		if n, err := x.sim.end[0].Write(x.st, b, false); n != len(b) || err != nil {
			x.t.Fatalf("write %d of %d: %v", n, len(b), err)
		}
	}
	if p != x.source || x.st.opened {
		return x.transmit(0, p.id)
	}
	s := x.sim.end[0]
	x.alt.mp.topologyOut = true
	s.mp.invalidateCandidates()
	batch := x.transmit(0, p.id)
	x.alt.mp.topologyOut = false
	s.mp.invalidateCandidates()
	if x.st.opened && s.mp.prefixScheduler != nil {
		x.sim.now = x.sim.now.Add(Millisecond)
		x.proveAlternative()
		s.HandleTimeout(x.sim.now)
	}
	return batch
}

func (x prefixReplay) proveAlternative() {
	s, p := x.sim.end[0], x.alt
	s.SetNow(x.sim.now)
	s.enablePathQuality(p)
	p.mp.rtt = rttEst{has: true, minV: validity{expires: Never}, min: 100 * Millisecond, smoothed: 100 * Millisecond}
	*p.mp.quality = pathQuality{pathSignals: &p.path().signals, path: p.path()}
	p.path().signals = pathSignals{}
	routingReading(s, p, 2e6, 100*Millisecond, 0)
	p.mp.measuredGen = p.mp.health.send.generation
	p.mp.deliveryAt, p.mp.deliveryGen, p.mp.deliveryCost = s.now, p.mp.measuredGen, s.provenCost(p)
	s.pathRTTChanged(p, true)
	s.armPathDeadline(p, pathStall)
}

func (x prefixReplay) transmit(from int, pipe uint64) [][]byte {
	s := x.sim.end[from]
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(pipe, 0, b, DefaultBatch, x.sim.now) {
		return nil
	}
	var records [][]byte
	for _, r := range b.Messages() {
		records = append(records, bytes.Clone(r))
	}
	s.WriteDone(b, b.Len(), nil, x.sim.now)
	return records
}

func (x prefixReplay) arrive(pipe uint64, msg [][]byte, now Time) {
	x.sim.now = now
	for _, m := range msg {
		receiveMessageTest(x.sim.end[1], pipe, 0, m, now)
	}
}

func (x prefixReplay) ackOriginal() {
	x.t.Helper()
	s := x.sim.end[0]
	if e := s.mpAckEntry(wire.AckEntry{PipeID: x.source.id, Position: x.source.out.lanes[0].pos}, x.sim.now, nil); e != nil {
		x.t.Fatal(e)
	}
}

func TestSpreadETAPrefixRepairAfterCollapse(t *testing.T) {
	x := newSeededPrefixReplay(t, [2]uint64{15, 23})
	s, peer := x.sim.end[0], x.sim.end[1]
	want := bytes.Repeat([]byte{7}, 256)
	original := x.put(x.source, want)
	deadline := s.mp.prefixNext()
	s.HandleTimeout(deadline - 1)
	if s.mp.prefixBytes != 0 {
		t.Fatal("repair queued before the cap")
	}
	x.sim.now = deadline
	s.HandleTimeout(deadline)
	repair := x.put(x.alt, nil)
	if len(repair) == 0 || s.mp.prefixBytes < uint64(len(want)) {
		t.Fatal("active original did not reserve and hand off a repair")
	}
	x.arrive(x.alt.id, repair, deadline.Add(50*Millisecond))
	remote, ok := peer.TryAccept(true)
	if !ok {
		t.Fatal("repair did not open the remote stream")
	}
	got := make([]byte, len(want))
	if n, _, err := peer.Read(remote, got); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatalf("repaired prefix read %d of %d: %v", n, len(got), err)
	}
	s.makeSuspect(x.source)
	if x.st.snd.mps.resend.len() != 0 {
		t.Fatal("suspicion duplicated the in-flight repair")
	}
	x.arrive(x.source.id, original, x.sim.now.Add(Millisecond))
	if n, _, err := peer.Read(remote, got); n != 0 || err != nil {
		t.Fatalf("late original delivered a duplicate: %d, %v", n, err)
	}
	if err := s.mpAckEntry(wire.AckEntry{PipeID: x.alt.id, Position: x.alt.out.lanes[0].pos}, x.sim.now, x.alt); err != nil {
		t.Fatal(err)
	}
	if s.mp.prefixBytes != 0 {
		t.Fatal("repair ACK did not release the reservation")
	}
}

func TestPrefixRepairOriginalACKCancels(t *testing.T) {
	for _, when := range []string{"before deadline", "at deadline", "after reservation"} {
		t.Run(when, func(t *testing.T) {
			x := newPrefixReplay(t)
			s := x.sim.end[0]
			x.put(x.source, bytes.Repeat([]byte{7}, 256))
			deadline := s.mp.prefixNext()
			if when != "before deadline" {
				x.sim.now = deadline
			}
			if when == "after reservation" {
				s.HandleTimeout(deadline)
				if s.mp.prefixBytes == 0 {
					t.Fatal("no repair pending for the cancellation test")
				}
			}
			x.ackOriginal()
			x.sim.now = deadline
			s.HandleTimeout(deadline)
			x.put(x.alt, nil)
			if s.mp.prefixBytes != 0 || x.st.snd.mps.resend.len() != 0 || s.SessionStats().BytesReinjected != 0 {
				t.Fatal("an original ACK did not cancel the unsent copy")
			}
		})
	}
}

func TestPrefixRepairNativeLossTakesPendingRange(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{7}, 256))
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	if s.mp.prefixBytes == 0 {
		t.Fatal("deadline did not reserve a pending repair")
	}
	// Even an unmeasured backup can take ordinary reinjection when the
	// original actually fails. Only speculative copies require fresh RTT.
	x.alt.mp.rtt.has = false
	s.makeSuspect(x.source)
	if s.mp.prefixBytes != 0 || x.st.snd.mps.resend.len() == 0 {
		t.Fatal("native loss did not inherit the pending range")
	}
	if len(x.put(x.alt, nil)) == 0 || s.SessionStats().BytesReinjected < 256 ||
		s.SessionStats().BytesOpportunistic != 0 {
		t.Fatal("native reinjection did not take over")
	}
}

func TestPrefixRepairSharesSessionCopyBound(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{3}, 256))
	bound := s.copyBound()
	// Another stream already reserved most of the existing redundant
	// copy budget. The timer may only use the remaining bytes.
	disjoint := &Stream{hasS: true}
	s.queueCopy(&x.alt.mp.copyQ, &copyRec{st: disjoint, end: bound - 128})
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	if live := s.mp.prefixBytes; live != 128 || s.copiesOutstanding() != bound {
		t.Fatalf("prefix reservation %d, all copies %d, shared limit %d", live, s.copiesOutstanding(), bound)
	}
}

func TestPrefixRepairRequiresTrustedAlternative(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{7}, 256))
	x.alt.mp.rtt.has = false
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	if s.mp.prefixBytes != 0 || x.st.snd.mps.resend.len() != 0 {
		t.Fatal("an unmeasured alternative justified a speculative copy")
	}
}

func TestPrefixRepairWaitsForPeerAttachment(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{7}, 256))
	x.alt.mp.peer = peerPending
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	if s.mp.prefixBytes != 0 || x.st.snd.mps.resend.len() != 0 {
		t.Fatal("unconfirmed alternative reserved a speculative copy")
	}

	s.sawPeer(x.alt)
	x.proveAlternative()
	s.HandleTimeout(x.sim.now)
	if s.mp.prefixBytes == 0 || len(x.put(x.alt, nil)) == 0 {
		t.Fatal("peer attachment did not make the alternative eligible")
	}
}

func TestPrefixRepairUnrelatedACKKeepsCap(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{7}, 512))
	preceding := x.source.out.lanes[0].pos
	var err error
	x.st, err = s.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	x.put(x.source, bytes.Repeat([]byte{8}, 256))
	_, original := s.prefixHead(x.st, 0, nil)
	due := original.confirm
	x.sim.now = due - 1
	s.SetNow(x.sim.now)
	if e := s.mpAckEntry(wire.AckEntry{PipeID: x.source.id, Position: preceding}, x.sim.now, nil); e != nil {
		t.Fatal(e)
	}
	s.HandleTimeout(due)
	if s.mp.prefixBytes == 0 || x.st.snd.mps.repair.source != x.source {
		t.Fatal("an unrelated ACK postponed the already observed cap")
	}
}

func TestResendTrimsNoncontiguousACK(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{7}, 256))
	st, m := x.st, x.st.snd.mps
	m.resend.add(64, 160)
	s.acked(&frameDesc{kind: dStream, id: st.id, off: 96, n: 32})
	if m.acked.prefix() != 0 || m.resend.covered(96, 128) != 0 {
		t.Fatal("higher ACK did not remove the pending range")
	}
	m.resend.add(64, 160) // stale enqueue: the encoder still has to trim
	for _, want := range []rng{{64, 96}, {128, 160}} {
		p, ok := s.planResend(st)
		if !ok || p.off != want.lo || p.off+p.n != want.hi {
			t.Fatalf("plan %+v contains acknowledged data, want %+v", p, want)
		}
		s.dropResend(m, p.off, p.off+p.n)
	}
	if _, ok := s.planResend(st); ok {
		t.Fatal("an ACKed hole was sent after both missing pieces")
	}
}

// TestPrefixRepairUsesTheCopyBudget: an opportunistic copy is admitted
// against the one copy budget of the session (the copies still owed and
// unacknowledged within max(spread_chunk, retransmit budget / 64)), not a
// separate rate: a repair that does not fit waits, and is admitted once the
// copies ahead of it are acknowledged.
func TestPrefixRepairUsesTheCopyBudget(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{3}, 256))
	bound := s.copyBound()
	// Copies of other data own all of the budget.
	other := &copyRec{st: x.st, off: 0, end: bound}
	s.queueCopy(&x.alt.mp.copyQ, other)
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	if s.mp.prefixPending != 0 || s.mp.prefixBytes != 0 {
		t.Fatal("a repair was admitted beyond the copy budget")
	}
	// Those copies are done: the next event admits the repair.
	s.cancelCopy(other)
	s.wakePrefix()
	s.HandleTimeout(x.sim.now)
	n := s.mp.prefixPending
	if n < 256 || len(x.put(x.alt, nil)) == 0 || s.stats.BytesOpportunistic != n {
		t.Fatalf("repair not admitted once the budget had room: pending %d, opportunistic %d", n, s.stats.BytesOpportunistic)
	}
	if s.copiesOutstanding() > s.copyBound() {
		t.Fatal("outstanding copies exceed the budget")
	}
	x.ackOriginal()
	if at := s.prefixTimers(s.now, false); at != Never {
		s.prefixTimers(at, true) // the judgement noted before the ACK
	}
	if s.mp.prefixBytes != 0 || s.prefixTimers(s.now, false) != Never {
		t.Fatal("ACK left repair bytes or a timer")
	}
}

// TestPrefixRepairReservationCountsOnce: a pending reservation is part of the
// outstanding copies, so a second one does not double the first.
func TestPrefixRepairReservationCountsOnce(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	s.mp.prefixScheduler = &prefixScheduler{}
	bound := s.copyBound()
	if !s.reservePrefixCredit(bound) {
		t.Fatal("the full budget should be available")
	}
	s.mp.prefixBytes += bound // as queuePrefixRepair does
	if s.reservePrefixCredit(1) {
		t.Fatal("a reservation beyond the budget was admitted")
	}
}

func TestPrefixRepairWaitsForInputInsteadOfPolling(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{7}, 256))
	x.alt.mp.rtt.has = false
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	if !s.mp.prefixWaiting || s.prefixTimers(s.now, false) < s.mp.aff.judgeAt {
		t.Fatalf("expired candidate waiting=%v next=%v now=%v judgment=%v", s.mp.prefixWaiting, s.prefixTimers(s.now, false), s.now, s.mp.aff.judgeAt)
	}
	x.proveAlternative()
	s.HandleTimeout(x.sim.now)
	if s.mp.prefixBytes == 0 {
		t.Fatal("new ACK evidence did not reconsider the registered candidate")
	}
}

func TestPrefixRepairResetCancelsPending(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{3}, 256))
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	if s.mp.prefixPending == 0 {
		t.Fatal("no reservation to reset")
	}
	s.Reset(x.st, 1)
	if s.mp.prefixBytes != 0 || s.mp.prefixPending != 0 {
		t.Fatal("reset left a pending speculative reservation")
	}
}

func TestResendFINAcknowledgedAboveGap(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{3}, 256))
	st, m := x.st, x.st.snd.mps
	end := st.snd.sent
	st.snd.finSent, m.finResend = true, true
	m.resend.add(0, end)
	s.acked(&frameDesc{kind: dStream, id: st.id, off: 64, n: end - 64, fin: true})
	p, ok := s.planResend(st)
	if !ok || p.off != 0 || p.n != 64 || p.fin {
		t.Fatalf("plan repeated a higher acknowledged fragment or FIN: %+v", p)
	}
	s.acked(&frameDesc{kind: dStream, id: st.id, off: 0, n: 64})
	if st.snd.state != sendDataRecvd || m.resend.len() != 0 || m.finResend {
		t.Fatal("filling the lower gap failed to finish the already acknowledged FIN")
	}
}

func TestPrefixRepairOriginalCanArriveBeforeCommittedCopy(t *testing.T) {
	x := newPrefixReplay(t)
	s, peer := x.sim.end[0], x.sim.end[1]
	want := bytes.Repeat([]byte{9}, 256)
	if n, err := s.Write(x.st, want, true); err != nil || n != len(want) {
		t.Fatalf("write plus FIN: %d, %v", n, err)
	}
	original := x.put(x.source, nil)
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	copyBatch := x.put(x.alt, nil)
	if len(copyBatch) == 0 || s.stats.BytesOpportunistic == 0 {
		t.Fatal("no committed copy")
	}
	x.arrive(x.source.id, original, x.sim.now.Add(Millisecond))
	st, ok := peer.TryAccept(true)
	if !ok {
		t.Fatal("original did not open the stream")
	}
	got := make([]byte, len(want))
	n, end, err := peer.Read(st, got)
	if err != nil || n != len(want) || !end || !bytes.Equal(got, want) {
		t.Fatalf("original data and FIN: %d, %v, %v", n, end, err)
	}
	x.arrive(x.alt.id, copyBatch, x.sim.now.Add(Millisecond))
	n, end, err = peer.Read(st, got)
	if err != nil || n != 0 || !end {
		t.Fatalf("late copy changed the completed stream: %d, %v, %v", n, end, err)
	}
}

func TestPrefixRepairClosingDoesNotArmTimer(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{3}, 256))
	deadline := s.mp.prefixNext()
	s.Close(0, nil)
	s.SetNow(deadline)
	s.wakePrefix()
	if s.prefixTimers(deadline, true) != Never || s.mp.prefixPending != 0 {
		t.Fatal("closing session created an anticipatory repair")
	}
}

func TestPrefixRepairInvalidTargetDoesNotBlockNewData(t *testing.T) {
	for _, assembly := range []bool{false, true} {
		name := "scheduler"
		if assembly {
			name = "assembly"
		}
		t.Run(name, func(t *testing.T) {
			x := newPrefixReplay(t)
			s := x.sim.end[0]
			x.put(x.source, bytes.Repeat([]byte{3}, 256))
			x.sim.now = s.mp.prefixNext()
			s.HandleTimeout(x.sim.now)
			if s.mp.prefixPending == 0 {
				t.Fatal("fixture did not reserve the original")
			}

			x.alt.mp.rtt.has = false
			before := x.st.snd.sent
			m := x.st.snd.mps
			if assembly {
				var d decision
				s.newDecision(&d, x.alt, nil)
				if s.sendChunk(&recWriter{}, x.st, &d) != chunkSkip || m.resend.len() != 0 {
					t.Fatal("encoder did not cancel its stale speculative target")
				}
			}
			const newBytes = 4096
			x.put(x.source, bytes.Repeat([]byte{7}, newBytes))
			x.put(x.alt, nil) // ordinary placement may prefer the other path
			if x.st.snd.sent != before+newBytes || s.mp.prefixPending != 0 || m.resend.len() != 0 {
				t.Fatalf("stale repair blocked new data: sent=%d (was %d), pending=%d, resend=%d",
					x.st.snd.sent, before, s.mp.prefixPending, m.resend.len())
			}

			other, err := s.TryOpen(true, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			x.st = other
			x.put(x.source, bytes.Repeat([]byte{1}, 256))
			_, original := s.prefixHead(other, 0, nil)
			if original == nil {
				t.Fatal("second stream did not register its original")
			}
			// Account for the alternative's own queued placement.
			x.sim.now = original.confirm
			x.proveAlternative()
			_, due, _ := s.prefixTarget(s.buildGate(&s.mp.gateBuf), other, x.source, original.sent, original.d.n)
			if due == Never {
				t.Fatal("no eligible target")
			}
			x.sim.now = max(x.sim.now, due)
			s.HandleTimeout(x.sim.now)
			if other.snd.mps.repair.source != x.source || s.mp.prefixPending == 0 {
				t.Fatal("a different stream could not reserve the released credit")
			}
		})
	}
}

func TestPrefixRepairChecksConstantEntriesPerACK(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	st := x.st
	x.put(x.source, bytes.Repeat([]byte{7}, 256))
	ol := x.source.out.lanes[0]
	expired := s.mp.prefixNext()

	const count, size = 1000, 16
	if n, err := s.Write(st, make([]byte, (count-1)*size), false); n != (count-1)*size || err != nil {
		t.Fatalf("could not stage %d retained records: %v", count, err)
	}
	// Model one stream spread over many handed-off records, so the fixture
	// controls frame size and ACK progression independently of coalescing.
	for i := 1; i < count; i++ {
		prev := ol.log.at(ol.log.n - 1)
		off := st.snd.sent
		r := retained{
			end: prev.end + size, confirm: expired,
			d: frameDesc{kind: dStream, id: st.id, off: off, n: size, fresh: true},
		}
		st.snd.sent += size
		s.mp.retain(size)
		ol.prefixCount++
		ol.log.seed(r)
		s.trackPrefix(st, x.source, ol.log.at(ol.log.n-1))
	}
	ol.pos = ol.log.at(ol.log.n - 1).end
	// Keep the known prefix blocked on a route so every ACK can cause a
	// retry, including ACKs unrelated to the missing prefix.
	x.alt.mp.rtt.has = false
	s.SetNow(expired)
	s.prefixTimersExamined(expired, true, nil)
	for i := range count {
		if ol.log.n == 0 {
			t.Fatalf("retention log emptied at ACK %d", i)
		}
		pos := ol.log.at(0).end
		ol.acked = pos
		s.ackLog(ol, pos)
		s.mpLaneAdvanced(x.source, ol)
		examined := 0
		s.prefixTimersExamined(expired, true, &examined)
		if examined > 3 {
			t.Fatalf("ACK %d examined %d retained originals, want at most 3", i, examined)
		}
	}
	if ol.prefixCount != 0 || s.mp.prefixFirst != nil || s.mp.prefixLast != nil {
		t.Fatal("draining the original log left indexed candidates")
	}
}

func TestPrefixRepairLaneCountTracksOriginalsAndNativeLoss(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	ol := x.source.out.lanes[0]
	x.put(x.source, bytes.Repeat([]byte{3}, 256))
	if ol.prefixCount == 0 {
		t.Fatal("handoff did not register original candidates on the lane")
	}
	x.ackOriginal()
	if ol.prefixCount != 0 {
		t.Fatal("acknowledgement did not retire the original lane count")
	}
	x.alt.mp.topologyOut = true
	s.mp.invalidateCandidates()
	x.put(x.source, bytes.Repeat([]byte{4}, 256))
	x.alt.mp.topologyOut = false
	s.mp.invalidateCandidates()
	if ol.prefixCount == 0 {
		t.Fatal("second handoff did not register an original")
	}
	s.reinjectPipe(x.source)
	if ol.prefixCount == 0 {
		t.Fatal("a suspicion ended the tracking of an original that is still in flight")
	}
	x.ackOriginal()
	if ol.prefixCount != 0 || s.mp.prefixFirst != nil {
		t.Fatal("late ACK did not retire the original")
	}
}

func TestPrefixRepairKeepsReservationWhileTargetWrites(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{1}, 256))
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	m := x.st.snd.mps
	repair := m.repair
	pending := s.mp.prefixPending
	if pending == 0 {
		t.Fatal("fixture did not queue a repair")
	}

	busy := GetBatch()
	defer PutBatch(busy)
	busy.Pipe, busy.owner = x.alt.id, x.alt.out.lanes[0]
	x.alt.out.lanes[0].writing = true
	x.alt.out.lanes[0].stallAt = s.now
	x.put(x.source, nil)
	if m.repair != repair || s.mp.prefixPending != pending || !m.resend.contains(repair.sent, repair.hi) {
		t.Fatal("a busy writer canceled its pending repair")
	}

	s.WriteDone(busy, busy.Len(), nil, x.sim.now)
	if len(x.put(x.alt, nil)) == 0 || s.mp.prefixPending != 0 || m.resend.len() != 0 ||
		s.stats.BytesOpportunistic != pending {
		t.Fatal("available target did not send the preserved repair")
	}
}

func TestPrefixRepairCanRetrySameRangeAfterLostEligibility(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{1}, 256))
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	m := x.st.snd.mps
	old := m.repair
	if old.source == nil {
		t.Fatal("fixture did not queue a repair")
	}
	x.alt.mp.rtt.has = false
	x.alt.path().re = rateEst{}
	x.put(x.source, bytes.Repeat([]byte{2}, 32))
	x.put(x.alt, nil)
	if m.repair.source != nil || s.mp.prefixPending != 0 || m.oppSent.covered(old.sent, old.hi) != 0 {
		t.Fatalf("lost eligibility left repair %+v, pending %d, copied %d", m.repair, s.mp.prefixPending, m.oppSent.covered(old.sent, old.hi))
	}
	s.HandleTimeout(x.sim.now)
	if s.mp.prefixNext() <= s.now || s.mp.prefixPending != 0 {
		t.Fatal("lost evidence kept polling the expired cap")
	}
	x.proveAlternative()
	s.HandleTimeout(x.sim.now)
	if m.repair.source != x.source || m.repair.lo != old.lo || m.repair.hi < old.hi ||
		len(x.put(x.alt, nil)) == 0 {
		t.Fatal("next deadline did not repair the same missing range")
	}
}

func TestPrefixRepairSuspectSourceWaitsForPipeState(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{1}, 256))
	expired := s.mp.prefixNext()
	x.source.mp.out = OutSuspect
	s.SetNow(expired)
	s.prefixTimers(expired, true)
	if s.mp.prefixWaiting || !s.mp.prefixStateWaiting {
		t.Fatal("suspect source did not park specifically on pipe state")
	}

	b := GetBatch()
	defer PutBatch(b)
	b.Pipe = x.source.id
	for i := range 8 {
		now := expired.Add(Duration(i+1) * Millisecond)
		s.WriteDone(b, b.Len(), nil, now)
		var examined int
		if s.prefixTimersExamined(now, true, &examined) < s.mp.aff.judgeAt || examined != 0 {
			t.Fatalf("write completion %d scanned %d dormant candidates", i, examined)
		}
	}
	x.source.mp.out = OutActive
	s.emitPipeState(x.source)
	s.prefixTimers(s.now, true)
	if s.mp.prefixPending == 0 {
		t.Fatal("pipe state transition did not wake the dormant repair")
	}
}

func TestPrefixRepairNativeLossAfterPartialSubmission(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{1}, 512))
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)

	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(x.alt.id, 0, b, 128, x.sim.now) {
		t.Fatal("no partial repair batch")
	}
	s.WriteDone(b, b.Len(), nil, x.sim.now)
	m := x.st.snd.mps
	r := m.repair
	if r.sent <= r.lo || r.sent >= r.hi {
		t.Fatalf("expected a partially submitted repair, got %+v", r)
	}
	s.makeSuspect(x.source)
	if s.mp.prefixPending != 0 || s.mp.prefixBytes != r.sent-r.lo ||
		m.repair.hi != r.sent || m.resend.covered(r.lo, r.sent) != 0 ||
		!m.resend.contains(r.sent, r.hi) {
		t.Fatalf("loss did not preserve the in-flight copy and transfer the tail: %+v", m.repair)
	}

	stats := s.SessionStats()
	x.put(x.alt, nil)
	got := s.SessionStats()
	if got.BytesReinjected-stats.BytesReinjected != r.hi-r.sent ||
		got.BytesOpportunistic != stats.BytesOpportunistic {
		t.Fatalf("native retransmission used the repair budget: before %+v after %+v", stats, got)
	}
	if err := s.mpAckEntry(wire.AckEntry{PipeID: x.alt.id, Position: x.alt.out.lanes[0].pos}, x.sim.now, nil); err != nil {
		t.Fatal(err)
	}
	if s.mp.prefixBytes != 0 {
		t.Fatal("acknowledging the submitted copy did not release its reservation")
	}
}

// The wait for a gap starts again when the prefix before it grows, and the
// copy spends the replica allowance.
func TestPrefixRepairClockAndAllowance(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{1}, 256))
	split := x.source.out.lanes[0].pos
	x.sim.now = x.sim.now.Add(Millisecond)
	x.alt.mp.topologyOut = true
	s.mp.invalidateCandidates()
	x.put(x.source, bytes.Repeat([]byte{2}, 256))
	x.alt.mp.topologyOut = false
	s.mp.invalidateCandidates()
	x.sim.now = x.sim.now.Add(100 * Millisecond)
	s.SetNow(x.sim.now)
	if e := s.mpAckEntry(wire.AckEntry{PipeID: x.source.id, Position: split}, s.now, x.source); e != nil {
		t.Fatal(e)
	}
	_, r := s.prefixHead(x.st, x.st.snd.mps.acked.prefix(), nil)
	if r == nil || r.d.off == 0 {
		t.Fatal("no gap left")
	}
	routingReading(s, x.source, 2e6, 277*Millisecond, 0)
	x.proveAlternative()
	_, due, _ := s.prefixTarget(s.buildGate(&s.mp.gateBuf), x.st, x.source, r.sent, r.d.n)
	if due == Never || due <= s.now.Add(100*Millisecond) {
		t.Fatalf("due at %d, the prefix grew at %d; sent %d delivery %d until %d stall %d", due, s.now, r.sent, x.alt.mp.deliveryAt, s.deliveryUntil(x.alt), s.ackStallDeadline(x.alt))
	}
	room := s.replicaRoom()
	s.replicaBytes(room, true)
	x.sim.now = due
	x.proveAlternative()
	s.checkPrefixAt(s.now)
	s.prefixTimers(s.now, true)
	if s.mp.prefixPending != 0 {
		t.Fatal("copied without an allowance")
	}
	s.replicaBytes(5*256, false)
	s.checkPrefixAt(s.now)
	s.prefixTimers(s.now, true)
	before := s.replicaRoom()
	if x.put(x.alt, nil); s.stats.BytesOpportunistic != 256 || before-s.replicaRoom() != 256 {
		t.Fatalf("copied %d, charged %d", s.stats.BytesOpportunistic, before-s.replicaRoom())
	}
}

// A byte sent twice stays where it is when both pipes get slow. Once the pipe
// of its copy has failed, that copy no longer counts.
func TestLeaveSlowNoThirdCopy(t *testing.T) {
	for _, fail := range []bool{false, true} {
		x := newPrefixReplay(t)
		s := x.sim.end[0]
		x.put(x.source, bytes.Repeat([]byte{7}, 4<<10))
		third := nonNil(s.pipe(x.sim.join()))
		s.healthProof(third, DirOut)
		third.mp.awaitingProof, third.mp.prob.on, third.mp.health.snapshot.Send.Settled = false, false, true
		x.proveAlternative()
		m, end := x.st.snd.mps, x.st.snd.sent
		routingReading(s, x.source, 1e3, 277*Millisecond, 0)
		leave := func(q *Pipe) uint64 {
			m.bind = binding{pipe: q.id, set: true}
			s.cfg.Policy = PolicyAffinity
			s.mp.invalidateCandidates()
			if s.copyTarget(s.buildGate(&s.mp.gateBuf), x.st) != q {
				t.Fatal("not a target")
			}
			s.leaveSlow(s.buildGate(&s.mp.gateBuf), x.st)
			return m.resend.covered(0, end)
		}
		s.reinjectPipe(x.source)
		x.transmit(0, x.alt.id)
		if got := m.oppSent.covered(0, end); got != end || m.resend.len() != 0 {
			t.Fatalf("copied %d of %d", got, end)
		}
		want := uint64(0)
		if fail {
			s.failPipe(x.alt, wire.PipeFailed, nil)
			want = end
		} else {
			routingReading(s, x.alt, 1e3, 100*Millisecond, 0)
		}
		routingReading(s, third, 8e6, 20*Millisecond, 0)
		if got := leave(third); got != want {
			t.Errorf("failed %v: %d bytes go to the third pipe, want %d", fail, got, want)
		}
	}
}

func TestPrefixRepairDestinationFailureKeepsOriginal(t *testing.T) {
	x := newPrefixReplay(t)
	s := x.sim.end[0]
	x.put(x.source, bytes.Repeat([]byte{7}, 256))
	x.sim.now = s.mp.prefixNext()
	s.HandleTimeout(x.sim.now)
	x.put(x.alt, nil)
	m := x.st.snd.mps
	n := m.prefixCopies.covered(0, x.st.snd.sent)
	if n == 0 || s.mp.prefixBytes != n {
		t.Fatal("repair did not hand off")
	}
	s.failPipe(x.alt, wire.PipeFailed, nil)
	if s.mp.prefixBytes != 0 || m.prefixCopies.len() != 0 || m.resend.len() != 0 {
		t.Fatal("lost destination queued a copy back onto the original pipe")
	}
	s.makeSuspect(x.source)
	if m.resend.covered(0, n) != n || m.resend.len() != 1 {
		t.Fatal("source suspicion did not queue exactly the missing range")
	}
	x.ackOriginal()
	if m.resend.len() != 0 {
		t.Fatal("original ACK did not cancel the inherited work")
	}
}
