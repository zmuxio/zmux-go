package core

import (
	"cmp"
	"slices"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// ackState is the acknowledgement machinery of a session with
// acknowledgement: PIPE_ACK generation for inbound
// pipes and processing for outbound ones, with the per-pipe RTT
// estimator. Single-pipe sessions keep nothing else (no retention).
type ackState struct {
	pending, spare *ackSnapshot
	s              *Session
	qualityAt      Time
	qualitySeq     uint64
	// lossBase is, per physical carrier, the counter sample the last
	// committed loss report ended at. A carrier without one starts at the
	// sample taken when it was attached.
	lossBase      map[*carrierstats.Sampler]carrierstats.Observation
	ackTime       uint64   // the AckTime of the PIPE_ACK being processed (timed)
	threshold     uint64   // own zmux_ack_threshold
	delay         Duration // own zmux_max_ack_delay
	peerDelay     Duration // peer's zmux_max_ack_delay
	peerThreshold uint64   // peer's zmux_ack_threshold
	at            Time
	positions     bool // a lane advanced after the last discharged snapshot
	immediate     bool // a PIPE_PING asked for an immediate PIPE_ACK
	timed         bool // the PIPE_ACK being processed carried ACK Time
	// An ack-eliciting record arrived on an inbound pipe without a
	// PIPE_ACK during the preceding zmux_max_ack_delay: acknowledged at
	// once, so that a sparse record is not held back by the delay and
	// the RTT samples stay free of it.
	prompt bool
	woken  ackWake
	// Since the last PIPE_ACK that discharged the acknowledgement: an
	// ack-eliciting frame other than PIPE_PING arrived (other), and a
	// PIPE_PING arrived on a pipe pair without a usable outbound direction
	// (pairless). Either sends the answer to a PIPE_PING on the primary
	// pipe too.
	other, pairless bool
	// lossFirst gives the loss entries of the next quality report its room
	// first; it flips when a report leaves out a due entry.
	lossFirst bool
}

type ackWake uint8

const (
	ackWaiting ackWake = iota
	ackPrompt
	ackDeadline
)

// pipeSend is the sender's view of an outbound pipe as a whole, counted
// in send order across its lanes: estimates and
// detection use its cumulative acknowledgement point.
type pipeSend struct {
	pace          Deadline[*Pipe]
	lim           *limiter // carrier queue limiter; nil when not paced
	deliverySpace ackSpace[uint64]
	deliveryEnds  fifo[uint64] // outstanding eliciting record ends in send order
	sampleSpace   ackSpace[sample]
	samples       fifo[sample] // per ack-eliciting batch in flight (ends in send order)

	// The send time of the last batch an earlier advance acknowledged, and
	// when that advance arrived (paced).
	prevSent, prevAckAt Time
	so                  uint64 // send-order number of the next byte
	cum                 uint64 // cumulative acknowledgement point
	deliveredHeld       uint64 // already delivered beyond the cumulative position
	deliveredAt         Time
	firstSentAt         Time
	pathStart           uint64 // send order where the present path began
	dataEnd             uint64 // send order after the last batch with paced data
	elicitEnd           uint64 // send order after the last ack-eliciting byte
	prevOK              bool
	// gated: the carrier, which reports a backlog but has no low-water
	// mark, holds a mark's worth unsent; pace is the re-check (gateRoom).
	gated bool
	// For delivery windows: the send-order positions of the last
	// application-limited moment and of the last block by peer credit.
	appBubble, creditBubble uint64
	// heldUntil is the delivery that fills the gap of the last hold by this
	// endpoint's limiter or shaper that data waited for.
	heldUntil uint64
	// delivery is the open delivery window. qualityPending merges the
	// windows since the last report; qualityReady is a merged span that
	// reached the interval bound and waits for the next report.
	delivery                     deliveryWindow
	qualityPending, qualityReady *MeasuredDelivery
	// Carrier loss reports: when newly acknowledged bytes request the next
	// counter sample, and the publication of the sampler examined last.
	sampleDue   Time
	lossChecked uint64
}

// sendSeg maps lane positions [pos, end) to send order from so; coarse
// when it absorbed a batch that was not contiguous in send order, so the
// map is a lower bound inside it.
type sendSeg struct {
	pos, end, so uint64
	coarse       bool
}

// laneTop returns one past the send-order number of byte pos-1 of the lane,
// the byte from whose arrival the peer counts the entry's ACK Delay;
// not known outside the map or inside a coarse
// segment.
func laneTop(ol *outLane, pos uint64) (uint64, bool) {
	for i := range ol.segs.n {
		g := ol.segs.at(i)
		if g.pos < pos && pos <= g.end {
			return g.so + (pos - g.pos), !g.coarse
		}
	}
	return 0, false
}

type sample struct {
	end         uint64
	sent        Time
	delivered   uint64
	deliveredAt Time
	firstSentAt Time
	epoch       uint64 // rateEst.blockEpoch at send
	unsent      uint64 // the bytes the carrier had yet to take then
	bubble      bool   // sent while an application-limited bubble was in flight

	drained bool // first write into an empty pipe
	coarse  bool // multiple unpriced handoffs, no timing or rate estimate
	// The batch carries the PIPE_PING sent because the pipe became suspect:
	// its RTT sample is taken despite a
	// suspicion since its sending when the path delivered it at its own
	// pace (paced).
	probe  bool
	stream bool // the sampled batch carried STREAM payload besides redundant copies, which neither prove nor disprove a backlog
	merged bool // absorbed earlier batches, which begin before end-lead
	// what keeps the bytes it acknowledges from proving a backlog; an
	// absorbed batch's limits are kept
	limits deliveryLimits
	// the pipe's bytes unacknowledged ahead of it when it was sent: its
	// own backlog, which a queue-proven range must have waited behind
	backlog uint64
	ahead   Duration // what the service needs for the bytes sent ahead of it in a burst
	// The batch spans [end-lead, end+rest) in send order, all sent at sent;
	// the bytes after end elicit nothing.
	lead, rest uint64
	origin     deliveryPoint // the last completed delivery when it was sent
	// The latest batch after this one that elicits nothing (an
	// acknowledgement alone), sent at tailSent over [tailStart, tailEnd);
	// tailEnd 0 when there is none.
	tailStart, tailEnd uint64
	tailSent           Time
}

// containsTop reports whether byte top-1 belongs to this write itself.
func (x *sample) containsTop(top uint64) bool {
	return top+max(x.lead, 1) > x.end && top <= x.end+x.rest
}

// byteSent returns the send time of the byte before send-order number top
// from the samples in flight: the byte whose arrival the peer's ACK Delay
// counts from. Bytes that elicit nothing after an
// ack-eliciting batch (an acknowledgement the endpoint sent after a
// PIPE_PING) arrive later than it, so the batch's own send time would
// overstate the RTT by the gap. The time is unknown when the byte was in an
// earlier one of several such batches, or in a batch a coarser sample
// absorbed; the advance then gives no RTT sample.
func byteSent(samples *fifo[sample], top uint64) (Time, bool) {
	for k := range samples.n {
		g := samples.at(k)
		if top > g.end+g.rest {
			continue
		}
		if g.coarse {
			return 0, false
		}
		// Byte end-1 is always the batch's own.
		if g.containsTop(top) {
			return g.sent, true
		}
		if k > 0 {
			if f := samples.at(k - 1); f.tailStart < top && top <= f.tailEnd {
				return f.tailSent, true
			}
		}
		return 0, false
	}
	if k := samples.n; k > 0 {
		if f := samples.at(k - 1); f.tailStart < top && top <= f.tailEnd {
			return f.tailSent, true
		}
	}
	return 0, false
}

type rttEst struct {
	smoothed Duration
	rttvar   Duration
	min      Duration
	minAt    Time
	minV     validity
	// The least sample since the minimum was last seen. It takes over when
	// the minimum expires, once it includes a write after the first report.
	candidate          Duration
	candidateAt, since Time
	latest             Duration
	latestAt           Time // when latest was taken; 0 before the first sample
	latestV            validity
	has, independent   bool
}

// update takes one transport RTT sample. A quiet sample
// (taken while the session is quiet, its answer returning on the probed
// pipe pair) does not enter the minimum once there is one. Samples within
// u agree, and the next one is due within term.
func (r *rttEst) update(sample, ackDelay, maxAckDelay Duration, now Time, quiet bool, u, term Duration) Duration {
	r.latest, r.latestAt = sample, now
	if !r.has {
		r.has = true
		r.min, r.minAt = sample, now
		r.minV.adopt(now, now, term)
		r.latestV = r.minV
		r.smoothed = sample
		r.rttvar = sample / 2
		return sample
	}
	if !quiet {
		switch {
		case sample <= r.min:
			since := now
			if r.min-sample <= u {
				since = r.minV.changed
			}
			r.min, r.minAt, r.candidate = sample, now, 0
			r.minV.adopt(now, since, term)
		case sample-r.min <= u:
			r.candidate = 0
			r.minV.renew(now, term)
		default:
			if r.candidate == 0 || r.independent && now.Sub(r.candidateAt) >= term && r.minV.holds(now) {
				r.since, r.candidate, r.candidateAt, r.independent = now, sample, now, false
			} else if sample <= r.candidate+u {
				r.candidate, r.candidateAt = min(r.candidate, sample), now
			}
			r.independent = r.independent || now.Sub(r.since) >= sample
			if r.independent && !r.minV.holds(now) {
				r.min, r.minAt, r.candidate = r.candidate, r.candidateAt, 0
				r.minV.adopt(now, r.since, term)
			}
		}
	}
	adj := sample
	ad := minD(ackDelay, maxAckDelay)
	if sample-ad >= r.min {
		adj = sample - ad
	}
	d := r.smoothed - adj
	if d < 0 {
		d = -d
	}
	r.latestV.adopt(now, r.minV.changed, term)
	r.rttvar = (3*r.rttvar + d) / 4
	r.smoothed = (7*r.smoothed + adj) / 8
	return adj
}

const defaultAckThreshold = 65536
const defaultAckDelay = 25 * Millisecond

func newAckState(s *Session) *ackState {
	a := &ackState{s: s, threshold: defaultAckThreshold, delay: defaultAckDelay, peerDelay: defaultAckDelay, peerThreshold: defaultAckThreshold, at: Never}
	if l := &s.cfg.Local; l.Has&wire.HasAckThreshold != 0 {
		a.threshold = l.AckThreshold
	}
	if l := &s.cfg.Local; l.Has&wire.HasAckDelay != 0 {
		a.delay = MulD(int64(l.MaxAckDelay), Millisecond)
	}
	if s.peer.Has&wire.HasAckDelay != 0 {
		a.peerDelay = MulD(int64(s.peer.MaxAckDelay), Millisecond)
	}
	if s.peer.Has&wire.HasAckThreshold != 0 {
		a.peerThreshold = s.peer.AckThreshold
	}
	return a
}

// srttMax is the largest smoothed RTT over outbound lanes with a sample.
func (a *ackState) srttMax() (Duration, bool) {
	var m Duration
	var has bool
	for _, p := range a.s.pipes {
		if p.out == nil || !p.liveOut() {
			continue
		}
		if d, ok := p.srtt(); ok {
			m, has = max(m, d), true
		}
	}
	return m, has
}

// onRecord accounts a processed inbound record of pipe p.
func (a *ackState) onRecord(p *Pipe, n uint64, f recordFacts, now Time) {
	a.positions = true
	if f.elicit {
		if p.in.elicit == 0 {
			a.at = minT(a.at, now.Add(a.delay))
		}
		p.in.elicit += n
		if !p.in.acked || now.Sub(p.in.ackedAt) >= a.delay || p.in.elicit >= a.threshold {
			a.prompt = true
		}
	}
	if f.pipePing {
		a.immediate = true
	}
	a.other = a.other || f.other
	a.handleTimeout(now)
}

func (a *ackState) laneEnded(il *inLane) {
	if il.pos > il.reported {
		a.immediate = true
		a.wakeWriters(a.s.now)
	}
}

// due reports whether the registered acknowledgement can be sent now.
func (a *ackState) due(now Time) bool {
	return a.immediate || a.prompt || now >= a.at || a.pending != nil
}

// paced reports whether the acknowledgement arriving now of the sample
// ending at samples.at(i-1), a suspicion's PIPE_PING, came apart from that of
// the bytes acknowledged before it by at least half the time between
// their sending: the path delivered them at their own pace, as on a path
// whose round trip exceeds T_suspect, and the sample measures that path.
// Released together after an outage (in one advance, or a gap that shrank
// to nothing), the sample would measure the outage, which no sample does.
func (ps *pipeSend) paced(i int, now Time) bool {
	last := ps.samples.at(i - 1)
	if i >= 2 || !ps.prevOK {
		return false // acknowledged together with earlier bytes, or nothing to compare
	}
	return now.Sub(ps.prevAckAt) >= last.sent.Sub(ps.prevSent)/2
}

// deadline is the latest time the pending acknowledgement may be sent:
// own zmux_max_ack_delay after the first ack-eliciting byte it covers,
// the one bound that a shaping delay of the
// record carrying it never passes; Never when none is pending.
func (a *ackState) deadline() Time {
	if a.pending != nil {
		return a.pending.at
	}
	return a.at
}

// nextTimeout is the earliest acknowledgement delay deadline.
func (a *ackState) nextTimeout() Time {
	if a.woken == ackWaiting || a.woken == ackPrompt && a.s.hasShapingDelay() {
		return a.deadline()
	}
	return Never
}

func (a *ackState) handleTimeout(now Time) {
	if (a.woken == ackWaiting || a.woken == ackPrompt && now >= a.deadline()) && a.due(now) {
		a.wakeWriters(now)
	}
}

func (a *ackState) wakeWriters(now Time) {
	a.woken = ackPrompt
	if now >= a.deadline() {
		a.woken = ackDeadline
	}
	a.s.wakeAllWriters()
}

// write adds a PIPE_ACK snapshot when one is due, or when unreported
// positions can ride along with credit frames (single pipe).
func (a *ackState) write(w *recWriter, now Time) {
	if a.due(now) || a.unreported() && a.s.creditPending() {
		a.writeSnapshot(w, &a.pending, true)
	}
}

type ackPosition struct {
	wire.AckEntry
	in   *inDir
	lane *inLane
}

// Only an unfinished snapshot needs storage between writes.
type ackSnapshot struct {
	entries []ackPosition
	sent    int
	at      Time
	again   bool // another request arrived during this snapshot
}

func (a *ackState) positionsAt(es []ackPosition, now Time) []ackPosition {
	for _, p := range a.s.pipes {
		if p.in == nil || p.retired() {
			continue
		}
		for _, il := range p.in.lanes {
			if il.pos == 0 {
				continue
			}
			delay := max(now.Sub(il.posAt)/Microsecond, 0)
			e := wire.AckEntry{PipeID: p.id, Lane: il.lane, Position: il.pos, Delay: uint64(delay)}
			es = append(es, ackPosition{AckEntry: e, in: p.in, lane: il})
		}
	}
	if len(es) > 1 {
		slices.SortFunc(es, func(x, y ackPosition) int {
			if n := cmp.Compare(x.PipeID, y.PipeID); n != 0 {
				return n
			}
			return cmp.Compare(x.Lane, y.Lane)
		})
	}
	return es
}

// Capture the positions and their time once. After the first frame,
// incoming records count towards the next acknowledgement.
func (a *ackState) writeSnapshot(w *recWriter, pending **ackSnapshot, discharge bool) bool {
	snap := *pending
	var buf [16]ackPosition
	var es []ackPosition
	now := a.s.now
	switch {
	case snap != nil:
		now, es = snap.at, snap.entries[snap.sent:]
	case a.spare != nil:
		snap, a.spare = a.spare, nil
		snap.at, snap.again = now, false
		snap.entries = a.positionsAt(snap.entries[:0], now)
		es = snap.entries
	default:
		es = a.positionsAt(buf[:0], now)
	}
	n := a.encodeSnapshot(w, es, now)
	complete := n == len(es)
	if *pending == nil && discharge && (n > 0 || complete) {
		a.discharge()
	}
	// Keep small snapshots on the stack unless another batch is needed.
	if snap == nil {
		if len(es) <= len(buf) && (complete || n == 0) {
			return complete
		}
		snap = &ackSnapshot{at: now, entries: slices.Clone(es)}
	}
	snap.sent += n
	if !complete && snap.sent != 0 {
		*pending = snap
		return false
	}
	resumed := *pending != nil
	*pending = nil
	if resumed && pending == &a.pending {
		// The continuation consumed the writer's permission.
		a.woken = ackWaiting
		a.handleTimeout(a.s.now)
	}
	snap.entries = recycle(snap.entries)
	snap.sent = 0
	a.spare = snap
	return complete
}

func (a *ackState) encodeSnapshot(w *recWriter, es []ackPosition, now Time) int {
	timed := a.s.feat.AckTime
	ackTime := uint64(now.Sub(a.s.start) / Microsecond)
	header := varint.SizeVarint(wire.TypePipeAck)
	if timed {
		header += varint.SizeVarint(ackTime)
	}
	initial := len(es)
	for len(es) > 0 {
		// Stop counting at the record boundary. controlFrame can also
		// open a new record for the first entry.
		n, k := header, 0
		for _, pos := range es {
			size := n + wire.AckEntryLen(pos.AckEntry)
			if k != 0 && !w.fits(size+varint.SizeVarint(uint64(k+1))) {
				break
			}
			n = size
			k++
		}
		n += varint.SizeVarint(uint64(k))
		part := es[:k]
		if !w.controlFrame(n, false, true, func(b []byte) []byte {
			b = wire.AppendPipeAckHeader(b, timed, ackTime, k)
			for _, pos := range part {
				b = wire.AppendAckEntry(b, pos.AckEntry)
			}
			return b
		}) {
			break
		}
		for _, pos := range part {
			pos.in.ackedAt, pos.in.acked = a.s.now, true
			pos.lane.reported = max(pos.lane.reported, pos.Position)
			if m := a.s.mp; m != nil {
				r := &m.clock.relief
				w.relief = w.relief || r.lane == pos.lane && pos.Position >= r.pos
			}
		}
		es = es[k:]
	}
	return initial - len(es)
}

func (a *ackState) discharge() {
	a.immediate, a.prompt, a.woken, a.other, a.pairless = false, false, ackWaiting, false, false
	a.at, a.positions = Never, false
	for _, p := range a.s.pipes {
		if p.in != nil {
			p.in.elicit = 0
		}
	}
}

// ackKeepMany bounds a pipe's unacknowledged RTT samples and a lane's
// activity marks: far more than any window in flight holds batches, so
// only a peer withholding acknowledgements reaches it.
const ackKeepMany = 1 << 14

// onSent records a produced batch for RTT samples and idle accounting.
// The PIPE_LANE record of an unconfirmed lane is outside the send order.
func (a *ackState) onSent(p *Pipe, ol *outLane, start uint64, w *recWriter, now Time, ahead uint64) {
	if w.activity {
		// Past ackKeepMany unacknowledged entries (a peer that withholds
		// PIPE_ACK on a pipe no limiter bounds) the newest absorbs the
		// next: its acknowledgement covers both.
		if k := ol.activity.n; k >= ackKeepMany || !ol.activitySpace.push(a.s, &ol.activity, ol.pos) {
			if k == 0 {
				ol.activityThrough = ol.pos
			} else {
				*ol.activity.at(k - 1) = ol.pos
			}
		}
	}
	if w.epochAnswer != 0 {
		ol.answers.push(epochAck{pos: ol.pos, n: w.epochAnswer})
	}
	if w.relief {
		a.s.reliefSent(p, ol)
	}
	if !ol.inSendOrder() {
		return
	}
	ps := &p.out.snd
	so := ps.so
	n := ol.pos - start
	if len(p.out.lanes) > 1 {
		ol.mapSendOrder(start, so)
	}
	ps.so += n
	p.path().lastFlight = now
	if w.anyElic {
		// Timing samples count a message batch as a whole.
		end := so + uint64(w.elicEnd)
		if w.framing == FramingRecords {
			end = ps.so
		}
		if ps.samples.n == 0 {
			// With data waiting, a pipe that ran empty between two writes
			// was not idle.
			if ps.lim != nil {
				ps.lim.idle(now, now.Sub(ps.deliveredAt))
			}
			ps.deliveredAt, ps.firstSentAt = now, now
			switch so {
			case ps.appBubble:
				ps.delivery.discard()
			case ps.creditBubble:
				ps.delivery.limits |= limitCredit
			}
		}
		// Only the eliciting prefix requires a cumulative acknowledgement.
		required := end
		if p.mp != nil {
			required = ps.sentDeliveryRecords(a.s, so, w.b.recs)
		}
		ps.elicitEnd = max64(ps.elicitEnd, required)
		x := p.path()
		if w.b != nil && w.b.carriesData() {
			ps.dataEnd = end
		}
		// The limiter holds data but lets control pass. Unacknowledged bytes
		// that are all control take up none of the path's rate, and over the
		// peer's ACK Delay they would read as a rate of a few bytes a
		// millisecond: they are application-limited however much data waits.
		bubble := ps.cum <= x.re.bubble || ps.dataEnd <= ps.cum
		var limits deliveryLimits
		if ps.cum < ps.appBubble {
			limits = limitBubble
		}
		if ps.cum < ps.creditBubble {
			limits |= limitCredit
		}
		if w.deliveryRestricted {
			limits |= limitRestricted
		}
		delivered := ps.cum + ps.deliveredHeld
		smp := sample{drained: ps.samples.n == 0 && ahead == 0, end: end, lead: end - so, rest: ps.so - end, sent: now,
			delivered: max(ps.cum, ps.pathStart), deliveredAt: ps.deliveredAt, firstSentAt: ps.firstSentAt, epoch: x.re.blockEpoch, unsent: ahead, bubble: bubble, limits: limits, backlog: so - min64(so, delivered), probe: w.suspPing, stream: w.newData || w.copied > 0}
		x.peerDelay = a.peerDelay
		if smp.drained {
			x.last, x.previous = deliveryPoint{}, deliveryPoint{}
			x.busyUntil = now
		}
		smp.origin = x.last
		if r := x.provenRate(); r > 0 {
			smp.ahead = min(max(0, x.busyUntil.Sub(now)), timeAt(smp.backlog, r))
			x.busyUntil = now.Add(smp.ahead).Add(timeAt(n, r))
		} else {
			x.busyUntil = now
		}
		if k := ps.samples.n; k >= ackKeepMany {
			last := ps.samples.at(k - 1)
			smp.limits |= last.limits
			smp.merged, smp.coarse = true, last.coarse
			*last = smp
		} else if !ps.sampleSpace.push(a.s, &ps.samples, smp) {
			if k == 0 {
				// mpAfterBatch already tracks the stall clock. Only
				// the optional timing and delivery observations are lost.
				ps.prevOK = false
				ps.delivery.discard()
				return
			}
			// Preserve the oldest outstanding send time for stall detection.
			// This combined interval no longer identifies a timing sample.
			last := ps.samples.at(k - 1)
			last.end, last.rest, last.coarse, last.merged = smp.end, smp.rest, true, true
			last.limits |= smp.limits
		}
		// On a single pipe only earlier record ends can add evidence.
		// Fund the batch's timing state first.
		if p.mp == nil && w.b != nil && len(w.b.recs) > 1 {
			ps.sentDeliveryRecords(a.s, so, w.b.recs[:len(w.b.recs)-1])
		}
	} else if k := ps.samples.n; k > 0 && n != 0 {
		t := ps.samples.at(k - 1)
		t.tailStart, t.tailEnd, t.tailSent = so, ps.so, now
	}
}

func (ps *pipeSend) sentDeliveryRecords(s *Session, pos uint64, records []recMark) uint64 {
	var last uint64
	for _, record := range records {
		pos += uint64(recordPositionBytes(record.size))
		if !record.eliciting {
			continue
		}
		last = pos
		if n := ps.deliveryEnds.n; n == ackKeepMany || !ps.deliverySpace.push(s, &ps.deliveryEnds, pos) {
			// A coarser entry can delay evidence, but never credits an
			// acknowledgement for an ack-eliciting record it did not cover.
			if n != 0 {
				*ps.deliveryEnds.at(n - 1) = pos
			}
		}
	}
	return last
}

func (ps *pipeSend) ackedDeliveryRecords(s *Session, cum uint64) uint64 {
	i := 0
	for i < ps.deliveryEnds.n && *ps.deliveryEnds.at(i) <= cum {
		i++
	}
	if i == 0 {
		return 0
	}
	end := *ps.deliveryEnds.at(i - 1)
	ps.deliveryEnds.drop(i)
	ps.deliverySpace.settle(s, &ps.deliveryEnds)
	return end
}

func (ol *outLane) mapSendOrder(start, so uint64) {
	if k := ol.segs.n; k > 0 && ol.segs.at(k-1).end == start && (k >= ackKeepMany || ol.segs.at(k-1).so+(start-ol.segs.at(k-1).pos) == so) {
		// Contiguous in send order, or, past ackKeepMany segments (lanes
		// interleaving at a high batch rate, or a peer withholding
		// PIPE_ACK), the newest absorbs the next as for activity: inside
		// it the lane position maps to a send order at or below the true
		// one, so the cumulative point is only reached later, never
		// overstated, and the map takes no more memory.
		g := ol.segs.at(k - 1)
		g.coarse = g.coarse || g.so+(start-g.pos) != so
		g.end = ol.pos
	} else {
		ol.segs.push(sendSeg{pos: start, end: ol.pos, so: so})
	}
}

// cumPoint trims a lane's send-order map to its acknowledged position and
// returns the pipe's cumulative acknowledgement point.
func cumPoint(d *outDir, ol *outLane) uint64 {
	if len(d.lanes) == 1 {
		// Before negotiation, lane zero has a wire position but no send
		// order. An ACK in that prefix cannot advance the cumulative point.
		return d.snd.so - min64(d.snd.so, ol.pos-ol.acked)
	}
	ol.trimAcked()
	cum := d.snd.so
	for _, l := range d.lanes {
		if l.segs.n == 0 {
			continue
		}
		g := l.segs.at(0)
		c := g.so
		if l.acked > g.pos {
			c += l.acked - g.pos
		}
		cum = min64(cum, c)
	}
	return cum
}

func (ol *outLane) trimAcked() {
	i := 0
	for i < ol.segs.n && ol.segs.at(i).end <= ol.acked {
		i++
	}
	if i > 0 {
		ol.segs.drop(i)
	}
}

// Entries are sorted by pipe, then lane. Keep the newest mapped
// byte and its own delay until all lanes of the pipe have advanced.
type laneAdvance struct {
	p          *Pipe
	ol         *outLane
	top, delay uint64
}

func (g *laneAdvance) finish(a *ackState, now Time) {
	cum := cumPoint(g.p.out, g.ol)
	a.advancePipe(g.p, g.ol, wire.AckEntry{Delay: g.delay}, now, cum, g.top, g.top != 0)
	*g = laneAdvance{}
}

// onPipeAck processes a PIPE_ACK.
func (a *ackState) onPipeAck(f *wire.Frame, now Time, received *Pipe) *wire.Error {
	s := a.s
	a.ackTime, a.timed = f.AckTime, f.HasAckTime
	var group laneAdvance
	it := f.Iter()
	for e, ok := it.Next(); ok; e, ok = it.Next() {
		if group.p != nil && group.p.id != e.PipeID {
			group.finish(a, now)
		}
		if s.mp != nil {
			if err := s.mpAckLane(e, now, received, &group); err != nil {
				return err
			}
			continue
		}
		if e.PipeID != 0 {
			return wire.NewError(wire.ProtocolViolation, "PIPE_ACK for a pipe other than 0", "pipe", e.PipeID)
		}
		if e.Position == 0 {
			continue
		}
		p := s.pipe(0)
		var ol *outLane
		if p != nil && p.out != nil {
			ol = p.out.lane(e.Lane)
		}
		if ol == nil {
			return wire.NewError(wire.ProtocolViolation, "PIPE_ACK for an unopened lane", "pipe", 0, "value", e.Lane)
		}
		if ol.refused {
			continue
		}
		if e.Position > ol.pos {
			return wire.NewError(wire.ProtocolViolation, "PIPE_ACK position beyond the bytes sent",
				"pipe", 0, "pos", e.Position)
		}
		if e.Position <= ol.acked {
			continue
		}
		ol.acked = e.Position
		a.advanceLane(p, ol, e, now, &group)
	}
	if group.p != nil {
		group.finish(a, now)
	}
	return nil
}

// advanced takes RTT samples and idle-timer evidence from a lane's
// advance; estimates move with the pipe's cumulative point only.
func (a *ackState) advanced(p *Pipe, ol *outLane, e wire.AckEntry, now Time) {
	a.advanceLane(p, ol, e, now, nil)
}

func (a *ackState) advanceLane(p *Pipe, ol *outLane, e wire.AckEntry, now Time, group *laneAdvance) {
	s := a.s
	j := 0
	for j < ol.activity.n && *ol.activity.at(j) <= e.Position {
		j++
	}
	if j > 0 || (ol.activityThrough != 0 && ol.activityThrough <= e.Position) {
		ol.activityThrough = 0
		ol.activity.drop(j)
		ol.activitySpace.settle(s, &ol.activity)
		s.noteActivity(now)
	}
	k := 0
	for k < ol.answers.n && ol.answers.at(k).pos <= e.Position {
		s.epochAnswerAcked(ol.answers.at(k).n)
		k++
	}
	if k > 0 {
		ol.answers.drop(k)
	}
	if len(p.out.lanes) == 1 {
		cum := cumPoint(p.out, ol)
		a.advancePipe(p, ol, e, now, cum, cum, true)
	} else {
		top, known := laneTop(ol, e.Position)
		if group == nil {
			a.advancePipe(p, ol, e, now, cumPoint(p.out, ol), top, known)
		} else {
			ol.trimAcked()
			if group.p == nil || known && top > group.top {
				group.p, group.ol, group.delay = p, ol, e.Delay
				if known {
					group.top = top
				}
			}
		}
	}
	s.lanesAcked(p, ol)
}

// ackArrival names one exact send-order endpoint. local is on the
// sender clock, peer is in microseconds on the ACK Time clock. Neither
// includes the bounded hold of this endpoint.
type ackArrival struct {
	pos, peer         uint64
	local             Time
	hold, uncertainty Duration
	trusted, timed    bool
}

func (a *ackState) arrival(now Time, top uint64, exact bool, delay uint64, u Duration) ackArrival {
	d := MulD(int64(delay), Microsecond)
	v := ackArrival{pos: top, hold: min(d, a.peerDelay), uncertainty: max(u, Microsecond), trusted: exact && d <= a.peerDelay}
	v.local = now.Add(-v.hold)
	if a.timed && a.ackTime >= delay {
		v.peer, v.timed = a.ackTime-delay, true
	}
	return v
}

// The clock and position belong to the same eliciting record.
func (a *ackState) observeArrival(p *Pipe, point ackArrival, now Time, last *sample, from uint64, data bool) {
	ps, path := &p.out.snd, p.path()
	start := last.end - last.lead
	ev := arrival{
		maxHold: a.peerDelay, ahead: last.ahead, backlog: last.backlog,
		pos: point.pos, size: point.pos - start, sent: last.sent, clear: last.drained && from <= start, data: data,
		stamp: int64(point.local), rtt: point.local.Sub(last.sent), timed: point.timed, uncertainty: point.uncertainty,
		origin: last.origin, limited: last.limits&(limitBubble|limitCredit) != 0,
	}
	if first := ps.samples.at(0); first.drained && from <= first.end-first.lead && (point.timed || first.sent == ev.sent) {
		ev.clear = true
		if first.sent == ev.sent || !path.re.fresh(now) {
			ev.sent = first.sent
			ev.rtt = point.local.Sub(ev.sent)
			ev.size = point.pos - from
		} else {
			ev.size += min(point.pos-from-ev.size, bytesAt(path.re.r, last.ahead))
		}
	}
	if point.timed {
		ev.stamp = int64(point.peer)
	}
	if ev.rtt > 0 && ev.size > 0 {
		path.observe(a.s, now, &ev)
	}
}

// Out-of-order lane reports time the arrivals of a lane, even when an
// earlier lane still pins the cumulative pipe acknowledgement.
func (a *ackState) laneArrival(p *Pipe, ol *outLane, point ackArrival, now Time) {
	ps := &p.out.snd
	from := ps.cum + ps.deliveredHeld
	ps.deliveredHeld = a.s.heldBytes(p)
	pos := ps.cum + ps.deliveredHeld
	if !point.trusted || pos <= from {
		return
	}
	lo, hi := 0, ps.samples.n
	for lo < hi {
		mid := lo + (hi-lo)/2
		w := ps.samples.at(mid)
		if w.end+w.rest < point.pos {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo == ps.samples.n {
		return
	}
	w := ps.samples.at(lo)
	if !w.stream || w.merged || w.coarse || !w.containsTop(point.pos) || !p.sampleOK(w.sent) || point.local <= w.sent {
		return
	}
	ev := arrival{lane: ol, pos: pos, size: min(w.lead, pos-from), sent: w.sent,
		rtt: point.local.Sub(w.sent), stamp: int64(point.local), uncertainty: point.uncertainty, data: true,
		maxHold: a.peerDelay, backlog: w.backlog, ahead: w.ahead, clear: w.drained && point.pos == pos,
		origin: w.origin, limited: w.limits&(limitBubble|limitCredit) != 0}
	if point.timed {
		ev.timed, ev.stamp = true, int64(point.peer)
	}
	p.path().observe(a.s, now, &ev)
}

func (a *ackState) advancePipe(p *Pipe, ol *outLane, e wire.AckEntry, now Time, cum, top uint64, topKnown bool) {
	p.path().lastFlight = now
	s := a.s
	ps := &p.out.snd
	if now >= ps.sampleDue && s.feat.PeerQuality {
		s.sampleCarrier(p, now)
	}
	point := a.arrival(now, top, topKnown, e.Delay, p.path().u)
	if len(p.out.lanes) > 1 {
		a.laneArrival(p, ol, point, now)
	}
	if cum > ps.cum {
		s.settleStall(p, now) // before the round trip of this ACK moves it
		from := ps.cum
		ps.cum = cum
		ps.deliveredHeld -= min(ps.deliveredHeld, cum-from)
		path := p.path()
		roundEnd := path.re.advance(cum, ps.so)
		ev := limAck{roundEnd: roundEnd}
		var last *sample
		var limits deliveryLimits
		coarse, carried := false, false
		var newest *sample // the newest batch the advance reaches
		i := 0
		for i < ps.samples.n && ps.samples.at(i).end <= cum {
			last = ps.samples.at(i)
			limits |= last.limits
			coarse = coarse || last.coarse
			carried = carried || last.stream
			newest = last
			i++
		}
		// The delivery window takes the limits of every batch the advance
		// reaches, a partly acknowledged one included; a coarse batch it
		// reaches hides which handoffs the window covers. Where the batches
		// absorbed into a sample begin is not kept: it counts as reached.
		if i < ps.samples.n {
			next := ps.samples.at(i)
			reached := next.end-next.lead < cum
			if reached || next.merged {
				limits |= next.limits
				coarse = coarse || next.coarse
			}
			carried = carried || reached && next.stream
			if reached {
				newest = next
			}
		}
		if cum > ps.elicitEnd {
			// Beyond all that asked for an acknowledgement: the pipe had
			// run dry before it carried the last of these bytes.
			limits |= limitBubble
		}
		point.trusted = point.trusted && top == cum && !coarse && ps.deliveredHeld == 0
		if p.mp != nil {
			var held Duration
			if topKnown && top == cum {
				held = point.hold
			}
			if coarse || newest != nil && newest.merged {
				newest = nil // its times are not known
			}
			s.noteBusy(p, from, newest, held)
			p.mp.arrivedAt = now.Add(-held)
		}
		if carried {
			p.out.carriedAt = now
		}
		if coarse {
			ps.delivery.discard()
		} else {
			ps.delivery.limits |= limits
			ps.delivery.carried = ps.delivery.carried || carried
		}
		covered := ps.ackedDeliveryRecords(s, cum)
		if last != nil && last.coarse {
			ps.prevOK = false
			last = nil
		}
		complete := last
		if covered != 0 && i < ps.samples.n {
			// A prompt ACK can cover an eliciting record within the write.
			// Borrow its delivery state, leaving the write in flight.
			if prefix := ps.samples.at(i); !prefix.coarse && covered > prefix.end-prefix.lead {
				last = prefix
			}
		}
		if last != nil {
			sent, known := byteSent(&ps.samples, top)
			known = known && topKnown && top <= cum
			if !known {
				sent = last.sent
			}
			rtt := now.Sub(sent)
			ad := MulD(int64(e.Delay), Microsecond)
			r := p.rtt()
			var quality *pathQuality
			if p.mp != nil {
				quality = p.mp.quality
			}
			// A late entry (ACK Delay above the peer's maximum, typically
			// the redundant copy) gives no RTT sample, unless the pipe has
			// had none for 1 s or has never had one. Under multipath the
			// attachment's estimator counts: pipe 0 starts it afresh.
			late := ad > a.peerDelay && r.has && now.Sub(r.latestAt) < Second
			if complete != nil && known && rtt >= 0 && !late && (p.sampleOK(complete.sent) || complete.probe && ps.paced(i, now)) {
				quiet := p.mp != nil && s.quiet()
				minBefore, minAtBefore, hadRTT := r.min, r.minAt, r.has
				adjusted := path.observeRTT(rtt, point.hold, now, quiet)
				ev.rtt, ev.rttSentAt, ev.hasRTT = adjusted, sent, true
				// The one-way delay of the sampled byte in the peer's clock
				// less ours: an unknown offset plus the forward delay.
				if a.timed {
					// Subtract before scaling the peer clock so a distant
					// origin cannot wrap the one-way delay.
					ev.fwd = int64(a.ackTime) - int64(e.Delay) - sent.Sub(s.start)/Microsecond
					ev.hasFwd = true
				}
				path.signals.own = complete.backlog + complete.lead
				ev.queued = min(complete.backlog, bytesAt(path.re.value(), complete.ahead)) + complete.lead
				if p.mp != nil {
					d := &p.mp.health.send
					if d.running && complete.end > d.startPosition {
						p.mp.measuredGen = d.generation
					}
				}
				s.pathRTTChanged(p, !hadRTT || r.min != minBefore)
				if quality != nil {
					s.RecordProtocolRTT(p.id, quality.rtt, now, r.latestV.expires)
					s.RecordMinimumRTT(p.id, r.min, r.minAt, r.minV.expires)
				} else if s.directionObserver != nil {
					s.publishUntrackedRTT(p, r, now, !hadRTT || r.min != minBefore || r.minAt != minAtBefore)
				}

				p.least.sent = sent
				p.least.alone = complete.drained && !complete.merged && top == complete.end && ad <= a.peerDelay
				if (len(p.out.lanes) == 1 || !carried) && adjusted > 0 && point.trusted && !complete.merged && top == complete.end && complete.lead > 0 {
					a.observeArrival(p, point, now, complete, from, carried)
				}
				if p.in != nil {
					s.publishDirection(p, DirectionReceive, CurrentRTTEvidence, 0)
				}
			}
			// Delivery rate sample. A queue-proven range (its corrected RTT
			// at least 4 x min_rtt_p above min_rtt_p, sent behind a backlog
			// of the pipe that takes at least that long at R_p) waited
			// behind a busy FIFO path: its sample is a bottleneck sample,
			// also inside a bubble and also for bytes sent before the pipe
			// turned suspect. A smaller backlog does not explain the delay:
			// the path's propagation delay may have risen instead, and the
			// sample of a few bytes over an idle interval would replace R_p
			// with a rate of a few hundred bytes a second.
			if iv := max(last.sent.Sub(last.firstSentAt), now.Sub(last.deliveredAt)); iv > 0 && !coarse {
				n := cum - last.delivered
				// ACK Delay belongs to top-1. A separately timed tail
				// can supply RTT but cannot prove this write queued.
				sameWrite := known && last.containsTop(top)
				if p.mp != nil && from < p.mp.suspectEnd && cum <= p.mp.suspectEnd+packetBytes {
					path.deliveredLate(now, p.mp.suspects, n, perSecond(n, iv))
				} else if n > packetBytes && p.sampleOK(last.deliveredAt) {
					path.late.rate = 0
				}
				ev.rate = path.delivery(s, p, last, now, perSecond(n, iv), n, rtt-point.hold, sameWrite, ad <= a.peerDelay)
			}
		}
		// Delivery evidence: the window is examined at R_p's round end and
		// once its due time has passed; other advances only move the
		// cumulative point it reads.
		if (roundEnd || now >= ps.delivery.due) && (s.feat.PeerQuality || s.directionObserver != nil || s.q.floorSet || p.pathQuality() != nil) {
			a.deliveryAdvance(p, e, now, roundEnd)
		}
		if complete != nil {
			ps.prevSent, ps.prevAckAt, ps.prevOK = complete.sent, now, true
		}
		// The acknowledged write can be older than a sibling's stall.
		// Capture its send time before dropping the sample. An unpriced
		// coarse interval or an ACK-only tail proves no new send time.
		if p.mp != nil && last != nil {
			p.mp.ackedSent = max(p.mp.ackedSent, last.sent)
		}
		if last != nil {
			ps.firstSentAt = last.sent
		}
		ps.samples.drop(i)
		ps.sampleSpace.settle(s, &ps.samples)
		ps.deliveredAt = now
		s.paceAck(p, now, &ev)
		if s.q.band != nil || s.q.floorSet || p.out.q != nil && p.out.q.band != nil {
			s.qualitySample(p)
		}
		if p.mp != nil {
			// A snapshot can first acknowledge an old ACK-only tail.
			// Do not reset the stall or recover a path until the cumulative
			// point covers an eliciting record. A complete batch also
			// proves progress when the record index was coarsened.
			progress := covered != 0 || i != 0 || from < ps.elicitEnd && cum >= ps.elicitEnd
			if progress || p.mp.out != OutSuspect {
				s.mpAdvanced(p, ol, ps, now, covered > p.mp.health.send.startPosition)
			} else {
				s.mpLaneAdvanced(p, ol)
			}
		}
	} else {
		if ol.lane == 0 || ol.confirmed {
			s.paceLaneAck(p)
		}
		if p.mp != nil {
			s.mpLaneAdvanced(p, ol)
		}
	}
}

// unreported reports positions not yet in a PIPE_ACK.
func (a *ackState) unreported() bool { return a.positions || a.pending != nil }
