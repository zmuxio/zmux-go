package core

import (
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// ackState is the acknowledgement machinery of a session with
// acknowledgement: PIPE_ACK generation for inbound
// pipes and processing for outbound ones, with the per-pipe RTT
// estimator. Single-pipe sessions keep nothing else (no retention).
type ackState struct {
	s          *Session
	qualityAt  Time
	qualitySeq uint64
	// lossBase is, per physical carrier, the counter sample the last
	// committed loss report ended at. A carrier without one starts at the
	// sample taken when it was attached.
	lossBase  map[*carrierstats.Sampler]carrierstats.Observation
	ackTime   uint64   // the AckTime of the PIPE_ACK being processed (timed)
	threshold uint64   // own zmux_ack_threshold
	delay     Duration // own zmux_max_ack_delay
	peerDelay Duration // peer's zmux_max_ack_delay
	at        Time
	positions bool // a lane advanced after the last discharged snapshot
	immediate bool // a PIPE_PING asked for an immediate PIPE_ACK
	timed     bool // the PIPE_ACK being processed carried ACK Time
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
	re            rateEst
	rtt           rttEst // single-pipe sessions; multipath uses the attachment's
	// The send time of the last batch an earlier advance acknowledged, and
	// when that advance arrived (paced).
	prevSent, prevAckAt Time
	so                  uint64 // send-order number of the next byte
	cum                 uint64 // cumulative acknowledgement point
	deliveredAt         Time
	firstSentAt         Time
	elicitEnd           uint64 // send order after the last ack-eliciting byte
	dataEnd             uint64 // send order after the last write with stream or datagram payload
	prevOK              bool
	// gated: the carrier, which reports a backlog but has no low-water
	// mark, holds a mark's worth unsent; pace is the re-check (gateRoom).
	gated bool
	// For delivery windows: the send-order positions of the last
	// application-limited moment and of the last block by peer credit.
	appBubble, creditBubble uint64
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
	ahead       uint64 // the bytes the carrier had yet to take then
	// The batch carries the PIPE_PING sent because the pipe became suspect:
	// its RTT sample is taken despite a
	// suspicion since its sending when the path delivered it at its own
	// pace (paced).
	coarse bool // multiple unpriced handoffs, no timing or rate estimate
	probe  bool
	stream bool // the sampled batch carried STREAM payload besides redundant copies, which neither prove nor disprove a backlog
	merged bool // absorbed earlier batches, which begin before end-lead
	// sent while an application-limited bubble was in flight
	bubble bool
	// what keeps the bytes it acknowledges from proving a backlog; an
	// absorbed batch's limits are kept
	limits deliveryLimits
	// the pipe's bytes unacknowledged ahead of it when it was sent: its
	// own backlog, which a queue-proven range must have waited behind
	backlog uint64
	// The batch spans [end-lead, end+rest) in send order, all sent at sent;
	// the bytes after end elicit nothing.
	lead, rest uint64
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

// MinRTTWindow is the lifetime of a minimum round trip sample.
const MinRTTWindow = 300 * Second

type rttEst struct {
	has      bool
	smoothed Duration
	rttvar   Duration
	min      Duration
	minAt    Time
	latest   Duration
	latestAt Time // when latest was taken; 0 before the first sample
}

// update takes one sample and returns the adjusted value. A quiet sample
// (taken while the session is quiet, its answer returning on the probed
// pipe pair) does not enter the minimum once there is one.
func (r *rttEst) update(sample, ackDelay, maxAckDelay Duration, now Time, quiet bool) Duration {
	r.latest, r.latestAt = sample, now
	if !r.has {
		r.has = true
		r.min, r.minAt = sample, now
		r.smoothed = sample
		r.rttvar = sample / 2
		return sample
	}
	// The minimum of the last 300 s; a minimum older than that gives way
	// to the current sample.
	if !quiet && (sample <= r.min || now.Sub(r.minAt) > MinRTTWindow) {
		r.min, r.minAt = sample, now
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
	r.rttvar = (3*r.rttvar + d) / 4
	r.smoothed = (7*r.smoothed + adj) / 8
	return adj
}

func newAckState(s *Session) *ackState {
	a := &ackState{s: s, threshold: 65536, delay: 25 * Millisecond, peerDelay: 25 * Millisecond, at: Never}
	if l := &s.cfg.Local; l.Has&wire.HasAckThreshold != 0 {
		a.threshold = l.AckThreshold
	}
	if l := &s.cfg.Local; l.Has&wire.HasAckDelay != 0 {
		a.delay = MulD(int64(l.MaxAckDelay), Millisecond)
	}
	if s.peer.Has&wire.HasAckDelay != 0 {
		a.peerDelay = MulD(int64(s.peer.MaxAckDelay), Millisecond)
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
	return a.immediate || a.prompt || now >= a.at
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
func (a *ackState) deadline() Time { return a.at }

// nextTimeout is the earliest acknowledgement delay deadline.
func (a *ackState) nextTimeout() Time {
	if a.woken == ackWaiting || a.woken == ackPrompt && a.s.hasShapingDelay() {
		return a.deadline()
	}
	return Never
}

func (a *ackState) handleTimeout(now Time) {
	if (a.woken == ackWaiting || a.woken == ackPrompt && now >= a.at) && a.due(now) {
		a.wakeWriters(now)
	}
}

func (a *ackState) wakeWriters(now Time) {
	a.woken = ackPrompt
	if now >= a.at {
		a.woken = ackDeadline
	}
	a.s.wakeAllWriters()
}

// write adds a PIPE_ACK snapshot when one is due, or when unreported
// positions can ride along with credit frames (single pipe).
func (a *ackState) write(w *recWriter, now Time) {
	if a.due(now) || a.unreported() && a.s.creditPending() {
		a.writeSnapshot(w, true)
	}
}

// writeSnapshot writes the positions of every inbound pipe and lane that
// is not retired and has a position above 0, split
// over several frames when it does not fit one. With discharge the
// snapshot ends the pending acknowledgement; without, it is a copy (the
// answer on a probed pipe pair that the primary pipe sends as well). It
// reports whether the whole snapshot was written.
func (a *ackState) writeSnapshot(w *recWriter, discharge bool) bool {
	now := a.s.now
	var ents [16]wire.AckEntry
	es := ents[:0]
	for _, p := range a.s.pipes {
		if !hasAckEntry(p) {
			continue
		}
		for _, il := range p.in.lanes {
			if il.pos == 0 {
				continue
			}
			d := max(now.Sub(il.posAt)/Microsecond, 0)
			es = append(es, wire.AckEntry{PipeID: p.id, Lane: il.lane, Position: il.pos, Delay: uint64(d)})
		}
	}
	if len(es) == 0 {
		if discharge {
			a.discharge()
		}
		return true
	}
	sortEntries(es)
	timed := a.s.feat.AckTime
	ackTime := uint64(now.Sub(a.s.start) / Microsecond)
	for len(es) > 0 {
		k := len(es)
		var n int
		for {
			n = varint.SizeVarint(wire.TypePipeAck) + varint.SizeVarint(uint64(k))
			if timed {
				n += varint.SizeVarint(ackTime)
			}
			for _, e := range es[:k] {
				n += wire.AckEntryLen(e)
			}
			if w.fits(n) || k == 1 {
				break
			}
			k = (k + 1) / 2
		}
		part := es[:k]
		// A position snapshot is feedback. It contributes to the encoded
		// profile baseline but earns no cover credit or outbound activity.
		if !w.controlFrame(n, false, true, func(b []byte) []byte {
			b = wire.AppendPipeAckHeader(b, timed, ackTime, len(part))
			for _, e := range part {
				b = wire.AppendAckEntry(b, e)
			}
			return b
		}) {
			return false
		}
		es = es[k:]
	}
	for _, q := range a.s.pipes {
		if hasAckEntry(q) {
			q.in.ackedAt, q.in.acked = now, true
		}
	}
	if !discharge {
		return true
	}
	a.discharge()
	return true
}

func (a *ackState) discharge() {
	a.immediate, a.prompt, a.woken, a.other, a.pairless = false, false, ackWaiting, false, false
	a.at, a.positions = Never, false
	for _, p := range a.s.pipes {
		if p.in == nil {
			continue
		}
		p.in.elicit = 0
		for _, il := range p.in.lanes {
			il.reported = il.pos
		}
	}
}

// hasAckEntry reports whether a snapshot holds an entry of p: an inbound
// pipe, not retired, with a lane at a position above 0.
func hasAckEntry(p *Pipe) bool {
	if p.in == nil || p.retired() {
		return false
	}
	for _, il := range p.in.lanes {
		if il.pos != 0 {
			return true
		}
	}
	return false
}

func sortEntries(es []wire.AckEntry) {
	for i := 1; i < len(es); i++ {
		for j := i; j > 0 && (es[j].PipeID < es[j-1].PipeID ||
			es[j].PipeID == es[j-1].PipeID && es[j].Lane < es[j-1].Lane); j-- {
			es[j], es[j-1] = es[j-1], es[j]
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
	if ol.lane != 0 && !ol.confirmed {
		return
	}
	ps := &p.out.snd
	so := ps.so
	n := ol.pos - start
	if len(p.out.lanes) > 1 {
		ol.mapSendOrder(start, so)
	}
	ps.so += n
	if w.anyElic {
		if p.mp != nil {
			ps.sentDeliveryRecords(a.s, so, w.b.recs)
		}
		// Send order up to the end of the last ack-eliciting record.
		end := so + uint64(w.elicEnd)
		if w.framing == FramingRecords {
			end = ps.so
		}
		if ps.samples.n == 0 {
			// Nothing was in flight: the pipe was idle.
			if ps.lim != nil {
				ps.lim.idle(now, now.Sub(ps.deliveredAt))
			}
			ps.deliveredAt, ps.firstSentAt = now, now
			ps.delivery.discard()
		}
		ps.elicitEnd = max64(ps.elicitEnd, end)
		bubble, epoch := ps.re.sendFlags(ps.cum)
		if w.b != nil && w.b.carriesData() {
			ps.dataEnd = end
		}
		// The limiter holds data but lets control pass. Unacknowledged bytes
		// that are all control take up none of the path's rate, and over the
		// peer's ACK Delay they would read as a rate of a few bytes a
		// millisecond: they are application-limited however much data waits.
		bubble = bubble || ps.dataEnd <= ps.cum
		// A delivery window counts only an observed application-limited
		// moment or credit block whose bytes are still in flight, not the
		// bubble a new pipe starts with.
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
		smp := sample{end: end, lead: end - so, rest: ps.so - end, sent: now, delivered: ps.cum,
			deliveredAt: ps.deliveredAt, firstSentAt: ps.firstSentAt, epoch: epoch, bubble: bubble, limits: limits, backlog: so - min64(so, ps.cum), ahead: ahead, probe: w.suspPing, stream: w.dataSpent > w.copied}
		if k := ps.samples.n; k >= ackKeepMany {
			last := ps.samples.at(k - 1)
			smp.limits |= last.limits
			smp.merged = true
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

func (ps *pipeSend) sentDeliveryRecords(s *Session, pos uint64, records []recMark) {
	for _, record := range records {
		pos += uint64(recordPositionBytes(record.size))
		if !record.eliciting {
			continue
		}
		if n := ps.deliveryEnds.n; n == ackKeepMany || !ps.deliverySpace.push(s, &ps.deliveryEnds, pos) {
			// A coarser entry can delay evidence, but never credits an
			// acknowledgement for an ack-eliciting record it did not cover.
			if n != 0 {
				*ps.deliveryEnds.at(n - 1) = pos
			}
		}
	}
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
	i := 0
	for i < ol.segs.n && ol.segs.at(i).end <= ol.acked {
		i++
	}
	if i > 0 {
		ol.segs.drop(i)
	}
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

// onPipeAck processes a PIPE_ACK.
func (a *ackState) onPipeAck(f *wire.Frame, now Time, received *Pipe) *wire.Error {
	s := a.s
	a.ackTime, a.timed = f.AckTime, f.HasAckTime
	if s.mp != nil {
		s.endReinjectHolds()
	}
	it := f.Iter()
	for e, ok := it.Next(); ok; e, ok = it.Next() {
		if s.mp != nil {
			if err := s.mpAckEntry(e, now, received); err != nil {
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
		a.advanced(p, ol, e, now)
	}
	return nil
}

// advanced takes RTT samples and idle-timer evidence from a lane's
// advance; estimates move with the pipe's cumulative point only.
func (a *ackState) advanced(p *Pipe, ol *outLane, e wire.AckEntry, now Time) {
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
	ps := &p.out.snd
	if now >= ps.sampleDue && s.feat.PeerQuality {
		s.sampleCarrier(p, now)
	}
	// The entry's ACK Delay counts from its own lane's newest byte, top-1
	// in send order: the RTT sample is that byte's. Without lanes it is the last byte below the cumulative point.
	top, topKnown := laneTop(ol, e.Position)
	cum := cumPoint(p.out, ol)
	if len(p.out.lanes) < 2 {
		top, topKnown = cum, true
	}
	if cum > ps.cum {
		from := ps.cum
		ps.cum = cum
		var ev limAck
		ev.roundEnd = ps.re.advance(cum, ps.so)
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
		if p.mp != nil {
			var held Duration
			if topKnown && top == cum {
				held = minD(MulD(int64(e.Delay), Microsecond), a.peerDelay)
			}
			if coarse || newest != nil && newest.merged {
				newest = nil // its times are not known
			}
			s.observeService(p, from, newest, held, now)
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
				ev.rtt = r.update(rtt, minD(ad, a.peerDelay), a.peerDelay, now, quiet)
				if !hadRTT {
					s.emit(Event{Kind: EvFirstRTT, Pipe: p.id})
				}
				if p.mp != nil {
					d := &p.mp.health.send
					if d.running && complete.end > d.startPosition {
						p.mp.measuredGen = d.generation
					}
				}
				s.pathRTTChanged(p, !hadRTT || r.min != minBefore)
				if quality != nil {
					quality.sampleRTT(rtt, minD(ad, a.peerDelay), now, quiet)
					s.RecordProtocolRTT(p.id, quality.rtt, now, now.Add(s.cfg.RTTEvidenceValidity))
					s.RecordMinimumRTT(p.id, r.min, r.minAt, r.minAt.Add(s.cfg.MinRTTEvidenceValidity))
				} else if s.directionObserver != nil {
					s.publishUntrackedRTT(p, r, now, !hadRTT || r.min != minBefore || r.minAt != minAtBefore)
				}
				ev.rttSentAt, ev.hasRTT = sent, true
				// The one-way delay of the sampled byte in the peer's clock
				// less ours: an unknown offset plus the forward delay.
				if a.timed {
					// Subtract before scaling the peer clock so a distant
					// origin cannot wrap the one-way delay.
					ev.fwd = int64(a.ackTime) - int64(e.Delay) - sent.Sub(s.start)/Microsecond
					ev.hasFwd = true
				}
				if p.in != nil {
					s.publishDirection(p, DirectionReceive, CurrentRTTEvidence, 0)
				}
				s.tuneAckSample(r.min)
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
			iv := maxD(last.sent.Sub(last.firstSentAt), now.Sub(last.deliveredAt))
			// A zero minimum provides no positive lower bound for the queue proof.
			if iv > 0 {
				rate := float64(ps.cum-last.delivered) * 1e9 / float64(iv)
				// ACK Delay belongs to top-1. A separately timed tail
				// can supply RTT but cannot prove this write queued.
				sameWrite := known && last.containsTop(top)
				ev.rate = ps.re.delivery(s, p, last, now, rate, rtt-minD(ad, a.peerDelay), sameWrite, ad <= a.peerDelay, quality)
			}
		}
		// Delivery evidence: the window is examined at R_p's round end and
		// once its due time has passed; other advances only move the
		// cumulative point it reads.
		if (ev.roundEnd || now >= ps.delivery.due) && (s.feat.PeerQuality || s.directionObserver != nil || p.pathQuality() != nil) {
			a.deliveryAdvance(p, e, now, ev.roundEnd)
		}
		if last != nil {
			ps.firstSentAt = last.sent
		}
		if complete != nil {
			ps.prevSent, ps.prevAckAt, ps.prevOK = complete.sent, now, true
		}
		ps.samples.drop(i)
		ps.sampleSpace.settle(s, &ps.samples)
		ps.deliveredAt = now
		s.paceAck(p, &ev)
		if s.q.band != nil || s.q.floorSet || p.out.q != nil && p.out.q.band != nil {
			s.qualitySample(p)
		}
		if p.mp != nil {
			s.mpAdvanced(p, ol, ps, now, covered > p.mp.health.send.startPosition)
		}
	} else if p.mp != nil {
		s.mpLaneAdvanced(p, ol)
	}
	s.lanesAcked(p, ol)
}

// unreported reports positions not yet in a PIPE_ACK.
func (a *ackState) unreported() bool { return a.positions }
