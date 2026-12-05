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
	s             *Session
	qualityAt     Time
	qualitySeq    uint64
	qualitySource carrierstats.Source
	// qualityLossEnd is the end of the latest carrier interval whose loss
	// pair was reported, per carrier and counter generation: a later report
	// never repeats counts below it (MULTIPATH.md Section 6.7).
	qualityLossEnd map[qualityScope]Time
	ackTime        uint64   // the AckTime of the PIPE_ACK being processed (timed)
	threshold      uint64   // own zmux_ack_threshold
	delay          Duration // own zmux_max_ack_delay
	peerDelay      Duration // peer's zmux_max_ack_delay
	at             Time
	positions      bool // a lane advanced after the last discharged snapshot
	immediate      bool // a PIPE_PING asked for an immediate PIPE_ACK
	timed          bool // the PIPE_ACK being processed carried ACK Time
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
	qualityPending            *qualityInterval
	witness                   backlogWitness
	deliveryRestrictedThrough uint64
	pace                      Deadline[*Pipe]
	lim                       *limiter // carrier queue limiter; nil when not paced
	samples                   []sample // per ack-eliciting batch in flight (ends in send order)
	re                        rateEst
	rtt                       rttEst // single-pipe sessions; multipath uses the attachment's
	// The send time of the last batch an earlier advance acknowledged, and
	// when that advance arrived (paced).
	prevSent, prevAckAt Time
	so                  uint64 // send-order number of the next byte
	cum                 uint64 // cumulative acknowledgement point
	delivered           uint64
	deliveredAt         Time
	firstSentAt         Time
	elicitEnd           uint64 // send order after the last ack-eliciting byte
	prevOK              bool
	// gated: the carrier, which reports a backlog but has no low-water
	// mark, holds a mark's worth unsent; pace is the re-check (gateRoom).
	gated bool
}

// sendSeg maps lane positions [pos, end) to send order from so.
type sendSeg struct{ pos, end, so uint64 }

type sample struct {
	end         uint64
	sent        Time
	delivered   uint64
	deliveredAt Time
	firstSentAt Time
	epoch       uint64    // rateEst.blockEpoch at send
	ahead       aheadSnap // when it was handed over
	// The batch carries the PIPE_PING sent because the pipe became suspect
	// (MULTIPATH.md Section 7.2 step 3): its RTT sample is taken despite a
	// suspicion since its sending when the path delivered it at its own
	// pace (paced).
	probe bool
	// sent while an application-limited bubble was in flight
	bubble bool
	// the pipe's bytes unacknowledged ahead of it when it was sent: its
	// own backlog, which a queue-proven range must have waited behind
	backlog uint64
}

// rttEst is RFC 9002 Section 5 with a 300 s minimum filter.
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
	if !quiet && (sample <= r.min || now.Sub(r.minAt) > 300*Second) {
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
func (a *ackState) srttMax() Duration {
	var m Duration
	for _, p := range a.s.pipes {
		if p.out == nil || !p.liveOut() {
			continue
		}
		if d, ok := p.srtt(); ok && d > m {
			m = d
		}
	}
	return m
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
// ending at samples[i-1], a suspicion's PIPE_PING, came apart from that of
// the bytes acknowledged before it by at least half the time between
// their sending: the path delivered them at their own pace, as on a path
// whose round trip exceeds T_suspect, and the sample measures that path.
// Released together after an outage (in one advance, or a gap that shrank
// to nothing), the sample would measure the outage, which no sample does.
func (ps *pipeSend) paced(i int, now Time) bool {
	last := &ps.samples[i-1]
	if i >= 2 || !ps.prevOK {
		return false // acknowledged together with earlier bytes, or nothing to compare
	}
	return now.Sub(ps.prevAckAt) >= last.sent.Sub(ps.prevSent)/2
}

// deadline is the latest time the pending acknowledgement may be sent:
// own zmux_max_ack_delay after the first ack-eliciting byte it covers
// (MULTIPATH.md Section 6.3), the one bound that a shaping delay of the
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
func (a *ackState) onSent(p *Pipe, ol *outLane, start uint64, w *recWriter, now Time, ahead aheadSnap) {
	if w.activity {
		// Past ackKeepMany unacknowledged entries (a peer that withholds
		// PIPE_ACK on a pipe no limiter bounds) the newest absorbs the
		// next: its acknowledgement covers both.
		if k := len(ol.activity); k >= ackKeepMany {
			ol.activity[k-1] = ol.pos
		} else {
			ol.activity = append(ol.activity, ol.pos)
		}
	}
	if w.epochAnswer != 0 {
		ol.answers = append(ol.answers, epochAck{pos: ol.pos, n: w.epochAnswer})
	}
	if ol.lane != 0 && !ol.confirmed {
		return
	}
	ps := &p.out.snd
	so := ps.so
	n := ol.pos - start
	if k := len(ol.segs); k > 0 && ol.segs[k-1].end == start && (k >= ackKeepMany || ol.segs[k-1].so+(start-ol.segs[k-1].pos) == so) {
		// Contiguous in send order, or, past ackKeepMany segments (lanes
		// interleaving at a high batch rate, or a peer withholding
		// PIPE_ACK), the newest absorbs the next as for activity: inside
		// it the lane position maps to a send order at or below the true
		// one, so the cumulative point is only reached later, never
		// overstated, and the map takes no more memory.
		ol.segs[k-1].end = ol.pos
	} else {
		ol.segs = append(ol.segs, sendSeg{pos: start, end: ol.pos, so: so})
	}
	ps.so += n
	if n != 0 && (w.deliveryRestricted) {
		ps.deliveryRestrictedThrough = ps.so
	}
	if w.anyElic {
		if p.mp != nil {
			p.mp.sentDeliveryRecords(so, w.b.recs)
		}
		// Send order up to the end of the last ack-eliciting record.
		end := so + uint64(w.elicEnd)
		if w.framing == FramingRecords {
			end = ps.so
		}
		if len(ps.samples) == 0 {
			ps.deliveredAt, ps.firstSentAt = now, now
		}
		ps.elicitEnd = max64(ps.elicitEnd, end)
		bubble, epoch := ps.re.sendFlags(ps.cum)
		smp := sample{end: end, sent: now, delivered: ps.delivered,
			deliveredAt: ps.deliveredAt, firstSentAt: ps.firstSentAt, epoch: epoch, bubble: bubble, backlog: so - min64(so, ps.cum), ahead: ahead, probe: w.suspPing}
		if k := len(ps.samples); k >= ackKeepMany {
			ps.samples[k-1] = smp // as for activity: a coarser sample, not more memory
		} else {
			ps.samples = append(ps.samples, smp)
		}
	}
}

// laneAcked trims a lane's send-order map to its acknowledged position and
// returns the pipe's cumulative acknowledgement point.
func cumPoint(d *outDir, ol *outLane) uint64 {
	i := 0
	for i < len(ol.segs) && ol.segs[i].end <= ol.acked {
		i++
	}
	if i > 0 {
		ol.segs = append(ol.segs[:0], ol.segs[i:]...)
	}
	cum := d.snd.so
	for _, l := range d.lanes {
		if len(l.segs) == 0 {
			continue
		}
		g := l.segs[0]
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
	for j < len(ol.activity) && ol.activity[j] <= e.Position {
		j++
	}
	if j > 0 {
		ol.activity = append(ol.activity[:0], ol.activity[j:]...)
		s.noteActivity(now)
	}
	k := 0
	for k < len(ol.answers) && ol.answers[k].pos <= e.Position {
		s.epochAnswerAcked(ol.answers[k].n)
		k++
	}
	if k > 0 {
		ol.answers = append(ol.answers[:0], ol.answers[k:]...)
	}
	ps := &p.out.snd
	cum := cumPoint(p.out, ol)
	if cum > ps.cum {
		newly := cum - ps.cum
		ps.cum = cum
		ps.delivered += newly
		var ev limAck
		ev.roundEnd = ps.re.advance(cum, ps.so)
		var last *sample
		i := 0
		for i < len(ps.samples) && ps.samples[i].end <= cum {
			last = &ps.samples[i]
			i++
		}
		if last != nil {
			rtt := now.Sub(last.sent)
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
			late := ad > a.peerDelay && r.latestAt != 0 && now.Sub(r.latestAt) < Second
			if !late && (p.sampleOK(last.sent) || last.probe && ps.paced(i, now)) {
				quiet := p.mp != nil && s.quiet()
				minBefore, minAtBefore, hadRTT := r.min, r.minAt, r.has
				ev.rtt = r.update(rtt, minD(ad, a.peerDelay), a.peerDelay, now, quiet)
				if !hadRTT {
					s.emit(Event{Kind: EvFirstRTT, Pipe: p.id})
				}
				if p.mp != nil {
					d := &p.mp.health.send
					if d.running && last.end > d.startPosition {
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
				ev.rttSentAt = last.sent
				// The one-way delay of the sampled byte in the peer's clock
				// less ours: an unknown offset plus the forward delay.
				if a.timed {
					// Subtract before scaling the peer clock so a distant
					// origin cannot wrap the one-way delay.
					ev.fwd = int64(a.ackTime) - int64(e.Delay) - last.sent.Sub(s.start)/Microsecond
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
			proven := r.has && r.min > 0 && rtt-minD(ad, a.peerDelay)-r.min >= 4*r.min &&
				float64(last.backlog) >= ps.re.value()*float64(4*r.min)/1e9
			if iv > 0 && (proven || p.sampleOK(last.sent)) {
				rate := float64(ps.delivered-last.delivered) * 1e9 / float64(iv)
				ev.rate = ps.re.sample(rate, last.bubble, proven, last.epoch, now, quality)
			}
			if quality != nil || s.feat.PeerQuality || s.directionObserver != nil {
				if ps.prevOK {
					s.RecordDelivery(p.id, ps.deliveredAt, now, newly, now.Add(rateWindow), last.bubble)
				} else {
					s.rememberBacklog(p)
				}
			}
			ps.firstSentAt = last.sent
		}
		if last != nil {
			ps.prevSent, ps.prevAckAt, ps.prevOK = last.sent, now, true
		}
		ps.samples = append(ps.samples[:0], ps.samples[i:]...)
		ps.deliveredAt = now
		s.paceAck(p, &ev)
		if s.q.band != nil || s.q.floorSet || p.out.q.band != nil {
			s.qualitySample(p)
		}
		if p.mp != nil {
			s.mpAdvanced(p, ol, ps, now, p.mp.ackedDeliveryRecords(cum))
		}
	} else if p.mp != nil {
		s.mpLaneAdvanced(p, ol)
	}
	s.lanesAcked(p, ol)
}

// unreported reports positions not yet in a PIPE_ACK.
func (a *ackState) unreported() bool { return a.positions }
