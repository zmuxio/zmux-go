package core

import (
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// maxStreamFrame is the largest STREAM frame payload.
const maxStreamFrame = 16384

// DefaultBatch is the write batch.
const DefaultBatch = 256 << 10

// recMax returns the largest Size for records on an outbound lane.
func (s *Session) recMax(ol *outLane) int {
	m := int(min64(s.peerMaxRecord, wire.MaxRecordSize))
	if !s.hasPeer() {
		m = wire.DefaultMaxRecordSize
	}
	if ol.info.TLS && m > wire.DefaultMaxRecordSize {
		m = wire.DefaultMaxRecordSize
	}
	if ol.info.MaxRecord > 0 && m > ol.info.MaxRecord {
		m = ol.info.MaxRecord
	}
	return m
}

// WantsWrite estimates immediate output for diagnostics and simulations.
// A poll can also produce protocol feedback or opportunistic data, or find
// a shaping gate closed. Drivers schedule polls from lane wake requests.
func (s *Session) WantsWrite(pipe, lane uint64) bool {
	p := s.pipe(pipe)
	if p == nil || p.out == nil || p.out.failed || p.mp != nil && (p.mp.gated() || p.mp.topologyOut) {
		return false
	}
	ol := p.out.lane(lane)
	if ol == nil || ol.shut || ol.notWritable || ol.closeSent || s.state == StateClosed || s.holdsFirst(pipe) || s.holdsActive(p) {
		return false
	}
	if pipe == 0 && lane == 0 && !ol.tpSent {
		// The parameters lead the pipe; a shaping delay of that first
		// record holds them like any other record.
		return s.closeFr.pending || s.shp == nil || !s.shapeDelayed(p)
	}
	if s.closeFr.pending && !s.closeFr.waitLanes {
		return lane == 0
	}
	if ol.frozen != nil {
		return ol.frozen.ready() <= s.now
	}
	if s.shp != nil && s.shapeDelayed(p) {
		return false // the planned record waits for its delay
	}
	if ol.laneFirst {
		return s.state < StateClosing
	}
	if !ol.confirmed {
		return false
	}
	if !s.transportLive() {
		return false
	}
	if !s.Established() {
		return s.ping.wants() || s.earlyActive() && s.earlyWants()
	}
	if s.shp != nil && s.shapeWants(p, lane) {
		return true
	}
	if s.mp != nil {
		return s.mpWantsWrite(p, ol)
	}
	if lane == 0 && (s.nonStreamControlPending() || s.nextDatagram(p, false, 7) != nil) || s.streamControlPending(p, ol) {
		return true
	}
	return s.dataPendingOn(p, ol) && !s.limHeld(p) && (s.shp == nil || !s.shapeHeld(p, ol))
}

// dataPendingOn checks lane placement without a multipath decision.
func (s *Session) dataPendingOn(p *Pipe, ol *outLane) bool {
	return s.dataPending(p, ol, nil)
}

// laneHasData reports whether lane ol of p has stream data to send.
func (s *Session) laneHasData(p *Pipe, ol *outLane) bool {
	if s.mp == nil {
		return s.dataPendingOn(p, ol)
	}
	return s.anyStreamOn(p, ol)
}

// dataPending checks credit, retransmit budget and, when supplied, the
// scheduler's choice of pipe. A nil lane matches any lane of that pipe.
func (s *Session) dataPending(p *Pipe, ol *outLane, d *decision) bool {
	if s.sched.mask == 0 {
		return false
	}
	it := s.sched.iter()
	for st := it.next(); st != nil; st = it.next() {
		if !s.canSendOn(st, d) || d != nil && !s.onPipe(d, st) {
			continue
		}
		if p == nil || p.out.lo == nil {
			return true
		}
		if writes, _, _ := s.lanePlace(p, ol, st); writes {
			return true
		}
	}
	return false
}

// dataBlockedDue and streamsBlockedDue are the one test of whether a
// DATA_BLOCKED or STREAMS_BLOCKED goes out: pending and still at the limit
// it names (writeControl sends exactly when controlPending reports it).
func (s *Session) dataBlockedDue() bool {
	return s.pend.dataBlocked && s.conn.blocked == s.conn.sendMax+1
}

func (s *Session) streamsBlockedDue(t int) bool {
	return s.pend.streamsBlocked[t] && s.loc[t].blocked == s.loc[t].limit+1
}

func (s *Session) blockedDue() bool {
	return s.dataBlockedDue() || s.streamsBlockedDue(0) || s.streamsBlockedDue(1)
}

func (s *Session) controlPending() bool {
	return s.ctlHead != nil || s.nonStreamControlPending()
}

func (s *Session) nonStreamControlPending() bool {
	if s.pend.maxData || budgetReleased(s.conn.growWait.Done()) ||
		s.peerStreamCreditPending(0) || s.peerStreamCreditPending(1) || s.blockedDue() ||
		s.pend.goaway {
		return true
	}
	if s.ping.wants() {
		return true
	}
	if s.ack != nil && s.mp == nil && s.ack.due(s.now) {
		return true
	}
	return s.nextDatagramReport() <= s.now
}

// canSendNow reports whether the stream could put a frame out now; it uses
// the same plan as sendChunk so that write interest never spins (W8).
func (s *Session) canSendNow(st *Stream) bool { return s.canSendOn(st, nil) }
func (s *Session) canSendOn(st *Stream, d *decision) bool {
	if !s.openingTurn(st) {
		return false
	}
	if !st.idSet {
		t := typeIndex(st.bidi)
		if !s.hasPeer() && !s.earlyActive() || s.loc[t].next >= s.loc[t].limit {
			return false
		}
		// The opening frame needs the whole preamble within credit.
		pre := uint64(0)
		if s.feat.Preamble {
			pre = uint64(st.preSize())
		}
		if pre == 0 && !st.openWant && st.unsent() > 0 {
			pre = 1
		}
		return s.conn.sendMax-min64(s.conn.sendMax, s.conn.sent) >= pre
	}
	pl := s.planChunk(st, d)
	return pl.n > 0 || pl.fin || pl.open
}

// chunkPlan is what a stream could send now, before record room.
type chunkPlan struct {
	off, n     uint64
	avail      uint64
	credit     uint64
	connCredit uint64
	fin, open  bool
	resend     bool
	preBlocked bool
}

// planResend plans a frame of reinjected stream data.
func (s *Session) planResend(st *Stream) (chunkPlan, bool) {
	sp := &st.snd
	m := sp.mps
	var p chunkPlan
	p.resend = true
	for m.resend.len() > 0 {
		if p, ok := s.resendRange(st, m.resend.first()); ok {
			return p, true
		}
		m.resend.popFirst()
	}
	if m.finResend && !sp.reset && sp.finSent {
		p.off, p.fin = sp.q.end, true
		return p, true
	}
	m.finResend = false
	return p, false
}

// resendRange plans the first still-missing bytes of a retained range.
func (s *Session) resendRange(st *Stream, r rng) (chunkPlan, bool) {
	sp := &st.snd
	m := sp.mps
	lo, hi := max64(r.lo, sp.q.base), min64(r.hi, sp.q.end)
	if sp.reset {
		hi = min64(hi, sp.resetRel)
	}
	if lo >= hi {
		return chunkPlan{}, false
	}
	// Acknowledged higher ranges can precede advancement of the stream prefix.
	missing := m.acked.firstGap(lo, hi)
	n := min64(missing.hi-missing.lo, maxStreamFrame)
	if n == 0 || missing.lo == 0 && n < sp.preLen {
		return chunkPlan{}, false
	}
	// Every copy of the last byte carries the FIN, or the end of the stream
	// waits for the pipe that the copy overtakes.
	return chunkPlan{off: missing.lo, n: n, resend: true,
		fin: !m.finAcked && missing.lo+n == sp.q.end && sp.finSent && !sp.reset}, true
}

// planNativeResend preserves native loss priority while the speculative
// tail is waiting for its writer. Leave that tail in the shared queue.
func (s *Session) planNativeResend(st *Stream) (chunkPlan, bool) {
	sp := &st.snd
	m := sp.mps
	q := &m.resend.q
	for i := q.begin(); q.valid(i); i = q.next(i) {
		r := *q.at(i)
		if r.lo < m.repair.sent {
			if p, ok := s.resendRange(st, rng{r.lo, min64(r.hi, m.repair.sent)}); ok {
				return p, true
			}
		}
		if r.hi > m.repair.hi {
			if p, ok := s.resendRange(st, rng{max64(r.lo, m.repair.hi), r.hi}); ok {
				return p, true
			}
		}
	}
	if m.finResend && !sp.reset && sp.finSent {
		return chunkPlan{off: sp.q.end, fin: true, resend: true}, true
	}
	return chunkPlan{}, false
}

// planChunk computes the next frame of a stream that has an identifier.
func (s *Session) planChunk(st *Stream, d *decision) chunkPlan {
	if m := st.snd.mps; m != nil && (m.resend.len() > 0 || m.finResend) {
		if rp, ok := s.planResend(st); ok {
			return rp
		}
	}
	return s.planNewChunk(st, d)
}

func (s *Session) planNewChunk(st *Stream, d *decision) chunkPlan {
	sp := &st.snd
	var p chunkPlan
	p.off = max64(sp.sent, sp.q.base)
	if end := sp.sendEnd(); end > p.off {
		p.avail = end - p.off
	}
	p.credit = sp.maxData - min64(sp.maxData, p.off)
	p.connCredit = s.conn.sendMax - min64(s.conn.sendMax, s.conn.sent)
	p.n = min(min64(p.avail, min64(p.credit, p.connCredit)), maxStreamFrame)
	if p.off >= sp.sent {
		p.n = min(p.n, s.retainedRoom(d))
	}
	// The first frame carries the whole preamble.
	if p.off == 0 && sp.preLen > 0 && p.n < sp.preLen {
		p.n = 0
		p.preBlocked = true
		return p
	}
	if p.off+p.n == sp.q.end && sp.finWr && !sp.finSent && !sp.reset {
		p.fin = true
	}
	p.open = p.n == 0 && !p.fin && !st.opened && (st.pinned || st.openWant)
	return p
}

// ClaimWrite consumes the permission published for the driver. Stale
// requests are rejected before sampling protocol time or leasing a batch.
func (s *Session) ClaimWrite(pipe, lane uint64, signal *WriteSignal) bool {
	if !signal.Ready.Load() {
		return false
	}
	signal.Ready.Store(false)
	p := s.pipe(pipe)
	if p == nil || p.out == nil {
		return false
	}
	ol := p.out.lane(lane)
	if ol == nil {
		return false
	}
	return signal == p.writeSignal(ol) && !ol.notWritable && s.writeWorkOn(p, ol)
}

// writeWorkOn reads work membership, without predicting which stream a
// scheduler would choose or constructing a routing decision.
func (s *Session) writeWorkOn(p *Pipe, ol *outLane) bool {
	if s.state == StateClosed || p.out.failed || ol.shut || ol.closeSent ||
		s.holdsFirst(p.id) || s.holdsActive(p) || p.mp != nil && p.mp.hs {
		return false
	}
	if s.closeFr.pending && !s.closeFr.waitLanes {
		return ol.lane == 0
	}
	if ol.frozen != nil {
		return ol.frozen.ready() <= s.now
	}
	if s.shp != nil && s.shapeDelayed(p) {
		// Nothing goes, but the wait of data at a closed gate is counted.
		return p.sh.uncounted(ol) && !s.limHeld(p) && s.Established() && s.streamWorkOn(p, ol)
	}
	if p.id == 0 && ol.lane == 0 && !ol.tpSent {
		return true
	}
	if ol.laneFirst {
		return s.state < StateClosing
	}
	if ol.lane > 0 && !ol.confirmed || !s.transportLive() {
		return false
	}
	if !s.Established() {
		return s.ping.wants() || s.earlyActive() && s.earlyWants()
	}
	// Stream data and copies give the writer no turn while the limiter
	// holds the pipe (as WantsWrite): such a turn ends empty.
	if !s.limHeld(p) && s.streamWorkOn(p, ol) {
		return true
	}
	if ol.lane != 0 {
		return s.mp == nil && s.ctlHead != nil && len(ol.boundSt) != 0
	}
	return s.sessionControlOn(p) || s.shapeWants(p, 0) ||
		s.recordDatagrams(p) ||
		p.mp != nil && s.pathControlOn(p)
}

func (s *Session) sessionControlOn(p *Pipe) bool {
	if !s.controlPending() {
		return false
	}
	if p.mp == nil {
		return true
	}
	primary, _ := s.primary()
	return s.carriesPrimary(p, primary)
}

// Record application and peer credit limits for quality reports.
func (s *Session) rateMoment(p *Pipe) {
	// All lanes share one send order and limiter. An idle lane or a
	// control-only batch must not renew the application-limited bubble
	// while another lane has data waiting for its turn.
	ps := &p.out.snd
	if s.dataForPipe(p) {
		p.path().re.blocked()
		if s.heldLocally(p, s.now) {
			s.heldWithData(p)
		}
		return
	}
	p.path().re.appLimited(ps.so)
	// For a delivery window the moment is the peer's while data for p waits
	// for its credit, and the application's otherwise.
	if s.creditHolds(p) {
		ps.creditBubble = ps.so
	} else {
		ps.appBubble = ps.so
	}
}

func (s *Session) streamWorkOn(p *Pipe, ol *outLane) bool {
	if s.sched.mask != 0 {
		return true
	}
	return p.mp != nil && (s.trialReady(p) || ol.lane == 0 && p.mp.copyQ.first != nil ||
		p.out.isCopy(ol))
}

func (s *Session) pathControlOn(p *Pipe) bool {
	a, m := p.mp, s.mp
	ctl := holdAdmits(a, sendControl)
	if a.firstRecord && ctl || m.pairAcks.contains(p) || a.needPing && s.pingTurn(p) ||
		ctl && m.ep.frame != nil && !a.epochSent && a.out == OutActive && epochPipe(p) {
		return true
	}
	primaryAck := s.ack != nil && s.ackOwed() && !s.ackPairOnly()
	backupAck := m.ackChanged && s.now >= m.redundantAt
	if primaryAck || backupAck || len(m.abandonQ) != 0 || len(m.owedAbandons()) != 0 {
		primary, backup := s.primary()
		if s.carriesPrimary(p, primary) && (primaryAck || len(m.owedAbandons()) != 0) || backupAck && m.copyRoute(primary, backup) == p {
			return true
		}
		for _, q := range m.abandonQ {
			if s.abandonGoesOn(q, p, primary) {
				return true
			}
		}
	}
	for _, q := range m.statusQ {
		if statusReady(q, p) {
			return true
		}
	}
	return false
}

// PollTransmit fills b with records for the outbound lane, at most limit
// bytes. It returns false when nothing is due.
func (s *Session) PollTransmit(pipe, lane uint64, b *Batch, limit int, now Time) bool {
	s.SetNow(now)
	if s.exchange != awaitingPeer {
		s.expireHandshake()
	}
	if s.mp != nil && s.mp.prefixNext() <= s.now {
		// Leave a simultaneous health verdict and repair to the timer.
		// Only the timer has given pending acknowledgements a turn.
		s.refreshRelativeStalls(s.now)
		if s.mp.clock.due.Next() > s.now {
			s.prefixTimers(s.now, true)
		}
	}
	b.reset()
	if s.conn.rx.pressure && !b.discardOnPut {
		// Ownership is back with the session and no batch references
		// or payments remain. Drop cached scratch under pressure.
		*b = Batch{poolClass: b.poolClass, discardOnPut: true}
	} else if !s.conn.rx.pressure {
		b.discardOnPut = false
	}
	b.Pipe, b.Lane = pipe, lane
	p := s.pipe(pipe)
	if p == nil || p.out == nil || p.out.failed || s.state == StateClosed {
		return false
	}
	ol := p.out.lane(lane)
	if ol == nil || ol.shut || ol.notWritable || s.holdsFirst(pipe) || s.holdsActive(p) || p.mp != nil && p.mp.hs {
		return false
	}
	if ol.frozen != nil {
		if !s.closeFr.pending || s.closeFr.waitLanes {
			return s.submitFrozen(p, ol, b)
		}
		s.releaseFrozen(ol, false)
	}
	var w recWriter
	w.init(b, ol.info.Framing, s.recMax(ol), limit)
	if ol.info.BatchBound {
		// Split the mark between one batch across the slots and one
		// pending turn. A large indivisible record can still go alone.
		w.recBound = int(min(uint64(w.recBound), s.lowat(p)/2))
	}
	w.quality, w.qualityOn = s.ack, p
	ol.gate.waits = false
	b.owner, b.provisional = ol, s.holdSends() && !s.earlyAccepted
	b.trackProgress = p.member != nil && p.member.rotation != nil
	if s.ack != nil && s.hasPeer() && (p.out.snd.lim != nil || backlogBound(p) ||
		s.streamWorkOn(p, ol) || s.dg != nil && (s.dg.sendCount != 0 || s.dg.copyCount != 0) ||
		s.mp != nil && s.mp.prefixScheduler != nil && s.mp.prefixPending != 0) {
		w.dataRoom = s.paceRoom(p)
	}
	// Every record of the pipe goes through its Shaper, a lane's PIPE_LANE
	// record included: it is planned, padded and
	// delayed like any other.
	var ps *pipeShape
	if s.shp != nil {
		b.trackProgress = b.trackProgress || s.acct.Enabled()
		if ps = s.shapeOf(p); ps != nil {
			s.dispatchFeedback() // due work before new selections
			if ps.sh == nil {
				ps = nil
			}
		}
		if ps != nil {
			ps.shapeEventsDue(s.now)
			ps.resumeRecordWait(ol)
			w.sh, w.gate = ps, ps
			w.exact = true
			if ps.caps&shaping.CapOutbound != 0 {
				b.shape = ps
			}
		}
	}
	if s.ack != nil && ps == nil && s.ack.qualityDue(p) {
		w.reportRoom = min(reportRoom, w.recMax/4, limit/4)
	}
	if pipe == 0 && lane == 0 && !ol.tpSent {
		if s.closeFr.pending && !s.closeFr.waitLanes {
			// CONNECTION_CLOSE is never held, and the parameters must
			// lead it: both go now, in one first record, unshaped.
			w.sh, w.gate, w.delayed = nil, nil, false
		}
		s.writeParams(&w, ol)
	}
	switch {
	case pipe == 0 && s.bootHeld() && !s.closeNow():
		// Only the parameters before BeforeActive releases the pipe.
	case ol.laneFirst:
		if s.state < StateClosing {
			s.writeLaneFirst(&w, p, ol)
		}
	case lane > 0 && !ol.confirmed:
	case s.closeFr.pending && !s.closeFr.waitLanes && !ol.closeSent && lane == 0:
		s.writeClose(&w, ol)
	case !s.transportLive() || ol.closeSent:
	case !s.hasPeer():
		s.writePing(&w)
		if s.earlyActive() {
			s.writeEarly(&w)
		}
	case s.mp != nil:
		if ps != nil && ps.reqLead && !s.controlPending() && (s.ack == nil || s.ack.deadline() > s.now) {
			s.shapeInject(&w)
		}
		s.mpWrite(&w, p, ol)
		s.shapeInject(&w)
	default:
		if ps != nil && ps.reqLead && !s.controlPending() && (s.ack == nil || s.ack.deadline() > s.now) {
			s.shapeInject(&w)
		}
		if lo := p.out.lo; lo != nil {
			lo.asm, lo.asmLane = b, ol
		}
		s.writeControl(&w)
		s.writeData(&w, p, ol)
		if s.ctlHead != nil || lane == 0 && s.blockedDue() {
			s.writeControl(&w)
		}
		if lo := p.out.lo; lo != nil {
			lo.asm, lo.asmLane = nil, nil
		}
		s.shapeInject(&w)
	}
	if w.oversize {
		// The session fails: what the batch took is not handed to a carrier.
		s.FailInternal("a frame exceeds the record limit")
		s.DiscardBatch(b)
		b.reset()
		return false
	}
	w.end()
	w.chargeGate()
	if w.dataSpent > 0 {
		w.newData = w.dataSpent > w.copied
		if p.out.lo != nil {
			s.tookTurn(p, ol, w.newData)
		}
		// The bound of a backlog-bound carrier has no timer until it is found
		// full: the next turn reads its count again.
		w.capped = w.capped || w.dataRoom == 0 && backlogBound(p)
	}
	if b.n == 0 {
		if len(b.incs) != 0 {
			s.DiscardBatch(b)
		}
		if s.ack != nil && !ol.notWritable {
			s.rateMoment(p)
		}
		return false
	}
	s.commitShape(&w)
	if len(b.writes) > 0 {
		s.freezeWrites(&w, p, ol)
		return s.submitFrozen(p, ol, b)
	}
	return s.handOff(&w, p, ol, ps)
}

func (s *Session) handOff(w *recWriter, p *Pipe, ol *outLane, ps *pipeShape) bool {
	lane, now := ol.lane, s.now
	s.afterBatch(w, p, ol)
	if !w.closed && !w.delayed && (w.capped || w.controlFull || paceGoesOn(w, p)) {
		s.wakeLaneWriter(p, ol)
	}
	if s.ack != nil {
		s.rateMoment(p)
	}
	ol.writing, ol.streamWrite = true, w.streamWrite
	if ol.lane == 0 && p.datagramRecords != 0 {
		s.passHeldHeads(p)
	}
	if ol.lane == 0 && p.mp != nil && p.mp.needPing {
		s.wakePingWaiters()
	}
	if ps != nil {
		ps.laneBlocked(ol)
		if lane == 0 && ps.delayActive {
			ps.refreshRecordFlows()
		}
	}
	ol.stallAt = now
	if !ol.inSendOrder() {
		ol.stallAt = Never
	}
	if p.mp != nil {
		if len(p.out.tierWaiters) != 0 {
			s.releaseTierWaiters(p)
		}
		s.armPathDeadline(p, pathStall)
		s.armPathDeadline(p, pathProbe)
	}
	return true
}

// afterBatch accounts positions and statistics of a produced batch; p and
// its outbound direction are live (PollTransmit checked them).
// lanePos is the batch's length in lane positions. A byte-stream batch
// already includes each record's canonical Size; message carriers omit
// Size on the wire but still count it in positions.
func (w *recWriter) lanePos() int {
	pos := w.b.n
	if w.framing == FramingRecords {
		for _, r := range w.b.recs {
			pos += varint.SizeVarint(uint64(r.size))
		}
	}
	return pos
}

func (s *Session) afterBatch(w *recWriter, p *Pipe, ol *outLane) {
	pos := w.lanePos()
	start := ol.pos
	ahead := s.queuedOn(p) // what waits ahead of this batch
	ol.pos += uint64(pos)
	ol.handed += uint64(pos)
	w.b.pos = uint64(pos)
	s.bindBatch(p, ol, w.b.touched, ol.pos)
	w.b.clearTouched()
	if w.anyElic {
		// A message carrier's batch counts whole, as for the samples.
		ol.elicitPos = ol.pos
		if w.framing != FramingRecords {
			ol.elicitPos = min64(start+uint64(w.elicEnd), ol.pos)
		}
	}
	s.stats.BytesSent += uint64(pos)
	if s.ack != nil {
		defer s.paceSent(p, w.b)
	}
	s.stats.RecordsSent += uint64(w.recs)
	p.out.records += uint64(w.recs)
	if s.ack != nil {
		w.deliveryRestricted = w.deliveryRestricted || !s.deliveryUnrestricted(p)
		s.ack.onSent(p, ol, start, w, s.now, ahead)
	}
	if w.traffic {
		p.trafficOut = s.now
	}
	if p.mp != nil {
		s.mpAfterBatch(w, p, ol, start, ahead)
	}
	if w.closed && !w.laneOnly {
		w.b.Shutdown = true
		s.checkLingerDone()
	}
	// Session without acknowledgement: a record passed to the carrier
	// restarts the idle timer unless it carries only QX_PING requests and
	// PADDING.
	if !s.feat.Acked() && !w.onlyPing {
		s.noteActivity(s.now)
	}
}

// queuedOn is Q_p: the bytes handed to p's outbound
// carrier that it has not taken yet (the batches being written), plus
// what the carrier holds unsent where the adapter reports it, over all
// lanes.
func (s *Session) queuedOn(p *Pipe) uint64 {
	if p.out == nil {
		return 0
	}
	var q uint64
	for _, l := range p.out.lanes {
		// Retain the last reported backlog for placement until the next
		// query. Age alone is no evidence it drained.
		q += l.handed + l.unsent
	}
	return q
}

// CarrierUnsent returns the carrier's own unsent bytes of p over its
// lanes, and whether the adapter reports them for any lane.
func (s *Session) carrierUnsent(p *Pipe) (uint64, bool) {
	if p.out == nil {
		return 0, false
	}
	var q uint64
	var known bool
	quality := p.pathQuality()
	for _, l := range p.out.lanes {
		if l.freshUnsent(quality, s.now) {
			q += l.unsent
			known = true
		}
	}
	return q, known
}

func (ol *outLane) freshUnsent(q *pathQuality, now Time) bool {
	if !ol.unsentKnown || q == nil {
		return ol.unsentKnown
	}
	return now < ol.unsentUntil(q, now)
}

// unsentUntil ends the life of a count when the bytes it covers could be
// confirmed, at the rate the path showed last once its reading expired.
func (ol *outLane) unsentUntil(q *pathQuality, now Time) Time {
	at, ok := q.unsentAt[ol.lane]
	if !ok {
		return 0
	}
	c, known := q.path.confirmation(now, ol.unsent)
	if r := q.path.provenRate(); !known && r > 0 {
		c = q.path.confirmationAt(now, ol.unsent, r)
	} else if !known {
		c, _ = q.path.confirmation(now, 0)
	}
	return at.Add(c + q.path.u)
}

// InitialLowWater is the mark of a carrier about to attach.
func (s *Session) InitialLowWater() int { return int(s.lowWaterFloor()) }

// NotsentLowat is the carrier low-water mark. A carrier polled for
// unsent bytes needs service for both the recheck and the next write.
func (s *Session) NotsentLowat(pipe uint64) uint64 { return s.lowat(s.pipe(pipe)) }

func (s *Session) lowat(p *Pipe) uint64 { return max(s.lowWaterFloor(), s.lowWaterEstimate(p)) }

// lowWaterEstimate is what the measured path asks for, 0 without one.
func (s *Session) lowWaterEstimate(p *Pipe) (mark uint64) {
	if p == nil || p.out == nil || s.ack == nil {
		return 0
	}
	x := p.path()
	if backlogBound(p) {
		mark = bytesAt(x.provenRate(), 2*limGranularity)
	}
	if r := p.rtt(); r != nil && r.has && r.min > 0 && x.re.hasSample {
		mark = max(mark, bytesAt(x.re.value(), r.min/8))
	}
	return mark
}

// SetCarrierUnsent records a valid count, including a measured zero.
func (s *Session) SetCarrierUnsent(pipe, lane, n uint64, now Time) {
	p := s.pipe(pipe)
	if p == nil || p.out == nil {
		return
	}
	ol := p.out.lane(lane)
	if ol == nil {
		return
	}
	if q := p.pathQuality(); q != nil {
		if !ol.freshUnsent(q, now) || ol.unsent != n {
			s.wakePrefix()
		}
		if q.unsentAt == nil {
			q.unsentAt = make(map[uint64]Time)
		}
		q.unsentAt[lane] = now
	}
	ol.unsent = n
	if !ol.unsentKnown {
		ol.unsentKnown = true
		s.refreshCarrierBound(p)
	}
	if p.out.snd.gated && s.gateSpace(p) > 0 {
		s.openGate(p)
		s.paceReleased()
	}
}

// CarrierUnsentUnavailable withdraws a lane's count after a failed query.
func (s *Session) CarrierUnsentUnavailable(pipe, lane uint64, now Time) {
	p := s.pipe(pipe)
	if p == nil || p.out == nil {
		return
	}
	if ol := p.out.lane(lane); ol != nil && ol.unsentKnown {
		s.SetNow(now)
		ol.unsent, ol.unsentKnown = 0, false
		s.wakePrefix()
		s.refreshCarrierBound(p)
	}
}

// A partial count cannot bound the carrier: the gate needs one of every
// lane. The limiter covers the hops behind it and leaves the pace to a
// carrier that shows its own queue.
func (s *Session) refreshCarrierBound(p *Pipe) {
	d := p.out
	covered := true
	for _, l := range d.lanes {
		if !l.unsentKnown && !l.refused {
			covered = false
			break
		}
	}
	if d.backlog == covered {
		return
	}
	d.backlog = covered
	if !covered && d.snd.gated {
		s.openGate(p)
		s.paceReleased()
	}
	if l := d.snd.lim; l != nil {
		l.unpaced = !s.blind(p)
		s.paceRefresh(p, l)
	}
}

// WriteDone reports that a batch was written (or failed); it releases the
// batch's references. n is the bytes the carrier took.
func (s *Session) WriteDone(b *Batch, n int, err error, now Time, physicalFault ...*PhysicalFault) {
	s.SetNow(now)
	s.wakePrefix()
	p := s.pipe(b.Pipe)
	var ol *outLane
	if p != nil && p.out != nil {
		ol = p.out.lane(b.Lane)
	}
	rotate := ol != nil && b.owner == ol && p.member != nil && p.member.rotation != nil
	if b.owner != nil && (b.Handoffs() || rotate) {
		bytes, records, _ := b.Tally(n, b.owner.info.Framing == FramingRecords, 0)
		b.settleHandoffs(records)
		if rotate {
			s.memberBytes(p, true, bytes)
		}
	}
	b.release()
	s.completeShape(b, n, ol)
	if ol != nil && b.owner == ol {
		if ol.streamWrite && (s.state == StateClosing || n < b.Len()) {
			s.settleDrainWrite(b, n, err)
		}
		ol.writing, ol.streamWrite = false, false
		if ol.frozen != nil && err == nil && ol.frozen.ready() <= now {
			s.wakeLaneWriter(p, ol)
		}
		if err == nil && p.sh != nil {
			p.sh.laneReady(ol)
			if b.Lane == 0 && p.sh.delayActive {
				p.sh.refreshRecordCopyDelay()
			}
		}
		if n > 0 && ol.stallAt != Never {
			p.out.tookAt = now
		}
		ol.handed -= min64(ol.handed, b.pos)
		if ol.closeSent && !ol.closeDone && err == nil && n == b.Len() {
			ol.closeDone = true
		}
		if err == nil && b.Pipe == 0 && b.Lane == 0 && ol.tpSent && !s.BootParamsWritten() {
			s.parametersWritten()
		}
		if ol.notWritable {
			// An explicit refusal can arrive during a write. Acceptance
			// restores the same state as a writability notification.
			if n > 0 && err == nil {
				s.SetWritable(b.Pipe, b.Lane, true, now)
			} else {
				ol.stallAt = Never
			}
		}
		if p.mp != nil {
			if err == nil {
				s.tryRecoverPipe(p)
			}
			s.armPathDeadline(p, pathStall)
		}
		if ol.placementWaiting {
			ol.placementWaiting = false
			if err == nil && s.streamWorkOn(p, ol) {
				s.wakePipe(p)
			}
		}
	}
	if err != nil && ol != nil && b.owner == ol {
		var fault *PhysicalFault
		if len(physicalFault) != 0 {
			fault = physicalFault[0]
		}
		s.PipeWriteFailed(b.Pipe, b.Lane, err, fault, now)
	} else if err == nil && b.owner != nil && b.owner == ol && b.Lane == 0 {
		s.routeWaitingDatagrams()
	}
	b.owner = nil
	s.checkLingerDone()
}

// peerCloseRead records that the peer's CONNECTION_CLOSE was read on p.
func (s *Session) peerCloseRead(p *Pipe) {
	if p.in == nil {
		return
	}
	p.in.ccRead = true
	s.checkLingerDone()
}

// closePipeIfDone closes the carrier independently of the application read
// drain. A failed reply leaves nothing to flush or shut down, even on a
// carrier that normally delivers a separate FIN.
func (s *Session) closePipeIfDone(p *Pipe) {
	if p.in == nil || !p.in.ccRead || p.in.closed || !s.pipeOutDone(p) {
		return
	}
	if l := p.in.lane(0); l == nil || l.info.HalfClose && !p.in.ended && p.out != nil && !p.out.failed {
		return
	}
	p.in.closed, p.in.ended = true, true
	s.cancelDatagramReports(p)
	for _, l := range p.in.lanes {
		l.ended = true
	}
	s.act(Action{Kind: ActClose, Pipe: p.id, Dir: DirBidi, After: s.lingerTimeout()})
}

// pipeOutDone reports that nothing more is to be written to p: its outbound
// side failed, has none, carried CONNECTION_CLOSE to the carrier, or will
// carry none.
func (s *Session) pipeOutDone(p *Pipe) bool {
	if p.out == nil || p.out.failed {
		return true
	}
	l := p.out.lane(0)
	return l == nil || l.closeDone || !l.closeSent && !s.closeFr.pending
}

func (s *Session) beginLinger() {
	s.closeFr.lingering = true
	s.timers.linger = s.now.Add(s.lingerTimeout())
	if s.drain.left > 0 {
		s.beginCloseWait()
	}
}

// CloseHandedOff reports whether a close no longer waits for the carriers:
// CONNECTION_CLOSE was written to every pipe that took it and is still
// alive, and no pipe that can carry it still lacks it; also for a session
// CLOSED or closed without CONNECTION_CLOSE. It is false before the close.
func (s *Session) CloseHandedOff() bool {
	switch {
	case s.state < StateClosing:
		return false
	case s.state == StateClosed || !s.closeFr.pending && !s.closeFr.sentAll:
		return true
	case s.closeFr.pending:
		return false
	}
	for _, p := range s.pipes {
		if p.out == nil || p.out.failed {
			continue
		}
		if l := p.out.lane(0); l != nil && l.closeSent && !l.closeDone {
			return false
		}
	}
	return true
}

// EndClose ends the handoff wait. Lane zero carries the close for the
// whole pipe. Only pipes that took the complete batch get to linger.
func (s *Session) EndClose() {
	if s.state != StateClosing || s.CloseHandedOff() {
		return
	}
	if s.drain.outcome == DrainPending {
		s.drain.outcome = DrainUnknown
	}
	accepted := false
	for _, p := range s.pipes {
		if p.out == nil || p.out.failed {
			continue
		}
		l := p.out.lane(0)
		if l != nil && l.closeDone {
			accepted = true
			continue
		}
		if l == nil || !l.closeSent && !s.canCarryClose(p) {
			continue
		}
		p.out.failed = true
		if p.in != nil {
			p.in.closed, p.in.ended = true, true
		}
		s.act(Action{Kind: ActAbort, Pipe: p.id, Dir: DirBidi})
	}
	if !accepted && s.drain.left == 0 {
		s.finishClose()
		return
	}
	s.closeFr.waitLanes = false
	s.checkLingerDone()
	if !accepted && s.state == StateClosing {
		s.closeCarriers()
	}
}

// holdsFirst reports whether pipe's output waits for ReleaseFirstFlight
// (a CONNECTION_CLOSE does not wait).
func (s *Session) holdsFirst(pipe uint64) bool {
	return s.firstHeld && pipe == 0 && !s.closeFr.pending
}

// ReleaseFirstFlight lets pipe 0 write what is queued, and starts the
// handshake timeout; it reports whether the first flight was held.
func (s *Session) ReleaseFirstFlight(now Time) bool {
	s.SetNow(now)
	if !s.firstHeld {
		return false
	}
	s.firstHeld = false
	if s.state < StateClosing && !s.Established() {
		s.timers.handshake = now.Add(s.cfg.HandshakeTimeout)
	}
	if p := s.pipe(0); p != nil {
		s.wakePipe(p)
	}
	return true
}

// writeParams writes the first record of the bootstrap pipe.
func (s *Session) writeParams(w *recWriter, ol *outLane) {
	block, e := wire.AppendParams(nil, &s.cfg.Local)
	if e != nil {
		s.failLocal(e)
		return
	}
	n := varint.SizeVarint(wire.TypeTransportParams) + varint.SizeVarint(uint64(len(block))) + len(block)
	written := w.frame(n, true, func(b []byte) []byte { return wire.AppendTransportParams(b, block) })
	if w.sh != nil && w.sh.caps&shaping.CapPlan != 0 {
		// Leave the TP to the ordinary planned-record finalizer. This
		// handoff ends before active frames, even if they already fit.
		// If TP is delayed or lacks room, nothing smaller may pass it.
		w.closed, w.laneOnly = true, true
	}
	if !written {
		return
	}
	s.paramsSent(ol)
	if w.laneOnly {
		s.wakePipe(w.sh.p)
	}
}

func (s *Session) paramsSent(ol *outLane) {
	ol.tpSent = true
	if !ol.info.MinRTT && !s.cfg.traceEnabled() && s.ping.outstanding == 0 {
		s.ping.requestFirst = true
	}
}

// writeClose writes CONNECTION_CLOSE; nothing follows it on the pipe.
func (s *Session) writeClose(w *recWriter, ol *outLane) {
	c := &s.closeFr
	n := wire.CloseLen(c.app, c.code, c.frameType, len(c.reason))
	if w.sh != nil {
		// A shaped open record ends under its plan; CONNECTION_CLOSE then
		// goes unshaped, never held. Unshaped, it joins the open record
		// (the parameters of a first record among them).
		w.end()
	}
	w.sh, w.delayed = nil, false
	if !w.frame(n, false, func(b []byte) []byte {
		return wire.AppendClose(b, c.app, c.code, c.frameType, c.reason)
	}) {
		return
	}
	ol.closeSent = true
	w.closed = true
}

// closeSentOn runs once CONNECTION_CLOSE was queued on every live outbound
// pipe: it shuts their write sides down after it and bounds the wait for
// the carriers to take it.
func (s *Session) closeSentOn() {
	for _, p := range s.pipes {
		if !s.canCarryClose(p) {
			continue
		}
		if l := p.out.lane(0); l != nil && !l.closeSent {
			return
		}
	}
	s.closeFr.pending = false
	s.closeFr.sentAll = true
	for _, p := range s.pipes {
		if p.out == nil || p.out.failed {
			continue
		}
		for _, l := range p.out.lanes {
			if !l.shut {
				l.shut = true
				s.act(Action{Kind: ActShutdown, Pipe: p.id, Lane: l.lane, Dir: DirOut})
			}
		}
	}
	// Queueing the batch does not change the handoff deadline.
	s.emitClosedEvent()
}

// checkLingerDone enters CLOSED once every inbound pipe ended. While
// CONNECTION_CLOSE is pending it rechecks whether the pipes that can still
// carry it all have it: a pipe that failed before taking it is no longer
// waited for.
func (s *Session) checkLingerDone() {
	if s.state != StateClosing {
		return
	}
	if s.closeFr.pending {
		if s.closeFr.waitLanes {
			if !s.lanesCovered() {
				return
			}
			s.endLaneWait()
		}
		s.closeSentOn()
	}
	if s.drain.carriersDone {
		if s.drain.left == 0 {
			s.finishClose()
		}
		return
	}
	// The last write result may be a failure reported without a batch.
	for _, p := range s.pipes {
		s.closePipeIfDone(p)
	}
	if !s.CloseHandedOff() {
		return
	}
	if s.closeFr.sentAll && !s.closeFr.lingering {
		s.beginLinger()
	}
	// A peer can finish reading before the carrier writer reports its result.
	if s.drain.outstanding != 0 || !s.inboundEnded() {
		return
	}
	if s.drain.on && s.drain.left > 0 {
		return // the reads or the drain deadline end the wait
	}
	s.finishClose()
}

// startReadDrain counts each queued offer or unread stream once. An
// offer holds the drain even when it has no bytes or end to read.
func (s *Session) startReadDrain() {
	for _, st := range s.streams {
		queued := st.offered && !st.accepted
		if r := &st.rcv; queued || (st.local || st.accepted) && st.hasR && !r.stopped && r.unread() {
			r.drainWait = true
			s.drain.left++
		}
	}
}

// drainRead ends the wait for st once its buffered data and its end have
// been read or dropped; the last one lets CLOSED proceed.
func (s *Session) drainRead(st *Stream, progress bool) {
	r := &st.rcv
	if !r.drainWait || st.offered && !st.accepted {
		return
	}
	if progress && s.closeFr.lingering {
		s.advanceCloseWait()
	}
	if r.stopped || !r.unread() {
		r.drainWait = false
		s.drain.left--
		s.checkLingerDone()
	}
}

// discardAcceptQueues releases offers that no application can take.
func (s *Session) discardAcceptQueues() {
	if s.streamQueues == nil {
		return
	}
	for t := range s.acceptQ {
		for st := s.acceptQ[t].pop(); st != nil; st = s.acceptQ[t].pop() {
			st.offered = false
			if st.rcv.drainWait {
				st.rcv.drainWait = false
				s.drain.left--
			}
			if q := st.dg; q != nil {
				for len(q.q) > 0 {
					s.dropReceivedDatagram(q.pop(s.dg))
				}
			}
			if st.hasR {
				if d := st.rcv.buf.clear(); d > 0 {
					s.bufSub(d)
				}
			}
		}
	}
}

// writeControl writes the coalesced control state ahead of
// data.
func (s *Session) writeControl(w *recWriter) {
	if w.b.Lane != 0 {
		if s.ctlHead != nil {
			s.writeBoundControls(w)
		}
		return
	}
	if s.ack != nil && s.mp == nil {
		s.ack.write(w, s.now)
	}
	s.writePingResponse(w)
	s.writeDatagramReports(w)
	if budgetReleased(s.conn.growWait.Done()) {
		s.applyConnWindow(s.conn.growTo)
	}
	if s.pend.maxData {
		s.reclaimReceiveWindow()
		v := s.nextReceiveCredit()
		if v > s.conn.adv || s.conn.adv == 0 || s.pend.forceMaxData {
			if !w.historyRoom(len(w.descs)+1) || !w.controlFrame(1+varint.SizeVarint(v), true, v <= s.conn.adv, func(b []byte) []byte { return wire.AppendMaxData(b, v) }) {
				return
			}
			w.logFrame(frameDesc{kind: dMaxData, val: v})
			s.pend.forceMaxData = false
			if s.mp != nil && (s.conn.peerBlock || s.conn.recv >= s.conn.adv) {
				s.copyMaxData = true
			}
			s.conn.adv = v
			s.conn.peerBlock = false
		}
		s.pend.maxData = false
	}
	for t := range 2 {
		if s.peerStreamGrowthReady(t) {
			s.growPeerStreams(t)
		}
		r := &s.rem[t]
		v := r.limit
		if s.pend.maxStreams[t] && !s.ga.sent {
			v = max(v, min(r.initial+r.discarded, maxStreamCount))
		}
		if v > r.limit || r.resend {
			if !w.streamCountControl(dMaxStreams, t == 0, v, &r.reported, wire.AppendMaxStreams) {
				return
			}
			r.limit = v
		}
		r.resend = false
		s.pend.maxStreams[t] = false
		if s.peerStreamGrowthReady(t) {
			s.wakeAllWriters()
		}
	}
	if s.ctlHead != nil && !s.writeStreamControls(w) {
		return
	}
	if s.dataBlockedDue() {
		v := s.conn.sendMax
		if !w.historyRoom(len(w.descs)+1) || !w.controlFrame(1+varint.SizeVarint(v), true, s.conn.blockedReported == v+1, func(b []byte) []byte { return wire.AppendDataBlocked(b, v) }) {
			return
		}
		s.conn.blockedReported = v + 1
		w.logFrame(frameDesc{kind: dDataBlocked, val: v})
	}
	s.pend.dataBlocked = false
	for t := range 2 {
		if s.streamsBlockedDue(t) {
			v := s.loc[t].limit
			if !w.streamCountControl(dStreamsBlocked, t == 0, v, &s.loc[t].blockedReported, wire.AppendStreamsBlocked) {
				return
			}
		}
		s.pend.streamsBlocked[t] = false
	}
	if s.pend.goaway {
		g := &s.ga
		n := 4 + varint.SizeVarint(g.sentWater[0]) + varint.SizeVarint(g.sentWater[1]) + varint.SizeVarint(g.code)
		if !w.historyRoom(len(w.descs)+1) || !w.controlFrame(n, true, g.phaseWritten == g.phase, func(b []byte) []byte { return wire.AppendGoAway(b, g.sentWater[0], g.sentWater[1], g.code) }) {
			return
		}
		g.phaseWritten = g.phase
		w.logFrame(frameDesc{kind: dGoAway, val: uint64(g.phase)})
		s.pend.goaway = false
	}
	s.writePing(w)
}

func (w *recWriter) streamCountControl(kind descKind, bidi bool, count uint64, reported *uint64, appendFrame func([]byte, bool, uint64) []byte) bool {
	if !w.historyRoom(len(w.descs)+1) || !w.controlFrame(1+varint.SizeVarint(count), true, *reported == count+1,
		func(b []byte) []byte { return appendFrame(b, bidi, count) }) {
		return false
	}
	*reported = count + 1
	w.logFrame(frameDesc{kind: kind, bidi: bidi, val: count})
	return true
}

// Without multipath, sending controls follow an existing binding.
// An unbound control starts one on lane zero.
func (d *outDir) controlBits(st *Stream, ol *outLane) uint8 {
	const sending = ctlReset | ctlBlocked
	bits := st.ctl
	if ol.lane != 0 {
		bits &= sending
	}
	if bits&sending != 0 {
		lane := d.boundLane(st)
		if lane == nil {
			lane = d.lanes[0]
		}
		if ol != lane {
			bits &^= sending
		}
	}
	return bits
}

func (s *Session) streamControlPending(p *Pipe, ol *outLane) bool {
	if p.out.lo == nil {
		return s.ctlHead != nil
	}
	if ol.lane != 0 {
		if s.ctlHead != nil {
			for _, b := range ol.boundSt {
				if b.st.inCtl && p.out.controlBits(b.st, ol) != 0 {
					return true
				}
			}
		}
		return false
	}
	for st := s.ctlHead; st != nil; st = st.ctlNext {
		if p.out.controlBits(st, ol) != 0 {
			return true
		}
	}
	return false
}

// Data lanes visit only their own bindings and newly placed directions.
// A terminal frame can remove a binding by swapping in the last one.
func (s *Session) writeBoundControls(w *recWriter) {
	//goland:noinspection GoMaybeNil // a batch's pipe is there until the batch is written
	ol, d := w.b.owner, s.pipe(w.b.Pipe).out
	write := func(st *Stream) bool {
		if !st.inCtl {
			return true
		}
		bits := d.controlBits(st, ol)
		return bits == 0 || s.writeStreamCtl(w, st, bits, d)
	}
	for i := 0; i < len(ol.boundSt); {
		st := ol.boundSt[i].st
		if !write(st) {
			return
		}
		if i < len(ol.boundSt) && ol.boundSt[i].st == st {
			i++
		}
	}
	for _, st := range w.b.touched {
		if _, bound := d.lo.laneOf[st]; !bound && !write(st) {
			return
		}
	}
}

func (s *Session) writeStreamControls(w *recWriter) bool {
	var d *outDir
	if s.mp == nil && s.feat.LanesOut && w.b.owner != nil {
		//goland:noinspection GoMaybeNil // a batch's pipe is there until the batch is written
		if out := s.pipe(w.b.Pipe).out; out.lo != nil {
			d = out
		}
	}
	for st := s.ctlHead; st != nil; {
		next, bits := st.ctlNext, st.ctl
		if d != nil {
			bits = d.controlBits(st, w.b.owner)
		}
		if bits != 0 && !s.writeStreamCtl(w, st, bits, d) {
			return false
		}
		st = next
	}
	return true
}

// writeStreamCtl writes the pending control frames of one stream; it
// returns false when the batch is full.
func (s *Session) writeStreamCtl(w *recWriter, st *Stream, bits uint8, d *outDir) bool {
	if st.ctlWaits() {
		// Its frames keep their bits and follow the opening STREAM frame.
		ctl := st.ctl
		s.unlinkCtl(st)
		st.ctl = ctl
		return true
	}
	id := st.id
	if bits&ctlMaxStreamData != 0 {
		r := &st.rcv
		v := max(r.readOff+r.window, r.adv)
		if !r.finKnown && !r.stopped && (v > r.adv || st.forceMSD) {
			if !w.historyRoom(len(w.descs)+1) || !w.controlFrame(1+varint.SizeVarint(id)+varint.SizeVarint(v), true, v <= r.adv,
				func(b []byte) []byte { return wire.AppendMaxStreamData(b, id, v) }) {
				return false
			}
			s.announce(st, w.pipe)
			w.logFrame(frameDesc{kind: dMaxStreamData, id: id, val: v})
			if s.mp != nil && (r.highest >= r.adv || r.blockedAtLimit()) {
				s.markCopyMSD(st)
			}
			r.adv = max64(r.adv, v)
			st.forceMSD = false
		}
		s.clearCtl(st, ctlMaxStreamData)
	}
	if bits&ctlStop != 0 {
		r := &st.rcv
		c := st.ext.stopCode
		if !w.historyRoom(len(w.descs)+1) || !w.controlFrame(1+varint.SizeVarint(id)+varint.SizeVarint(c), true, r.stopSent,
			func(b []byte) []byte { return wire.AppendStopSending(b, id, c) }) {
			return false
		}
		s.announce(st, w.pipe)
		w.logFrame(frameDesc{kind: dStop, id: id})
		w.activity, w.traffic = true, true
		w.onlyPing = false
		r.stopSent = true
		st.ctl &^= ctlStop
	}
	if bits&ctlReset != 0 {
		sp := &st.snd
		// Outside multipath the data below the Reliable Size precedes the
		// reset on the pipe.
		if sp.sent >= sp.resetRel {
			final := max64(sp.sent, sp.resetRel)
			code, rel, at := sp.resetCode, sp.resetRel, sp.resetAt
			n := 1 + varint.SizeVarint(id) + varint.SizeVarint(code) + varint.SizeVarint(final)
			if at {
				n += varint.SizeVarint(rel)
			}
			if !w.historyRoom(len(w.descs)+1) || !w.controlFrame(n, true, sp.resetSent, func(b []byte) []byte {
				if at {
					return wire.AppendResetStreamAt(b, id, code, final, rel)
				}
				return wire.AppendResetStream(b, id, code, final)
			}) {
				return false
			}
			s.announce(st, w.pipe)
			if d != nil {
				d.touchDirection(w.b, st)
			}
			sp.resetSent = true
			st.ctl &^= ctlReset
			w.logFrame(frameDesc{kind: dReset, id: id})
			if s.conn.sent < s.conn.sent+(final-sp.sent) {
				s.conn.sent += final - sp.sent
			}
			sp.sent = final
			s.syncUnsent(st)
			w.activity, w.traffic = true, true
			w.onlyPing = false
			// A provisional reset may still need replay.
			if !s.feat.Multipath && !s.holdSends() {
				s.sendTerminal(st, sendResetRecvd)
			}
		}
	}
	if bits&ctlPrio != 0 {
		x := st.x()
		seq, u, inc := x.reqSeq, x.reqUrgency, x.reqIncr
		n := 4 + varint.SizeVarint(id) + varint.SizeVarint(seq) + 1
		if !w.historyRoom(len(w.descs)+1) || !w.controlFrame(n, true, x.reqSent == seq, func(b []byte) []byte { return wire.AppendPriorityUpdate(b, id, seq, u, inc) }) {
			return false
		}
		s.announce(st, w.pipe)
		w.logFrame(frameDesc{kind: dPrio, id: id, val: seq})
		x.reqSent = seq
		st.ctl &^= ctlPrio
	}
	if bits&ctlBlocked != 0 && st.snd.blocked == st.snd.maxData+1 {
		v := st.snd.maxData
		if !w.historyRoom(len(w.descs)+1) || !w.controlFrame(1+varint.SizeVarint(id)+varint.SizeVarint(v), true, st.snd.blockedReported == v+1,
			func(b []byte) []byte { return wire.AppendStreamDataBlocked(b, id, v) }) {
			return false
		}
		s.announce(st, w.pipe)
		if d != nil {
			d.touchDirection(w.b, st)
		}
		st.snd.blockedReported = v + 1
		w.logFrame(frameDesc{kind: dStreamDataBlocked, id: id, val: v})
	}
	st.ctl &^= bits & ctlBlocked
	if st.ctl == 0 {
		s.unlinkCtl(st)
		if st.rcv.stopSent && st.ext.stopCode == wire.CodePacketError {
			s.maybeDiscard(st)
		}
	}
	return true
}

// writeData writes stream data in priority order; with lanes, only the
// directions bound to ol.
func (s *Session) writeData(w *recWriter, p *Pipe, ol *outLane) {
	var lp *Pipe // the pipe whose lanes streams bind to; nil without lanes
	if p.out.lo != nil {
		lp = p
	}
	var d *decision
	if p.mp != nil {
		d = s.mp.dec // prepared by mpWrite
	}
	var dgPipe *Pipe
	if ol.lane == 0 && s.dg != nil {
		dgPipe = p
	}
	if lp != nil {
		// Data that is held has no turn to hand on: this writer goes ahead
		// and waits for the release.
		if first := s.turnLane(lp, ol, d); first != ol && w.passesTurn() {
			s.wakeLaneWriter(lp, first)
			return
		}
	}
	s.writeScheduledData(w, lp, ol, d, dgPipe)
}

// writeScheduledData shares stream scheduling with early data. Only an
// established, datagram-capable lane zero supplies dgPipe.
func (s *Session) writeScheduledData(w *recWriter, lp *Pipe, ol *outLane, d *decision, dgPipe *Pipe) {
	if lp != nil && lp.out.lo.asm == nil {
		// Placement counts the directions this batch carries as bound to
		// its lane while it is assembled.
		lp.out.lo.asm, lp.out.lo.asmLane = w.b, ol
		defer func() { lp.out.lo.asm, lp.out.lo.asmLane = nil, nil }()
	}
	preferStream := false
	for s.sched.mask != 0 || dgPipe != nil && s.recordDatagrams(dgPipe) {
		// A record that is not open yet is planned by the chunk that
		// opens it, once one has data to send: a plan is made only for a
		// record that goes.
		if w.open && w.room() <= 0 && !w.nextRecord() {
			if w.gateWaiting && lp != nil {
				// What is left may be the data of other lanes.
				w.gateWaiting = s.laneHasData(lp, ol)
			}
			return
		}
		progressed := false
		it := s.sched.iter()
		for st := it.next(); st != nil; st = it.next() {
			if (d != nil || lp != nil) && !s.canSendOn(st, d) {
				s.holdFreshCredit(st)
				continue
			}
			if d != nil && !s.onPipe(d, st) {
				continue
			}
			if lp != nil {
				writes, other, want := s.lanePlace(lp, ol, st)
				if other != nil && s.writeWorkOn(lp, other) && (!other.gate.counting && w.dataRoom != 0 || w.passesTurn()) {
					// Another lane writes it now: that lane's writer may be
					// idle, so it is woken to take the data, or to have its
					// wait for the shaping gate counted.
					s.wakeLaneWriter(lp, other)
				}
				if want {
					s.wantLane(lp)
				}
				if !writes {
					continue
				}
			}
			beforeFin := dgPipe != nil && st.snd.finWr && s.dg.waitsFor(st)
			if dgPipe != nil && s.recordDatagrams(dgPipe) && (!preferStream || st.urgency > 0 || beforeFin) {
				urgency := st.urgency
				if preferStream && !beforeFin {
					urgency--
				}
				// A copy takes the same turns, also where originals go
				// ahead of their stream's FIN.
				sent, full := s.writeDatagram(w, dgPipe, urgency, int(st.urgency)-b2i(preferStream))
				if full {
					return
				}
				if sent {
					progressed, preferStream = true, true
					break
				}
			}
			r := s.sendChunk(w, st, d)
			if r == chunkFull {
				if !w.nextRecord() {
					return
				}
				progressed = true // the next record starts from the top priority
				break
			}
			if r == chunkSent {
				if lp != nil {
					// The direction binds to this lane once the batch is
					// produced (bindBatch); it is listed once.
					lp.out.touchDirection(w.b, st)
				}
				progressed, preferStream = true, false
				break
			}
		}
		if !progressed {
			if dgPipe == nil || !s.recordDatagrams(dgPipe) {
				return
			}
			sent, _ := s.writeDatagram(w, dgPipe, 7, 7)
			if !sent {
				return
			}
			preferStream = true
		}
	}
}

type chunkResult uint8

const (
	chunkSent chunkResult = iota
	chunkSkip
	chunkFull
)

// sendChunk puts the next frame of st into the record.
//
//goland:noinspection GoDfaConstantCondition // d is nil for a single-pipe writer (writeData)
func (s *Session) sendChunk(w *recWriter, st *Stream, d *decision) chunkResult {
	sp := &st.snd
	if !s.openingTurn(st) {
		return chunkSkip
	}
	if !st.idSet {
		if !s.canSendOn(st, d) {
			t := typeIndex(st.bidi)
			if s.hasPeer() && s.loc[t].next >= s.loc[t].limit {
				s.markStreamsBlocked(t)
				s.holdCredit(st)
			}
			if (s.hasPeer() || s.earlyActive()) && s.loc[t].next < s.loc[t].limit {
				// DATA_BLOCKED names the connection alone.
				s.blockedOn(st, false, true)
			}
			return chunkSkip
		}
		if !s.allocID(st) {
			return chunkSkip
		}
	}
	p := s.planChunk(st, d)
	if d != nil && p.resend && p.n != 0 && sp.mps.repair.covers(p.off) {
		r := &sp.mps.repair
		target, eligible := s.repairTarget(d, st, min64(p.n, r.hi-p.off))
		switch {
		case !eligible:
			s.retryPrefixTail(st)
			s.wakeAllWriters()
			return chunkSkip
		case target == nil:
			if native, ok := s.planNativeResend(st); ok {
				p = native
			} else {
				p = s.planNewChunk(st, d)
			}
		case target != d.p:
			s.chosen(d, target)
			return chunkSkip
		}
	}
	if p.preBlocked {
		if p.avail >= sp.preLen || sp.finWr {
			s.blockedOn(st, p.credit < sp.preLen, p.connCredit < sp.preLen)
			s.holdCredit(st)
		}
		return chunkSkip
	}
	if p.n == 0 && !p.fin && !p.open {
		if !st.sendable() {
			s.sched.remove(st)
		} else {
			s.holdFreshCredit(st)
		}
		return chunkSkip
	}
	off, n, fin := p.off, p.n, p.fin
	repair := p.resend && n != 0 && sp.mps.repair.covers(off)
	if repair {
		r := &sp.mps.repair
		n = min64(n, r.hi-off)
		if n == 0 || off == 0 && n < sp.preLen {
			return chunkSkip
		}

		if n != p.n {
			fin = false
		}
	}
	if d != nil && p.resend {
		if room := s.reinjectRoom(d.p); n > room {
			if room == 0 || off == 0 && room < sp.preLen {
				return chunkSkip
			}
			n, fin = room, false
		}
	} else if c := s.chunkRoom(d, st); d != nil && n > c {
		// One scheduling decision per chunk.
		n, fin = c, false
		if off == 0 && sp.preLen > n {
			n = sp.preLen
		}
	}
	// Datagrams queued for a stream not opened yet go right behind its
	// opening frame, ahead of its data and FIN: the opening chunk is the
	// opening frame alone.
	dgWait := off == 0 && !p.resend && !st.opened && s.hasPeer() && s.dg != nil && s.dg.waitsFor(st)
	if dgWait {
		n, fin = min64(n, sp.preLen), false
	}
	if (n > 0 || fin) && w.dataHeld() {
		return chunkFull // the limiter or the shaping gate holds the pipe's data back
	}
	if s.paceShort(w, n) {
		return chunkFull
	}
	hdr := wire.StreamHeaderLen(st.id, off, int(n), true)
	fits := w.room() - hdr // plans a record (shaping)
	room := w.dataFit(fits - w.reportRoom)
	if room <= 0 {
		return chunkFull
	}
	if n > uint64(room) {
		if off == 0 && sp.preLen > 0 && uint64(room) < sp.preLen {
			// The preamble goes whole: an open gate lets it through in debt.
			if uint64(max(fits, 0)) < sp.preLen {
				return chunkFull
			}
			room = int(sp.preLen)
		}
		n = uint64(room)
		fin = false
	}
	var data []byte
	var blk pin
	want, wantFin := n, fin
	own := func(off, n uint64) int {
		if p.resend {
			return -1
		}
		return int(n - min(n, max(off, sp.preLen)-off))
	}
	if n > 0 {
		data, blk = sp.q.peek(off, int(n))
		if uint64(len(data)) < n {
			n = uint64(len(data))
			fin = false
		}
	}
	slot, ackOK := st.planAck(w, off, n)
	if !ackOK {
		return chunkFull
	}
	if !w.stream(st.id, off, data, blk, fin, own(off, n)) {
		return chunkFull
	}
	if off == 0 && !p.resend && s.shp != nil {
		s.firstFrameOut(st.id, s.pipe(w.b.Pipe))
	}
	// The share is judged once the chunk is placed: placing it may bind
	// the stream to the pipe. A single pipe needs only the policy.
	if w.pipe != nil {
		defer func() {
			w.deliveryRestricted = w.deliveryRestricted || !s.unrestrictedDeliveryStream(w.pipe, st)
		}()
	} else if !s.unrestrictedDeliveryStream(nil, st) {
		w.deliveryRestricted = true
	}
	sp.q.markHandoffs(w.b, off, off+n)
	// The rest of the chunk from the following buffer segments joins the
	// frame (the writer coalesces contiguous data of one stream).
	for n < want {
		more, mblk := sp.q.peek(off+n, int(want-n))
		if len(more) == 0 {
			break
		}
		f := wantFin && n+uint64(len(more)) == want
		if !w.stream(st.id, off+n, more, mblk, f, own(off+n, uint64(len(more)))) {
			break
		}
		sp.q.markHandoffs(w.b, off+n, off+n+uint64(len(more)))
		n += uint64(len(more))
		fin = f
	}
	if slot {
		sp.mps.pending++
	}
	w.logFrame(frameDesc{kind: dStream, id: st.id, off: off, n: n, fin: fin, ackSlot: slot,
		fresh: d != nil && !s.cfg.traceNoPrefixRepair() && !p.resend && n > 0, repair: repair})
	w.spendData(n)
	st.countFrame(off, n)
	if p.resend {
		s.pathStats().BytesReinjected += n
		if !repair && n != 0 {
			s.chargeResend(st, off, off+n)
			sp.mps.noteCopy(w.pipe, off, n)
		}
		if d != nil && d.p.mp.held1 {
			d.p.mp.holdSent += n
		}
		m := sp.mps
		if repair {
			source := m.repair.source
			s.commitPrefixRepair(st, off, n)
			m.noteCopy(w.pipe, off, n)
			if source != nil && sp.sendEnd() > max64(sp.sent, sp.q.base) &&
				(sp.sent >= sp.maxData || s.conn.sent >= s.conn.sendMax) {
				s.penalize(source)
			}
			s.pathStats().BytesOpportunistic += n
			d.p.mp.oppBytes += n
		}
		if off == 0 && d != nil {
			m.openPipe, m.openSet = d.p.id, true // a reinjected copy of the opening frame
			s.routeDatagramStream(st)
		}
		s.dropResend(m, off, off+n)
		if fin {
			m.finResend = false
		}
		if !st.sendable() {
			s.sched.remove(st)
		}
		return chunkSent
	}
	if !st.opened && d != nil {
		m := sp.mpState()
		m.openPipe, m.openSet = d.p.id, true
	}
	s.announce(st, w.pipe)
	st.opened = true
	s.openedCtl(st)
	s.routeDatagramStream(st)
	if s.early != nil && !s.hasPeer() {
		s.early.sentAny = true
	}
	if sp.state == sendReady {
		sp.state = sendSend
	}
	if d != nil {
		s.chunkSent(d, w, st, off, n, fin)
		defer s.renewDecision(d)
	}
	newEnd := off + n
	if newEnd > sp.sent {
		if d != nil {
			d.pipeRoom -= min(d.pipeRoom, newEnd-sp.sent)
		}
		s.advanceFlight(st, newEnd)
	}
	if fin {
		sp.finSent = true
		sp.state = sendDataSent
	}
	switch {
	case s.feat.Multipath:
		sp.mpState()
		s.sendChanged(st)
	case s.holdSends():
		// Carrier early data: the bytes stay until the verdict.
		s.sendChanged(st)
	default:
		sp.q.release(sp.sent)
		s.sendChanged(st)
		if fin {
			s.sendTerminal(st, sendDataRecvd)
		}
	}
	if st.incr {
		st.sch.deficit += int32(n) + 1 // n is at most a record
		if st.sch.deficit >= quantum {
			s.sched.rotate(st)
		}
	}
	if !st.sendable() {
		s.sched.remove(st)
	} else {
		s.holdFreshCredit(st)
	}
	return chunkSent
}

// blockedOn queues STREAM_DATA_BLOCKED / DATA_BLOCKED once per limit.
func (s *Session) blockedOn(st *Stream, stream, conn bool) {
	if stream && st.snd.blocked != st.snd.maxData+1 {
		st.snd.blocked = st.snd.maxData + 1
		s.queueCtl(st, ctlBlocked)
	}
	if conn && s.conn.blocked != s.conn.sendMax+1 {
		s.conn.blocked = s.conn.sendMax + 1
		s.pend.dataBlocked = true
		s.wakeAllWriters()
	}
}

// markStreamsBlocked queues STREAMS_BLOCKED once per limit.
func (s *Session) markStreamsBlocked(t int) {
	if !s.hasPeer() {
		return
	}
	lc := &s.loc[t]
	if lc.blocked != lc.limit+1 {
		lc.blocked = lc.limit + 1
		s.pend.streamsBlocked[t] = true
		s.wakeAllWriters()
	}
}

// canCarryClose reports an outbound pipe that still takes a
// CONNECTION_CLOSE: not failed, not shut, live.
func (s *Session) canCarryClose(p *Pipe) bool {
	if p.out == nil || p.out.failed {
		return false
	}
	if l := p.out.lane(0); l == nil || l.shut {
		return false
	}
	// During setup the bootstrap carrier can carry a refusal even
	// though its multipath directions are not active yet.
	return !s.Established() || p.liveOut() && !p.retired() && (p.mp == nil || !p.mp.gated())
}
