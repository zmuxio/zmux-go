package core

import (
	"cmp"
	"slices"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// Tiers, usability and the tier gate.
// The gate is worked out at each scheduling decision from the values in
// force at that moment; it lives in session scratch storage and allocates
// nothing in steady state.

// class is the usable class of one moment: failover to standby pipes,
// and whether pipes in probation or awaiting revalidation count.
type class struct {
	standby       bool
	probOK        bool
	holdReturning bool
	proven        bool // leaves out pipes awaiting proof
}

// tierInfo is one usable tier of a gate.
type tierInfo struct {
	active                           *Pipe   // the usable pipe with the smallest OWD (session-affinity)
	lo, hi                           int     // its pipes: gate.pipes[lo:hi]
	q, r                             float64 // Q_t and R_t
	totalQ, totalR, activeQ, activeR float64
	prio                             uint64
	offered                          float64 // X_t
	unknown, activeUnknown, sat      bool
}

// gate is the tier gate at one decision.
type gate struct {
	base delayBase

	pipes                 []*Pipe // usable pipes, tier by tier, in attachment order within a tier
	tiers                 []tierInfo
	quality               []pathEstimate // lazy snapshot, indexed like pipes
	oldest                Time
	last                  int // index of the least-preferred eligible tier
	fed, activeFed        int // last tiers offered flexible and active-only bytes
	cls                   class
	dataWaiting, rrPruned bool
}

func (g *gate) tierOf(p *Pipe) int {
	pr, _ := p.mp.effPrio()
	for i := range g.tiers {
		if g.tiers[i].prio == pr {
			return i
		}
	}
	return -1
}

func (g *gate) tierPipes(i int) []*Pipe { return g.pipes[g.tiers[i].lo:g.tiers[i].hi] }

// usable reports whether p is usable in the gate's class.
func (g *gate) usable(s *Session, p *Pipe) bool { return s.classUsable(g.cls, p) }

// admits reports whether p is eligible: usable, in an eligible tier.
func (g *gate) admits(s *Session, p *Pipe) bool {
	if !g.usable(s, p) {
		return false
	}
	i := g.tierOf(p)
	return i >= 0 && i <= g.last
}

// inProbation reports whether a pipe's probation is running.
func (a *attach) awaitingFailback() bool {
	return a.health.send.generation > 1 && !a.health.snapshot.Send.Settled
}

func (a *attach) inProbation() bool { return a.prob.on }

// sendClass is the class of an outbound frame for the hold gate.
type sendClass uint8

const (
	// sendData: STREAM (retransmission and reinjection included), the
	// first batch, DATAGRAM originals, copies and replicas, prefix and
	// shaping data.
	sendData sendClass = iota
	// sendControl: every other session frame.
	sendControl
	// sendHeldAllowed: PIPE_PING, the PIPE_ACK answering a PIPE_PING of
	// the same attachment, the attachment's own PIPE_STATUS and
	// PIPE_ABANDON, CONNECTION_CLOSE and PADDING.
	sendHeldAllowed
)

// holdAdmits is the hold gate: a held outbound direction carries only
// frames of class sendHeldAllowed. maySend applies it to data and
// control; the pipe-level writers ask it for the frames they place.
func holdAdmits(a *attach, c sendClass) bool {
	return a == nil || c == sendHeldAllowed || !a.keepaliveOnly()
}

func controlClass(control bool) sendClass {
	if control {
		return sendControl
	}
	return sendData
}

// maySend is the common outbound protocol gate. Control retains its
// existing allowance for live pre-confirmation, suspect and drain lanes.
func maySend(p *Pipe, control bool) bool {
	if p == nil || p.out == nil || p.out.failed {
		return false
	}
	a := p.mp
	if a == nil {
		return true
	}
	return holdAdmits(a, controlClass(control)) && !a.gated() && !a.retired && !a.topologyOut &&
		(a.out == OutActive || control && a.liveOut())
}

func (p *Pipe) effectiveOut() bool {
	return p.mp != nil && !p.mp.awaitingProof && p.availableForService() && maySend(p, false)
}

func mayReceive(p *Pipe) bool {
	if p == nil || p.in == nil || p.in.ended {
		return false
	}
	a := p.mp
	return a == nil || !a.gated() && !a.retired && !a.draining && !a.topologyIn && a.in == InOpen
}

// pipeUsable reports whether an outbound pipe is usable for data; probOK
// lets pipes in probation or awaiting revalidation count.
func (s *Session) pipeUsable(p *Pipe, probOK bool) bool {
	a := p.mp
	if a == nil || !maySend(p, false) {
		return false
	}
	// An unverified sibling may still carry a repair when no proven
	// route remains. It cannot outrank a proven path or supply coverage.
	return !a.penalized && (probOK || !a.awaitingProof && !a.inProbation() && !a.reval)
}

func (s *Session) classUsable(c class, p *Pipe) bool {
	if p.mp == nil {
		return false
	}
	_, sb := p.mp.effPrio()
	return sb == c.standby && s.pipeUsable(p, c.probOK) && (!c.proven || !p.mp.awaitingProof) && (!c.holdReturning || !p.mp.awaitingFailback())
}

// usableClass returns the class of this moment; ok is false when no pipe
// is usable.
func (s *Session) usableClass() (class, bool) {
	var active, proven, settled [2]bool
	var holdReturning bool
	for _, p := range s.pipes {
		if p.mp != nil && p.mp.health.snapshot.Send.Settled && s.pipeUsable(p, false) {
			holdReturning = true
			break
		}
	}
	for _, p := range s.pipes {
		if !s.pipeUsable(p, true) {
			continue
		}
		_, standby := p.mp.effPrio()
		i := b2i(standby)
		active[i] = true
		proven[i] = proven[i] || !p.mp.awaitingProof
		if !p.mp.awaitingProof && !p.mp.inProbation() && !p.mp.reval && (!holdReturning || !p.mp.awaitingFailback()) {
			if !standby {
				return class{holdReturning: holdReturning}, true
			}
			settled[i] = true
		}
	}
	if settled[1] {
		return class{standby: true, holdReturning: holdReturning}, true
	}
	if proven[0] || proven[1] {
		return class{standby: !proven[0], probOK: true, proven: true}, true
	}
	return class{standby: !active[0], probOK: true}, active[0] || active[1]
}

func (m *multiPath) invalidateCandidates() {
	clear(m.candidateOrder)
	m.candidateOrder = m.candidateOrder[:0]
	m.candidatesValid = false
}

func (s *Session) orderedCandidates() []*Pipe {
	m := s.mp
	if m.candidatesValid && m.candidateGen == m.stateGen && len(m.candidateOrder) == len(s.pipes) {
		return m.candidateOrder
	}
	m.invalidateCandidates()
	m.candidateOrder = append(m.candidateOrder, s.pipes...)
	slices.SortStableFunc(m.candidateOrder, func(a, b *Pipe) int {
		if a.mp == nil || b.mp == nil {
			return b2i(a.mp == nil) - b2i(b.mp == nil)
		}
		pa, _ := a.mp.effPrio()
		pb, _ := b.mp.effPrio()
		return cmp.Compare(pa, pb)
	})
	m.candidateGen, m.candidatesValid = m.stateGen, true
	return m.candidateOrder
}

// notsentLowat is the carrier low-water mark of multipath sessions.
const notsentLowat = 32 << 10

// committed counts bytes, independently of write eligibility.
func (s *Session) committed(p *Pipe) float64 { return float64(s.queuedOn(p)) }

// A carrier explicitly signalling a full send buffer models the low-water
// mark. Neither a pacing hold nor an in-progress write is that signal:
// the latter's entire handed batch is already included in committed.
func (s *Session) queued(p *Pipe) float64 {
	q := s.committed(p)
	// waitsFor clears only the refusal, even if a local limiter still holds p.
	if p.out != nil && p.out.full() && (s.mp == nil || s.mp.openAs != p) {
		q = max(q, notsentLowat)
	}
	return q
}

// open reports whether p takes stream data now, on lane 0 or on another lane
// that data may go on: a write in progress holds back its own lane only.
func (s *Session) open(p *Pipe) bool {
	if s.lane0Open(p) {
		return true
	}
	return p.out != nil && !p.out.failed && slices.ContainsFunc(p.out.lanes[1:], func(ol *outLane) bool {
		return p.out.dataLane(ol) && !ol.shut && s.laneOpen(p, ol)
	})
}

// lane0Open is open for what only lane 0 carries.
func (s *Session) lane0Open(p *Pipe) bool {
	if p.out == nil || p.out.failed {
		return false
	}
	return s.mp != nil && s.mp.unpaced == p || s.laneOpen(p, p.out.lanes[0])
}

// full reports whether the carrier refuses bytes on every lane that stream
// data may go on.
func (d *outDir) full() bool {
	return d.lanes[0].notWritable && !slices.ContainsFunc(d.lanes[1:], func(ol *outLane) bool {
		return d.dataLane(ol) && !ol.shut && !ol.notWritable
	})
}

// laneOpen reports whether lane ol of p takes bytes now: its carrier
// accepts them and the limiter does not hold p. While waitsFor evaluates
// p, its carrier counts as accepting them.
func (s *Session) laneOpen(p *Pipe, ol *outLane) bool {
	if s.limHeld(p) {
		return false
	}
	if s.mp != nil && s.mp.openAs == p {
		return true
	}
	return !ol.notWritable && !ol.writing
}

// buildGate works out the gate now into g, whose storage it reuses, and
// returns it (nil when no pipe is usable). Each holder of a gate owns its
// storage (a decision its own, one-shot readers the session's scratch
// gate), so building one never changes a gate another holder still reads.
func (s *Session) buildGate(g *gate) *gate {
	return s.buildGateFor(g, nil, 0, 0)
}

// buildGateFor is the common tier cascade. An original datagram contributes
// its bytes and age to the offered work, and masks pipes it cannot use.
func (s *Session) buildGateFor(g *gate, datagram *outDgram, size int, carrier uint8) *gate {
	if s.workProbe != nil {
		s.workProbe.gates++
	}
	c, ok := s.usableClass()
	if !ok {
		return nil
	}
	g.cls = c
	g.rrPruned = false
	g.pipes = g.pipes[:0]
	g.tiers = g.tiers[:0]
	g.quality = g.quality[:0]
	for _, p := range s.orderedCandidates() {
		if s.classUsable(c, p) && (datagram == nil || s.datagramFitsCarrier(p, size, carrier)) {
			g.pipes = append(g.pipes, p)
		}
	}
	base := s.owdBase()
	g.base = base
	for lo := 0; lo < len(g.pipes); {
		pr, _ := g.pipes[lo].mp.effPrio()
		active := g.pipes[lo]
		aOWD := owdFrom(active.mp, base)
		hi := lo + 1
		for hi < len(g.pipes) {
			q, _ := g.pipes[hi].mp.effPrio()
			if q != pr {
				break
			}
			o := owdFrom(g.pipes[hi].mp, base)
			if o < aOWD {
				active, aOWD = g.pipes[hi], o
			}
			hi++
		}
		g.tiers = append(g.tiers, tierInfo{prio: pr, lo: lo, hi: hi, active: active})
		lo = hi
	}
	if len(g.tiers) > 1 {
		for i := range g.tiers {
			t := &g.tiers[i]
			for _, p := range g.tierPipes(i) {
				c := s.routeService(p)
				q := s.committed(p)
				t.totalQ += q
				if !c.known {
					c.rate = 0
				}
				t.totalR += c.rate
				t.unknown = t.unknown || !c.known
				if p == t.active {
					t.activeQ, t.activeR, t.activeUnknown = q, c.rate, !c.known
				}
			}
		}
	}
	return s.cascade(g, datagram, size)
}

// A chunk spends offered bytes. Pipe readings stay fixed for the batch.
func (s *Session) cascade(g *gate, datagram *outDgram, size int) *gate {
	g.last, g.fed, g.activeFed, g.dataWaiting = 0, 0, 0, false
	if len(g.tiers) <= 1 {
		return g
	}
	flexible, active, oldest, has := s.waitingData()
	g.oldest, g.dataWaiting = oldest, has
	if datagram != nil {
		flexible += uint64(size)
		if !has || datagram.at < oldest {
			oldest = datagram.at
		}
		has = true
	}
	shared, restricted := float64(flexible), float64(active)
	d := s.cfg.OverflowDelay
	seconds := float64(d) / 1e9
	for i := range g.tiers {
		t := &g.tiers[i]
		t.offered = shared + restricted
		if shared > 0 {
			g.fed = i
		}
		if restricted > 0 {
			g.activeFed = i
		}
		// Serve constrained demand first. The active pipe contributes only
		// its unused room to the rest of the tier.
		var used float64
		constrained := restricted > 0
		unknown := false
		if constrained {
			unknown = t.activeUnknown
			if unknown {
				restricted = 0
			}
			t.q, t.r = t.activeQ, t.activeR
			used = min(restricted, max(0, t.r*seconds-t.q))
			restricted -= used
		}
		if shared > 0 || !constrained {
			t.q, t.r, unknown = t.totalQ, t.totalR, t.unknown
		}
		room := t.r*seconds - t.q
		drain := restricted > 0 || !unknown && shared+used > room
		if unknown {
			shared = 0
		}
		shared = max(0, shared-max(0, room-used))
		aged := false
		if has {
			since := oldest
			if i > 0 {
				if e, ok := s.mp.eligibleSince(t.prio); ok && e > since {
					since = e
				} else if !ok {
					since = s.now
				}
			}
			aged = s.now.Sub(since) >= d
		}
		t.sat = drain || aged
		g.last = i
		if !t.sat {
			break
		}
	}
	return g
}

// streamOpen tests the lane the direction would actually use.
func (s *Session) streamOpen(p *Pipe, st *Stream) bool {
	if st == nil || p.out.lo == nil || len(p.out.lanes) == 1 {
		return s.open(p)
	}
	writes, l, _ := s.lanePlace(p, nil, st)
	return writes && !l.shut && !l.refused && (s.mp.unpaced == p || s.laneOpen(p, l))
}

// A partially blocked pipe can still carry other directions.
func (s *Session) laneBlockedFor(p *Pipe, st *Stream) bool {
	return p.out.lo != nil && len(p.out.lanes) > 1 && !s.streamOpen(p, st) && s.open(p)
}

func (s *Session) activeFor(g *gate, ti int, st *Stream) *Pipe {
	active := g.tiers[ti].active
	if !s.laneBlockedFor(active, st) {
		return active
	}
	var best *Pipe
	base := g.base
	for _, q := range g.tierPipes(ti) {
		if s.streamOpen(q, st) && (best == nil || owdFrom(q.mp, base) < owdFrom(best.mp, base)) {
			best = q
		}
	}
	return best
}

func (s *Session) takes(g *gate, p *Pipe) bool {
	return g.admits(s, p) && s.tierBlocker(g, g.tierOf(p), nil, 0) == nil
}

// tierBlocker returns the preferred writer to subscribe to for age overflow.
// A positive need denotes reinjection, including an indivisible preamble.
func (s *Session) tierBlocker(g *gate, ti int, st *Stream, need uint64) *Pipe {
	if ti == 0 {
		return nil
	}
	active := need == 0 && st != nil && s.policyOf(st) == PolicySessionAffinity
	if active && ti <= g.activeFed || !active && ti <= g.fed {
		return nil
	}
	for i := range ti {
		if active {
			if q := s.activeFor(g, i, st); q != nil && s.streamOpen(q, st) {
				return q
			}
			continue
		}
		for _, q := range g.tierPipes(i) {
			if need != 0 {
				if s.resendRoom(q, st) >= need {
					return q
				}
			} else if s.streamOpen(q, st) {
				return q
			}
		}
	}
	return nil
}

// tierMark is when a tier last became eligible.
type tierMark struct {
	prio  uint64
	since Time
}

func (m *multiPath) eligibleSince(prio uint64) (Time, bool) {
	if i, ok := slices.BinarySearchFunc(m.tierSince, prio, func(t tierMark, p uint64) int { return cmp.Compare(t.prio, p) }); ok {
		return m.tierSince[i].since, true
	}
	return 0, false
}

// refreshTiers records since when each eligible tier is eligible and
// reports saturation changes (at most one event per tier per second).
func (s *Session) refreshTierPlacement() {
	if s.sched.mask != 0 || len(s.mp.satRep) != 0 {
		s.refreshTiers(s.buildGate(&s.mp.gateBuf))
	}
}

func (s *Session) refreshTiers(g *gate) {
	m := s.mp
	if g == nil || g.last != 0 || len(m.tierSince) != 1 || m.tierSince[0].prio != g.tiers[0].prio {
		keep := m.tierScratch[:0]
		if g != nil {
			for i := 0; i <= g.last; i++ {
				pr := g.tiers[i].prio
				since, ok := m.eligibleSince(pr)
				if !ok {
					since = s.now
				}
				keep = append(keep, tierMark{pr, since})
			}
		}
		m.tierSince, m.tierScratch = keep, m.tierSince
	}
	if len(m.satRep) != 0 || g != nil && g.tiers[0].sat {
		s.reportSaturation(g)
	}
	s.checkTakeover()
	m.tierAt = s.tierDeadline(g)
}

type satReport struct {
	prio uint64
	at   Time
	sat  bool
}

// Merge in priority order. An absent tier is unsaturated, but retains
// its last notification until the rate limit expires.
func (s *Session) reportSaturation(g *gate) {
	m := s.mp
	var tiers []tierInfo
	if g != nil {
		tiers = g.tiers[:g.last+1]
	}
	old, out := m.satRep, m.satScratch[:0]
	for len(old) != 0 || len(tiers) != 0 {
		var r satReport
		existing := len(old) != 0 && (len(tiers) == 0 || old[0].prio <= tiers[0].prio)
		if existing {
			r, old = old[0], old[1:]
		} else {
			r.prio = tiers[0].prio
		}
		sat := false
		if len(tiers) != 0 && tiers[0].prio == r.prio {
			sat, tiers = tiers[0].sat, tiers[1:]
		}
		if !existing || s.now >= r.at.Add(saturationEvery) {
			if !r.sat && !sat {
				continue
			}
			if r.sat != sat {
				r.at, r.sat = s.now, sat
				s.emit(Event{Kind: EvTierSaturation, Code: r.prio, Saturated: sat})
			}
		}
		out = append(out, r)
	}
	m.satRep, m.satScratch = out, m.satRep
}

// tierDeadline is the next moment the age test can change a decision.
func (s *Session) tierDeadline(g *gate) Time {
	m := s.mp
	if len(m.tierSince) == 0 && len(m.satRep) == 0 {
		return Never
	}
	next := Never
	consider := func(at Time) {
		if at > s.now {
			next = minT(next, at)
		}
	}
	if g != nil && g.dataWaiting && len(m.tierSince) > 0 {
		oldest := g.oldest
		d := s.cfg.OverflowDelay
		consider(oldest.Add(d))
		for _, t := range m.tierSince[1:] {
			consider(maxT(oldest, t.since).Add(d))
		}
	}
	for _, r := range m.satRep {
		consider(r.at.Add(saturationEvery))
	}
	return next
}

// waitingData is X of the most-preferred tier and the age of its oldest
// byte: stream data ready within stream and session credit and not yet
// committed to a pipe, plus pending reinjection.
func (s *Session) waitingData() (uint64, uint64, Time, bool) {
	var fresh, active, lost uint64
	room := s.conn.sendMax - min64(s.conn.sendMax, s.conn.sent)
	var oldest Time
	has := false
	it := s.sched.iter()
	for st := it.next(); st != nil; st = it.next() {
		sp := &st.snd
		if m := sp.mps; m != nil {
			lost += m.resend.total()
		}
		r := min(s.readyBytes(st), room)
		if r == 0 && (sp.mps == nil || sp.mps.resend.len() == 0) {
			continue
		}
		room -= r
		if s.policyOf(st) == PolicySessionAffinity {
			active += r
		} else {
			fresh += r
		}
		w := max(sp.creditAt, st.waitStart(), s.conn.creditAt)
		if !has || w < oldest {
			oldest, has = w, true
		}
	}
	return fresh + lost, active, oldest, has
}

// readyBytes is a stream direction's data ready to send within its own
// credit and not yet committed (the preamble counts with it).
func (s *Session) readyBytes(st *Stream) uint64 {
	sp := &st.snd
	off := max64(sp.sent, sp.q.base)
	end := sp.sendEnd()
	if end <= off {
		return 0
	}
	n := s.expectedBytes(st)
	if st.idSet {
		n = min64(n, sp.maxData-min64(sp.maxData, off))
	} else if s.feat.Preamble {
		n += uint64(st.preSize()) // prepended when the ID is allocated
	}
	return n
}

// waitStart is when the stream direction's oldest ready byte began to
// wait: its write, or the start of the writer's wait for buffer space.
func (st *Stream) waitStart() Time {
	sp := &st.snd
	w := sp.waitAt
	if sp.wwait && sp.wwaitAt < w {
		w = sp.wwaitAt
	}
	return w
}

// ---- settings ----

// PipeSettings changes the tier settings of an attachment; nil fields
// stay. ClearSend* return a field to the peer's request.
type PipeSettings struct {
	SendPriority *uint64
	SendStandby  *bool
	RecvPriority *uint64
	RecvStandby  *bool
	Weight       *uint64
	Probation    *Duration // <0: the session default; 0 disables
	Liveness     *PipeLiveness
	// Hold sets or clears the local hold of the attachment.
	Hold              *bool
	ClearSendPriority bool
	ClearSendStandby  bool
}

// SetPipe applies tier settings to an attachment.
func (s *Session) SetPipe(id uint64, o PipeSettings) error {
	if !s.multipathActive() {
		return ErrNotNegotiated
	}
	p := s.pipe(id)
	if p == nil || p.mp == nil || p.mp.retired {
		return ErrInvalid
	}
	a := p.mp
	bp, bs := a.effPrio()
	bw := a.weight
	wasProbation := a.prob.on
	if o.SendPriority != nil {
		v := *o.SendPriority
		a.sendPrio = &v
	} else if o.ClearSendPriority {
		a.sendPrio = nil
	}
	if o.SendStandby != nil {
		v := *o.SendStandby
		a.sendStandby = &v
	} else if o.ClearSendStandby {
		a.sendStandby = nil
	}
	if o.Weight != nil {
		a.weight = *o.Weight
	}
	req := false
	if o.RecvPriority != nil {
		a.recvPrio = *o.RecvPriority
		req = true
	}
	if o.RecvStandby != nil {
		a.recvStandby = *o.RecvStandby
		req = true
	}
	if o.Probation != nil {
		a.probOpt = *o.Probation
		s.armPathDeadline(p, pathProbationEnd)
		s.armPathDeadline(p, pathProbationProbe)
		if s.probationBase(p) < 0 && a.prob.on {
			s.endProbation(p, s.now)
		}
	}
	if o.Liveness != nil {
		a.live = *o.Liveness
		s.refreshPathDeadlines(p)
	}
	if wasProbation != a.prob.on {
		s.syncPipeHealth(p)
		s.capacityChanged()
	}
	if o.Hold != nil && *o.Hold != a.keepaliveLocal {
		bh, bl, bpe := a.keepaliveOnly(), a.keepaliveLocal, a.keepalivePeer
		a.keepaliveLocal = *o.Hold
		req = true
		defer s.holdChanged(p, bh, bl, bpe)
	}
	if req {
		s.requestStatus(p)
	}
	if ap, as := a.effPrio(); ap != bp || as != bs || a.weight != bw {
		s.mp.control.valid = false
		s.mp.invalidateCandidates()
		s.emitPriority(p)
	}
	s.checkTakeover()
	s.refreshProbeDeadlines()
	s.wakeAllWriters()
	return nil
}

func (s *Session) emitPriority(p *Pipe) {
	if p.out == nil {
		return
	}
	s.dropPipeTrial(p)
	pr, sb := p.mp.effPrio()
	s.emit(Event{Kind: EvPipePriority, Pipe: p.id, Code: pr, Saturated: sb, Count: p.mp.weight, Source: p.mp.prioSource()})
}

// statusReq is one PIPE_STATUS owed.
type statusReq struct {
	seq     uint64
	prio    uint64
	standby bool
	held    bool // Status 2: the local hold
}

const statusOwedMax = 8

// requestStatus queues the current request for the peer's outbound
// direction as a new PIPE_STATUS (each change is one frame with the next
// sequence number).
func (s *Session) requestStatus(p *Pipe) {
	a := p.mp
	if p.in == nil {
		return
	}
	a.statusSeq++
	a.statusHeld = a.statusHeld || a.hs
	if len(a.statusQ) >= statusOwedMax {
		a.statusQ = a.statusQ[1:]
	}
	s.queueStatus(p, a.statusSeq)
}

// statusLost re-queues the latest request after its frame was lost.
func (s *Session) statusLost(p *Pipe, seq uint64) {
	a := p.mp
	if seq != a.statusSeq {
		return
	}
	for _, r := range a.statusQ {
		if r.seq == seq {
			return
		}
	}
	s.queueStatus(p, seq)
}

func (s *Session) queueStatus(p *Pipe, seq uint64) {
	a := p.mp
	if len(a.statusQ) == 0 {
		s.mp.statusQ.add(p)
	}
	a.statusQ = append(a.statusQ, statusReq{seq: seq, prio: a.recvPrio, standby: a.recvStandby && !a.takeover, held: a.keepaliveLocal})
	s.wakeAllWriters()
}

// onPipeStatus applies the peer's request for the local outbound
// direction.
func (s *Session) onPipeStatus(f *wire.Frame) *wire.Error {
	m := s.mp
	q := s.pipe(f.PipeID)
	if q == nil {
		if s.ownParity(f.PipeID) && f.PipeID >= m.nextID {
			return wire.NewError(wire.ProtocolViolation, "PIPE_STATUS for an untaken pipe ID", "pipe", f.PipeID)
		}
		return nil
	}
	a := q.mp
	if a == nil || a.retired || q.out == nil || f.Seq <= a.peerSeq {
		return nil
	}
	bp, bs := a.effPrio()
	bh, bl, bpe := a.keepaliveOnly(), a.keepaliveLocal, a.keepalivePeer
	a.peerSeq = f.Seq
	// Status 2 holds the attachment and its Priority is ignored; a later
	// Status 0 or 1 is the holder's release with its complete request.
	a.keepalivePeer = f.Status == wire.PipeStatusHeld
	if !a.keepalivePeer {
		a.peerPrio, a.peerStandby = f.Priority, f.Status == wire.PipeStatusStandby
	}
	if !s.Established() {
		// Retain the latest request in wire order. Path events, the
		// hold and its effect on coverage start with the bootstrap pair.
		return nil
	}
	if bpe != a.keepalivePeer {
		defer s.holdChanged(q, bh, bl, bpe)
	}
	if ap, as := a.effPrio(); ap != bp || as != bs {
		m.control.valid = false
		m.invalidateCandidates()
		s.emitPriority(q)
	}
	s.checkTakeover()
	s.refreshProbeDeadlines()
	s.wakeAllWriters()
	return nil
}

// checkTakeover runs the standby takeover: while an
// attachment's own standby outbound pipe carries the traffic because no
// non-standby pipe is usable, its standby request for the peer's
// direction is replaced by "available"; once a non-standby pipe is usable
// again the configured request is restored.
func (s *Session) checkTakeover() {
	if s.mp == nil {
		return
	}
	c, ok := s.usableClass()
	for _, p := range s.pipes {
		a := p.mp
		if a == nil || a.retired {
			continue
		}
		_, sb := a.effPrio()
		want := a.recvStandby && sb && ok && c.standby && s.classUsable(c, p)
		if want != a.takeover {
			a.takeover = want
			s.requestStatus(p)
		}
	}
}

// writeStatus writes the PIPE_STATUS frames owed for q.
func (s *Session) writeStatus(w *recWriter, q *Pipe) bool {
	qa := q.mp
	for len(qa.statusQ) > 0 {
		r := qa.statusQ[0]
		id := q.id
		st := wire.PipeStatusAvailable
		switch {
		case r.held:
			st = wire.PipeStatusHeld
		case r.standby:
			st = wire.PipeStatusStandby
		}
		n := 4 + varint.SizeVarint(id) + varint.SizeVarint(r.seq) + varint.SizeVarint(st) + varint.SizeVarint(r.prio)
		if !w.historyRoom(len(w.descs)+1) || !w.controlFrame(n, true, r.seq <= qa.statusWritten, func(b []byte) []byte { return wire.AppendPipeStatus(b, id, r.seq, st, r.prio) }) {
			return false
		}
		qa.statusWritten = max(qa.statusWritten, r.seq)
		w.logFrame(frameDesc{kind: dStatus, id: id, val: r.seq})
		qa.statusQ = qa.statusQ[1:]
	}
	qa.statusQ, qa.statusHeld = nil, false
	return true
}

// statusReady reports whether q's PIPE_STATUS may go out on p: the attachment is
// ACTIVE, and a change made while JOINING goes on the attachment itself, or for a
// down attachment once its first record has arrived.
func statusReady(q, p *Pipe) bool {
	qa := q.mp
	if qa == nil || len(qa.statusQ) == 0 || qa.retired || qa.hs || q.in == nil || qa.in != InOpen {
		return false
	}
	if qa.statusQ[0].seq <= qa.statusWritten && !maySend(p, false) {
		return false
	}
	if q != p && !holdAdmits(p.mp, sendControl) {
		return false // a held pipe carries only its own attachment's
	}
	return !qa.statusHeld || q == p
}
