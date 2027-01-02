package core

import (
	"math"
	"slices"

	"github.com/zmuxio/zmux-go/internal/wire"
)

type datagramPath struct {
	pipe    *Pipe
	tier    uint64
	eta     float64
	unknown bool
	channel bool
	late    bool
}

// datagramOpening is the S7 constraint. The opening can become temporarily
// unavailable, in which case an original must wait for a reinjection or ACK.
func (s *Session) datagramOpening(st *Stream) (*Pipe, bool) {
	if s.mp == nil || st == nil || !st.local {
		return nil, false
	}
	m := st.snd.mps
	if m != nil && m.openAcked {
		return nil, false
	}
	if m == nil || !m.openSet {
		return nil, true
	}
	return s.pipe(m.openPipe), true
}

func (s *Session) recordDatagramFits(p *Pipe, n int) bool {
	ol := p.out.lane(0)
	return ol != nil && ol.confirmed && !ol.shut &&
		datagramFrameLen(n, false) <= s.recMax(ol) &&
		uint64(datagramFrameLen(n, false)) <= s.peerMaxDgram
}

func (s *Session) datagramPathFor(o *outDgram, shaped bool) datagramPath {
	if o.egress.Guarded() {
		return s.guardedDatagramPath(o, nil, shaped)
	}
	n := s.datagramDataLen(o)
	opening, constrained, class, usable := s.datagramClass(o.st)
	if ps := o.reserved; shaped && ps != nil && ps.p.sh == ps && s.datagramUsable(ps.p, opening, constrained, class, usable) &&
		s.channelOf(ps.p).takes(n) {
		return datagramPath{pipe: ps.p, channel: true}
	}
	base := s.owdBase()
	var best datagramPath
	var leastTier, greatestTier uint64 = ^uint64(0), 0
	late, mayImprove, waitingNative := false, false, false
	carrier := o.opts.Carrier
	for _, p := range s.pipes {
		if !s.datagramUsable(p, opening, constrained, class, usable) {
			continue
		}
		path, writable := s.datagramPlacement(p, nil, n, carrier, o.deadline, shaped, base)
		if path.pipe == nil {
			continue
		}
		if path.channel && carrier != DatagramRequireNative {
			// A native path that takes this size owns the representation
			// even while its channel takes none for the moment.
			carrier = DatagramRequireNative
			best, late, mayImprove = datagramPath{}, false, false
			leastTier, greatestTier = ^uint64(0), 0
		}
		if path.channel && !writable {
			waitingNative = true
		} else {
			leastTier, greatestTier = min(leastTier, path.tier), max(greatestTier, path.tier)
		}
		if !writable || path.late {
			late = late || writable && path.late
			mayImprove = mayImprove || !writable && !path.late
			continue
		}
		if betterDatagramPath(path, best) {
			best = path
		}
	}
	if s.mp != nil && !constrained && greatestTier > leastTier {
		g := s.buildGateFor(&s.dg.pathGate, o, n, carrier)
		best, late, mayImprove = datagramPath{}, false, waitingNative
		if g != nil {
			for _, p := range g.pipes {
				if !s.takes(g, p) {
					continue
				}
				path, writable := s.datagramPlacement(p, nil, n, carrier, o.deadline, shaped, base)
				if !writable || path.late {
					late = late || writable && path.late
					mayImprove = mayImprove || !writable && !path.late
					continue
				}
				if betterDatagramPath(path, best) {
					best = path
				}
			}
		}
	}
	best.late = best.pipe == nil && late && !mayImprove
	return best
}

func (s *Session) datagramClass(st *Stream) (opening *Pipe, constrained bool, c class, usable bool) {
	opening, constrained = s.datagramOpening(st)
	usable = true
	if s.mp != nil && !constrained {
		c, usable = s.usableClass()
	}
	return opening, constrained, c, usable
}

func (s *Session) datagramUsable(p, opening *Pipe, constrained bool, c class, usable bool) bool {
	return maySend(p, false) && usable && (!constrained || p == opening) &&
		(p.mp == nil || constrained || s.classUsable(c, p))
}

func betterDatagramPath(path, best datagramPath) bool {
	return best.pipe == nil || path.channel && !best.channel ||
		path.channel == best.channel && (best.unknown && !path.unknown || path.unknown == best.unknown && path.eta < best.eta)
}

// datagramDataNow is the largest Datagram Data that some outgoing pipe takes
// in the form carrier allows, and why a larger one cannot leave. Health and
// preference change by themselves and are left out. The size is open while
// there is no pipe or one is still being set up.
func (s *Session) datagramDataNow(carrier uint8) (int, DatagramDropReason) {
	most, native, pipes := -1, false, false
	for _, p := range s.pipes {
		if p.out == nil || p.out.failed || p.mp != nil && p.mp.retired {
			continue
		}
		pipes = true
		if c := s.channelOf(p); c.Limit != 0 && carrier != datagramRecordOnly {
			native = true
			if c.Limit < 0 {
				return math.MaxInt, ""
			}
			most = max(most, min(c.size()-wire.ChannelDatagramLen(c.HasID, c.ID, 0), int(s.peerMaxDgram)-1))
		}
		if carrier == DatagramRequireNative {
			continue
		}
		if l := p.out.lane(0); l != nil && !l.shut {
			if !l.confirmed {
				return math.MaxInt, ""
			}
			most = max(most, datagramDataMax(min(s.peerMaxDgram, uint64(s.recMax(l))), false))
		}
	}
	switch {
	case !pipes:
		return math.MaxInt, ""
	case carrier == DatagramRequireNative && !native:
		return -1, DatagramDropNoNativePath
	}
	return most, DatagramDropTooLarge
}

func (s *Session) datagramFitsCarrier(p *Pipe, n int, carrier uint8) bool {
	return carrier != datagramRecordOnly && s.channelOf(p).takes(n) || carrier != DatagramRequireNative && s.recordDatagramFits(p, n)
}

func (s *Session) datagramPlacement(p, writer *Pipe, n int, carrier uint8, deadline Time, shaped bool, base delayBase) (datagramPath, bool) {
	use := s.channelOf(p)
	ch := carrier != datagramRecordOnly && use.supports(n)
	if !ch && (carrier == DatagramRequireNative || !s.recordDatagramFits(p, n)) {
		return datagramPath{}, false
	}
	return s.datagramPlacementFor(p, writer, n, ch, deadline, shaped, base)
}

func (s *Session) datagramPlacementFor(p, writer *Pipe, n int, ch bool, deadline Time, shaped bool, base delayBase) (datagramPath, bool) {
	path := datagramPath{pipe: p, channel: ch}
	if ch && !s.channelOf(p).takes(n) {
		return path, false
	}
	if p.mp != nil {
		path.tier, _ = p.mp.effPrio()
		path.eta = float64(owdFrom(p.mp, base)) / 1e9
		if !ch {
			if r, ok := s.rateOf(p); ok {
				path.eta += (s.queued(p) + float64(n)) / r
			} else {
				path.unknown = true
			}
		}
	}
	if shaped && ch && p.sh != nil && p.sh.native.ready > s.now {
		path.eta += float64(p.sh.native.ready.Sub(s.now)) / float64(Second)
	}
	path.late = deadline != Never && path.eta > float64(deadline.Sub(s.now))/1e9
	return path, ch || p == writer || s.lane0Open(p)
}

func (s *Session) datagramCapacity(st *Stream) (record, limit, room int) {
	room = -1 // distinguish an empty-only channel from no channel
	opening, constrained := s.datagramOpening(st)
	class, usable := class{}, true
	if constrained && opening == nil {
		constrained = false
	}
	if s.mp != nil && !constrained {
		class, usable = s.usableClass()
	}
	for _, p := range s.pipes {
		if !s.datagramUsable(p, opening, constrained, class, usable) {
			continue
		}
		for _, lane := range p.out.lanes {
			if lane.lane == 0 && lane.confirmed && !lane.shut {
				record = max(record, s.recMax(lane))
			}
		}
		if c := s.channelOf(p); c.Limit > 0 {
			header := wire.ChannelDatagramLen(c.HasID, c.ID, 0)
			limit = max(limit, c.Limit-header)
			room = max(room, c.Room-header)
		}
	}
	return record, limit, room
}

type datagramFlow struct {
	stream *Stream
	queue  []outDgram
	expiry Deadline[datagramExpiry]
	route  datagramPath
	delay  flowDelay
	datagramWaits
	flowLinks
	pass                     int // the member route belongs to, while it passes a held-up head
	codel                    codel
	bytes                    int // queued payload bytes (DgramStreamSize)
	nativeCount, nativeBytes int // native in-flight entries and payload
}

// A flow or replica path owns its queued datagrams and its earliest
// expiry. Only that owner revisits its queue when its first expiry moves.
// Without either the entry is the session's turn to trim its evidence.
type datagramExpiry struct {
	flow *datagramFlow
	pipe *Pipe
}

// datagramUrgency is the urgency of st's datagrams, or of the session's
// own for nil.
func (s *Session) datagramUrgency(st *Stream) uint8 {
	if st == nil {
		return min(s.cfg.DatagramUrgency, 7)
	}
	return st.urgency
}

func (s *Session) enqueueDatagram(o outDgram) {
	d := s.dgState()
	f := d.appendDatagram(o)
	s.routeEnqueuedDatagrams(f, len(f.queue)-1)
}

// appendDatagram records a reservation. Group admission reserves all capacity
// before using it, so it can install every child in the same owner turn.
func (d *dgramState) appendDatagram(o outDgram) *datagramFlow {
	f := d.flows[o.st]
	if f == nil {
		f, d.idleFlow = d.idleFlow, nil
		if f == nil {
			f = new(datagramFlow)
		}
		f.stream = o.st
		if d.flows == nil {
			d.flows = make(map[*Stream]*datagramFlow)
		}
		d.flows[o.st] = f
	}
	f.push(o)
	if f.active == 0 {
		d.activate(f)
	}
	f.bytes += o.n
	d.sendCount++
	d.armDatagramExpiry(&f.expiry, datagramExpiry{flow: f}, o.deadline)
	d.sendBytes += o.n
	return f
}

func (s *Session) routeEnqueuedDatagrams(f *datagramFlow, first int) {
	switch {
	case first != 0 && s.shp != nil:
		s.refreshFlowDelay(f)
	case first == 0 || s.mayPass(f, first):
		s.routeDatagram(f)
	}
	if first == 0 || f.route.pipe == nil {
		s.checkNativeCapacity(f)
	}
}

// A carrier that only exposes a capacity query can gain room without
// notifying us. New demand also refreshes a blocked head.
func (s *Session) checkNativeCapacity(f *datagramFlow) {
	if f.route.channel || !s.Established() || !s.feat.CarrierDatagrams || len(f.queue) == 0 {
		return
	}
	o := &f.queue[0]
	if ready, _ := o.ready(); !ready {
		return
	}
	opening, constrained := s.datagramOpening(o.st)
	for _, p := range s.pipes {
		if maySend(p, false) && (!constrained || p == opening) && p.out.lanes[0].info.Channel {
			s.wake(p.chSig)
		}
	}
}

// routeDatagram moves the flow head's registration to its current consumer.
// The registration also identifies the frame that consumer may dispatch.
func (s *Session) routeDatagram(f *datagramFlow) {
	var next datagramPath
	if len(f.queue) != 0 && s.Established() && s.state < StateClosing {
		o := &f.queue[0]
		if ready, _ := o.ready(); ready && o.deadline > s.now {
			next = s.datagramPathFor(o, true)
		}
	}
	f.pass = 0
	if next.pipe == nil && !next.late {
		f.pass, next = s.passHead(f)
	}
	old := f.route
	f.route = next
	s.dg.checkHead(f)
	s.dg.await(f, s.routeWaits(f))
	if s.shp != nil {
		s.refreshFlowDelay(f)
	}
	if old.pipe == next.pipe && old.channel == next.channel {
		return
	}
	s.listFlow(f)
	if old.pipe != nil && !old.channel {
		old.pipe.datagramRecords--
	}
	if next.pipe == nil {
		return
	}
	if next.channel {
		s.wake(next.pipe.chSig)
	} else {
		next.pipe.datagramRecords++
		s.wakePipe(next.pipe)
	}
}

func (s *Session) routeDatagramStream(st *Stream) {
	if s.dg != nil {
		if f := s.dg.flows[st]; f != nil {
			s.routeDatagram(f)
		}
	}
}

func (s *Session) routeDatagrams() {
	if s.dg != nil {
		for _, f := range s.dg.active {
			s.routeDatagram(f)
		}
	}
}

// routeWaits reports a head that waits for the writer's progress, or whose
// prospects on its path change with it.
func (s *Session) routeWaits(f *datagramFlow) bool {
	if len(f.queue) == 0 {
		return false
	}
	o := &f.queue[0]
	if f.pass != 0 {
		return true // its head still waits
	}
	if f.route.pipe == nil {
		ready, _ := o.ready()
		return ready
	}
	return o.egress.Guarded() || o.deadline != Never && f.route.pipe.mp != nil
}

// routeWaitingDatagrams follows progress that leaves the paths as they
// are. With one unshaped path only the waiting heads depend on it.
func (s *Session) routeWaitingDatagrams() {
	if len(s.pipes) > 1 || s.shp != nil {
		s.routeDatagrams()
	} else if d := s.dg; d != nil {
		for _, f := range slices.Backward(d.waiting) { // a routed head gives its slot to the last one
			s.routeDatagram(f)
		}
	}
}

func (s *Session) recordDatagrams(p *Pipe) bool {
	return p.datagramRecords != 0 || s.datagramCopyDue(p, false)
}

// streamSendRoom is the room left in st's per-stream send budget
// (DgramStreamSize): negative when over, maxInt without a limit or for
// session datagrams (st nil).
func (s *Session) streamSendRoom(st *Stream) int {
	limit := s.cfg.DgramStreamSize
	if st == nil || limit == 0 {
		return math.MaxInt
	}
	return int(min(limit, math.MaxInt>>1)) - s.streamSendCharge(st)
}

// streamSendCharge is what a stream holds on the send side: the payload of
// its queued and native in-flight datagrams and, for a packet stream, its
// queued and committed unsent capsules, plus sendEntryCost for each.
func (s *Session) streamSendCharge(st *Stream) int {
	n := 0
	if pq := st.optional().pkt; pq != nil {
		n += pq.queued + pq.unsent
	}
	if s.dg != nil {
		if f := s.dg.flows[st]; f != nil {
			n += f.bytes + f.nativeBytes
		}
	}
	return n + s.streamSendEntries(st)*sendEntryCost
}

// streamSendEntries counts the entries of st's send charge: its queued and
// native in-flight datagrams and its queued and committed unsent capsules,
// one each. DgramStreamQ can bound it.
func (s *Session) streamSendEntries(st *Stream) int {
	n := 0
	if pq := st.optional().pkt; pq != nil {
		n += pq.q.n + len(pq.committed)
	}
	if s.dg != nil {
		if f := s.dg.flows[st]; f != nil {
			n += len(f.queue) + f.nativeCount
		}
	}
	return n
}

// streamSendSlots is the room left in st's entry bound (DgramStreamQ):
// negative when over, maxInt for session datagrams (st nil) or without a
// per-stream count.
func (s *Session) streamSendSlots(st *Stream) int {
	if st == nil || s.cfg.DgramStreamQ <= 0 {
		return math.MaxInt
	}
	return s.cfg.DgramStreamQ - s.streamSendEntries(st)
}

// dropDatagram drops f's head, counted under reason ("" counts only the
// total).
func (s *Session) dropDatagram(f *datagramFlow, reason DatagramDropReason) {
	s.removeDatagram(f, false)
	s.countSendDrop(reason)
}

// removeDatagram takes out f's head. A dispatch also takes f's turn.
func (s *Session) removeDatagram(f *datagramFlow, rotate bool) {
	d := s.dg
	s.settleFlowDelay(f)
	s.releaseDatagram(f, &f.queue[0])
	f.pop()
	if rotate {
		d.takeTurn(f)
	}
	s.routeDatagram(f)
	s.checkNativeCapacity(f)
	s.finishDatagramRemoval(f, 1)
	if len(f.queue) == 0 {
		d.deactivate(f)
	}
}

func (s *Session) finishDatagramRemoval(f *datagramFlow, n int) {
	// A timer armed for a departed member fires once and then rearms, which
	// spares most departures a move in the timer queue.
	if len(f.queue) == 0 {
		s.dg.expiry.Cancel(&f.expiry)
	}
	s.wakeSendRoom(n)
}

// releaseDatagramFlow forgets a flow that holds nothing. Under light load
// each datagram starts a flow, so one is kept for the next.
func (d *dgramState) releaseDatagramFlow(f *datagramFlow) {
	if len(f.queue) == 0 && f.nativeCount == 0 && d.flows[f.stream] == f {
		delete(d.flows, f.stream)
		checking := f.checking
		*f = datagramFlow{}
		f.checking = checking
		d.idleFlow = f
	}
}

// datagramCoDel runs CoDel on f's head as it leaves. Its sojourn starts
// when it entered the queue and excludes the time the shaping engine held
// it on purpose.
func (s *Session) datagramCoDel(f *datagramFlow) bool {
	o := &f.queue[0]
	if !f.codel.drop(o.at.Add(f.waited(o, s.now)), s.now, s.cfg.DgramTarget, len(f.queue) == 1) {
		return false
	}
	s.dropDatagram(f, DatagramDropCoDel)
	return true
}

func (d *dgramState) armDatagramExpiry(node *Deadline[datagramExpiry], owner datagramExpiry, at Time) {
	if at != Never && (node.index == 0 || at < node.at) {
		node.Value = owner
		d.expiry.Set(node, at)
	}
}

func (s *Session) expireDatagramSends(now Time) {
	d := s.dg
	if d == nil {
		return
	}
	for timer := d.expiry.PopDue(now); timer != nil; timer = d.expiry.PopDue(now) {
		if f := timer.Value.flow; f != nil {
			// Lifetimes usually end in queue order.
			for len(f.queue) != 0 && f.queue[0].deadline <= now {
				s.dropDatagram(f, DatagramDropDeadline)
			}
			if f.waits().deadline <= now {
				s.dropDatagrams(f, func(o *outDgram) (DatagramDropReason, bool) {
					return DatagramDropDeadline, o.deadline <= now
				})
			}
			d.expiry.Set(&f.expiry, f.waits().deadline)
		} else if p := timer.Value.pipe; p != nil {
			s.expireDatagramCopies(p, now)
		} else if s.conn.rx.pressure {
			s.trimDatagramState()
		}
	}
}
