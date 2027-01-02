package core

// datagramReady holds the Flow heads registered on one consumer, by urgency
// and turn.
type datagramReady struct {
	mask   uint8
	queues [8]DeadlineQueue[*datagramFlow]
}

// flowLinks are a Flow's places in the session's indexes.
type flowLinks struct {
	ready    *datagramReady
	turn     Deadline[*datagramFlow] // its instant is the last turn taken, kept while unlisted
	oldest   Deadline[evictSource]   // by the head's admission
	active   int                     // one plus the index in dgramState.active
	awaits   int                     // one plus the index in dgramState.waiting
	level    uint8                   // the urgency it is listed under
	checking bool                    // listed in dgramState.check
}

func (r *datagramReady) add(f *datagramFlow, urgency uint8) {
	f.ready, f.level, f.turn.Value = r, urgency, f
	r.queues[urgency].Set(&f.turn, f.turn.at)
	r.mask |= 1 << urgency
}

func (r *datagramReady) remove(f *datagramFlow) {
	q := &r.queues[f.level]
	q.Cancel(&f.turn)
	if q.Peek() == nil {
		r.mask &^= 1 << f.level
	}
	f.ready = nil
}

// takeTurn puts f behind its peers, on whichever consumers they are listed.
// The turn is the only record of the rotation, so routes can change in any
// order.
func (d *dgramState) takeTurn(f *datagramFlow) {
	d.turns++
	if f.ready != nil {
		f.ready.queues[f.level].Set(&f.turn, d.turns)
	} else {
		f.turn.at = d.turns
	}
}

// listFlow registers f's head with the consumer of its route.
func (s *Session) listFlow(f *datagramFlow) {
	if f.ready != nil {
		f.ready.remove(f)
	}
	if p := f.route.pipe; p != nil {
		r := &p.datagramReady[b2i(f.route.channel)]
		if *r == nil {
			*r = new(datagramReady)
		}
		(*r).add(f, s.datagramUrgency(f.stream))
	}
}

// datagramPriority follows a change of st's urgency.
func (s *Session) datagramPriority(st *Stream) {
	if s.dg != nil {
		if f := s.dg.flows[st]; f != nil && f.ready != nil && f.level != st.urgency {
			s.listFlow(f)
		}
	}
}

func (d *dgramState) activate(f *datagramFlow) {
	d.active = append(d.active, f)
	f.active = len(d.active)
	d.takeTurn(f)
	f.oldest.Value = evictSource{flow: f}
	d.oldest.Set(&f.oldest, Time(f.queue[0].admission))
}

// deactivate retires a flow whose queue emptied.
func (d *dgramState) deactivate(f *datagramFlow) {
	if f.active != 0 {
		last := d.active[len(d.active)-1]
		d.active[f.active-1], last.active = last, f.active
		d.active[len(d.active)-1] = nil
		d.active, f.active = d.active[:len(d.active)-1], 0
	}
	d.oldest.Cancel(&f.oldest)
	d.await(f, false)
	d.releaseDatagramFlow(f)
}

// await lists a Flow whose route can change with the writer's progress
// alone.
func (d *dgramState) await(f *datagramFlow, waiting bool) {
	switch {
	case waiting && f.awaits == 0:
		d.waiting = append(d.waiting, f)
		f.awaits = len(d.waiting)
	case !waiting && f.awaits != 0:
		last := d.waiting[len(d.waiting)-1]
		d.waiting[f.awaits-1], last.awaits = last, f.awaits
		d.waiting[len(d.waiting)-1] = nil
		d.waiting, f.awaits = d.waiting[:len(d.waiting)-1], 0
	}
}

// checkHead has the next prune examine f's head. A new head, a new route
// and a cancelled stream are what can make it undeliverable. Lifetimes
// have their timers.
func (d *dgramState) checkHead(f *datagramFlow) {
	if !f.checking {
		f.checking = true
		d.check = append(d.check, f)
	}
}

// pruneDatagramHeads drops the heads that can never leave.
func (s *Session) pruneDatagramHeads() {
	d := s.dg
	if d == nil {
		return
	}
	if d.expiry.Next() <= s.now {
		s.expireDatagramSends(s.now)
	}
	if s.datagramExhausted() {
		for _, f := range d.active {
			d.checkHead(f)
		}
	}
	keep := 0
	for i := 0; i < len(d.check); i++ { // a drop lists the next head
		f := d.check[i]
		f.checking = false
		if len(f.queue) == 0 {
			continue
		}
		if reason, dead := s.deadHead(f); dead {
			s.dropDatagram(f, reason)
		} else if f.queue[0].egress.Guarded() {
			// The state of its path is not reported to the flow.
			f.checking = true
			d.check[keep] = f
			keep++
		}
	}
	clear(d.check[keep:])
	d.check = shrinkSlice(d.check[:keep])
}

func (s *Session) deadHead(f *datagramFlow) (DatagramDropReason, bool) {
	o := &f.queue[0]
	if o.deadline <= s.now || f.route.late {
		return DatagramDropDeadline, true
	}
	if g := o.egress; g.Guarded() && g.pathMax(s, o.st, s.datagramDataLen(o)-o.n) < o.n {
		return DatagramDropNoEligiblePath, true
	}
	_, dead := o.ready()
	switch {
	case dead:
		return DatagramDropFlowClosed, true
	case !s.Established() || o.st != nil && !o.st.idSet:
		// The provisional header is still reserved at its maximum width.
	case s.datagramExhausted() && o.opts.Carrier != datagramRecordOnly:
		return DatagramDropSequenceExhausted, true
	case uint64(1+s.datagramDataLen(o)) > s.peerMaxDgram:
		return DatagramDropTooLarge, true
	case (f.route.pipe == nil || f.pass != 0) && !o.egress.Guarded():
		if m, reason := s.datagramDataNow(o.opts.Carrier); s.datagramDataLen(o) > m {
			return reason, true
		}
	}
	return "", false
}

// nextDatagram arbitrates between eligible Flow heads by urgency. Peers at
// the same level take turns.
func (s *Session) nextDatagram(p *Pipe, channel bool, urgency uint8) *datagramFlow {
	d := s.dg
	if d == nil || d.sendCount == 0 || !s.Established() || s.state >= StateClosing {
		return nil
	}
	r := p.datagramReady[b2i(channel)]
	if r == nil {
		return nil
	}
	for level := uint8(0); level <= min(urgency, 7); level++ {
		if r.mask&(1<<level) != 0 {
			if f := s.firstTurn(*r.queues[level].entries, 0, nil, p, channel); f != nil {
				return f
			}
		}
	}
	return nil
}

// firstTurn returns the flow with the earliest turn whose head may leave on
// p, among those below entry i of the heap q and best. It looks behind a
// flow only while that one is held up.
func (s *Session) firstTurn(q deadlineHeap[*datagramFlow], i int, best *datagramFlow, p *Pipe, channel bool) *datagramFlow {
	if i >= len(q) || best != nil && q[i].at >= best.turn.at {
		return best
	}
	if f := q[i].Value; s.datagramMayLeave(f, p, channel) {
		return f
	}
	best = s.firstTurn(q, 2*i+1, best, p, channel)
	return s.firstTurn(q, 2*i+2, best, p, channel)
}

func (s *Session) datagramMayLeave(f *datagramFlow, p *Pipe, channel bool) bool {
	o := &f.queue[0]
	if o.egress.Guarded() {
		if path := s.guardedDatagramPath(o, p, true); path.pipe != p || path.channel != channel {
			return false
		}
	}
	return o.reserved == nil || o.reserved.p != p || !channel
}

// evictSource is a queue whose oldest entry can make room for another: a
// Flow, or the capsules of a packet stream.
type evictSource struct {
	flow     *datagramFlow
	capsules *packetQueue
}

// evictOldest drops the session's oldest evictable datagram or capsule. A
// departure leaves the key of its queue behind, which only grows, so the
// first key that proves current belongs to the oldest entry.
func (s *Session) evictOldest() bool {
	d := s.dg
	for e := d.oldest.Peek(); e != nil; e = d.oldest.Peek() {
		var admission uint64
		var st *Stream
		if f := e.Value.flow; f != nil {
			admission, st = f.queue[0].admission, f.stream
		} else {
			pq := e.Value.capsules
			i := pq.evictable()
			if i < 0 {
				d.oldest.Cancel(e)
				continue
			}
			admission, st = pq.q.at(i).admission, pq.st
		}
		if Time(admission) == e.at {
			return s.evictStreamOldest(st)
		}
		d.oldest.Set(e, Time(admission))
	}
	return false
}
