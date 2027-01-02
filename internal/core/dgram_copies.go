package core

import (
	"cmp"
	"slices"

	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

type datagramCopy struct {
	handoff                                        *Handoff
	source                                         *Pipe
	st                                             *Stream
	data                                           dgramView
	deadline                                       Time
	delay                                          datagramDelay
	at                                             Time // when it was queued (DgramTarget)
	sequence                                       uint64
	originRevision, targetRevision                 uint64
	payload                                        int
	independent                                    bool
	adaptive, urgent, originChannel, targetChannel bool
	carrier                                        uint8
}

// commitDatagram consumes a sequence only after handing the original to a
// record or channel. Additional copies share the same immutable bytes.
func (s *Session) commitDatagram(p *Pipe, o *outDgram, data dgramView, channel bool) {
	if !s.feat.Family {
		return
	}
	if o.opts.Carrier == datagramRecordOnly { // its copies were planned at the first dispatch
		seq, _ := varint.ConsumeVarint(data.head)
		s.datagramDispatch(p, false, seq)
		return
	}
	seq := s.dg.nextSequence
	if !channel {
		s.datagramDispatch(p, false, seq)
	}
	s.datagramDispatched()
	multipath := s.mp != nil && p.mp != nil
	if multipath {
		s.replicaBytes(uint64(o.n), false)
	}
	if _, unacked := s.datagramOpening(o.st); unacked || o.egress.Guarded() {
		return
	}
	extras := 0
	adaptive, urgent := o.opts.Copy == DatagramAdaptive, false
	switch o.opts.Copy {
	case DatagramSingle:
		return
	case DatagramDuplicate:
		extras = o.opts.Copies - 1
	case DatagramAdaptive:
		urgent = o.opts.Urgent || !o.opts.HasUrgent && o.st != nil && o.st.urgency <= 2
		extras = 1
	}
	if limit := s.cfg.DatagramCopyLimit; limit > 0 {
		extras = min(extras, limit-1)
	}
	if extras <= 0 {
		return
	}
	if !multipath {
		// An explicit Duplicate has no second path to take its copies.
		if !adaptive {
			s.stats.DatagramCopyPathDropped += uint64(extras)
		}
		return
	}
	tier, _ := p.mp.effPrio()
	next := s.replicaTier(tier)
	// Bound temporary selection by the number of admitted attachments.
	var first [4]*Pipe
	targets := first[:0]
	independent := o.opts.Independent || adaptive
	for len(targets) < extras {
		// Copies share the session's send bounds with the originals and
		// the native submissions; a copy that does not fit is not made and
		// never evicts an original. The replica allowance limits only the
		// copies an Adaptive packet decides on. Degradation counts the
		// requested copies not made. A nonurgent Adaptive packet is not
		// evaluated without budget, so it requested nothing.
		// The original is still queued until the caller removes it. A
		// native one is also charged as a submission and so counts once;
		// a written record one is no longer held and counts not at all.
		if s.datagramSendSlots() < 0 || s.datagramSendRoom() < 0 ||
			adaptive && uint64(max(o.n, 1)) > s.replicaRoom() {
			if !adaptive || urgent {
				s.stats.DatagramCopyBudgetDropped += uint64(extras - len(targets))
			}
			break
		}
		var best datagramPath
		var paths [8]datagramPath
		candidates := paths[:0]
		fate := false // a pipe was passed over only for its fate evidence
		base := s.owdBase()
		for _, q := range s.pipes {
			if !s.replicaEligible(p, q, next, false) {
				continue
			}
			skip, shared := false, independent && !independentCarriers(p, q)
			for _, selected := range targets {
				if q == selected {
					skip = true
					break
				}
				shared = shared || independent && !independentCarriers(q, selected)
			}
			if skip {
				continue
			}
			if shared {
				fate = true
				continue
			}
			path, ok := s.datagramPlacement(q, nil, data.len(), o.opts.Carrier, o.deadline, true, base)
			if !ok && path.pipe != nil && !path.channel {
				// The current batch owns the writer, but an accepting carrier
				// can take the queued copy after that batch completes.
				lane := q.out.lanes[0]
				ok = lane.writing && !lane.notWritable && !s.limHeld(q)
			}
			if !ok || path.late {
				continue
			}
			if adaptive && !urgent {
				candidates = append(candidates, path)
			} else if best.pipe == nil || path.eta < best.eta {
				best = path
			}
		}
		if adaptive && !urgent && len(candidates) == 0 {
			p.clearDatagramOriginPairs(channel)
		}
		if len(candidates) > 1 {
			slices.SortStableFunc(candidates, func(a, b datagramPath) int { return cmp.Compare(a.eta, b.eta) })
		}
		for _, path := range candidates {
			if s.adaptiveDatagramPair(p, path.pipe, channel, path.channel) {
				best = path
				break
			}
		}
		if best.pipe == nil {
			switch {
			case adaptive && !urgent:
				// No qualifying impairment: no copy was requested.
			case fate:
				s.stats.DatagramCopyIndependenceDropped += uint64(extras - len(targets))
			default:
				s.stats.DatagramCopyPathDropped += uint64(extras - len(targets))
			}
			break
		}
		target := best.pipe
		targets = append(targets, target)
		replica := datagramCopy{
			data: data, handoff: o.handoff.hold(), source: p, st: o.st, at: s.now, deadline: o.deadline, sequence: seq,
			payload: o.n, independent: independent, carrier: o.opts.Carrier, adaptive: adaptive, urgent: urgent,
			originChannel: channel, targetChannel: best.channel,
		}
		if adaptive {
			replica.originRevision = p.datagramRevision(channel)
			replica.targetRevision = target.datagramRevision(best.channel)
		}
		data.ref()
		target.datagramCopies.push(replica)
		if target.datagramCopies.n == 1 && target.sh != nil && target.sh.delayActive {
			target.sh.refreshRecordCopyDelay()
		}
		s.dg.copyCount++
		s.dg.copyBytes += o.n
		if o.deadline != Never {
			if target.datagramCopyExpiry == nil {
				target.datagramCopyExpiry = new(Deadline[datagramExpiry])
			}
			s.dg.armDatagramExpiry(target.datagramCopyExpiry, datagramExpiry{pipe: target}, o.deadline)
		}
		s.wakeDatagramCopy(target)
	}
}

func (s *Session) removeDatagramCopy(p *Pipe) {
	d := s.dg
	queued := *p.datagramCopies.at(0)
	wasNative := s.datagramCopyDue(p, true)
	if p.sh != nil {
		p.sh.settleRecordCopyDelay()
	}
	if ps := p.sh; ps != nil && ps.native.replica {
		r := shaping.ReasonCancelled
		if queued.deadline <= s.now {
			r = shaping.ReasonApplicationExpired
		}
		ps.cancelNative(r)
	}
	d.copyCount--
	d.copyBytes -= queued.payload
	s.wakeSendRoom(1)
	queued.data.unref()
	queued.handoff.datagramDone(false)
	p.datagramCopies.remove(0)
	if p.sh != nil && p.sh.delayActive {
		p.sh.refreshRecordCopyDelay()
	}
	if timer := p.datagramCopyExpiry; timer != nil && p.datagramCopies.n == 0 {
		d.expiry.Cancel(timer)
	}
	if p.datagramCopies.n > 0 && s.datagramCopyDue(p, !wasNative) {
		s.wakeDatagramCopy(p)
	}
}

// evictDatagramCopy gives up the oldest waiting copy for an original. It
// returns false when none waits.
func (s *Session) evictDatagramCopy() bool {
	var from *Pipe
	if s.dg.copyCount != 0 {
		for _, p := range s.pipes {
			if p.datagramCopies.n != 0 && (from == nil || p.datagramCopies.at(0).sequence < from.datagramCopies.at(0).sequence) {
				from = p
			}
		}
	}
	if from == nil {
		return false
	}
	s.removeDatagramCopy(from)
	s.stats.DatagramCopyBudgetDropped++
	return true
}

// evictCopiesFor gives up waiting copies until a group that sendFits
// accepted has its room.
func (s *Session) evictCopiesFor(entries, payload int) {
	for s.datagramSendSlots() < entries || s.datagramSendRoom() < payload+entries*sendEntryCost {
		if !s.evictDatagramCopy() {
			return
		}
	}
}

// expireDatagramCopies takes out p's expired copies in one pass.
func (s *Session) expireDatagramCopies(p *Pipe, now Time) {
	d := s.dg
	for p.datagramCopies.n != 0 && p.datagramCopies.at(0).deadline <= now {
		// The head can have a shaping plan.
		s.removeDatagramCopy(p)
		s.stats.DatagramCopyPathDropped++
	}
	dropped := p.datagramCopies.filter(func(_ int, c *datagramCopy) bool {
		if c.deadline > now {
			return true
		}
		d.copyCount--
		d.copyBytes -= c.payload
		c.data.unref()
		c.handoff.datagramDone(false)
		return false
	})
	if dropped != 0 {
		s.stats.DatagramCopyPathDropped += uint64(dropped)
		s.wakeSendRoom(dropped)
	}
	s.refreshDatagramCopyExpiry(p)
}

func (s *Session) dropDatagramCopies(p *Pipe) {
	count := p.datagramCopies.n
	if count == 0 {
		return
	}
	d := s.dg
	if p.sh != nil {
		p.sh.settleRecordCopyDelay()
	}
	for i := range count {
		replica := p.datagramCopies.at(i)
		d.copyBytes -= replica.payload
		replica.data.unref()
		replica.handoff.datagramDone(false)
	}
	if ps := p.sh; ps != nil && ps.native.replica {
		ps.cancelNative(shaping.ReasonCancelled)
	}
	p.datagramCopies = fifo[datagramCopy]{}
	d.copyCount -= count
	s.wakeSendRoom(count)
	s.stats.DatagramCopyPathDropped += uint64(count)
	if p.datagramCopyExpiry != nil {
		d.expiry.Cancel(p.datagramCopyExpiry)
	}
}

func (s *Session) refreshDatagramCopyExpiry(p *Pipe) {
	at := Never
	for i := range p.datagramCopies.n {
		at = min(at, p.datagramCopies.at(i).deadline)
	}
	s.dg.expiry.Set(p.datagramCopyExpiry, at)
}

func (s *Session) datagramCopyDue(p *Pipe, channel bool) bool {
	if p == nil || p.datagramCopies.n == 0 || !maySend(p, false) {
		return false
	}
	c := p.datagramCopies.at(0)
	path, writable := s.datagramPlacement(p, p, c.data.len(), c.carrier, c.deadline, true, s.owdBase())
	if path.pipe == nil || c.deadline <= s.now {
		return true
	}
	late := path.late && (p.sh == nil || !p.sh.native.replica)
	return writable && (late || path.channel == channel)
}

func (s *Session) wakeDatagramCopy(p *Pipe) {
	if s.datagramCopyDue(p, true) {
		s.wake(p.chSig)
	} else if s.datagramCopyDue(p, false) {
		s.wakePipe(p)
	}
}

// copyCoDel runs CoDel on the head of a copy queue as it leaves, so that a
// slow path does not build up copies too late to help. A head that shaping
// already selected stays.
func (s *Session) copyCoDel(p *Pipe, c *datagramCopy) bool {
	if p.sh != nil && (p.sh.native.replica || p.sh.delayCopy) {
		return false
	}
	return p.datagramCopyCoDel.drop(c.at.Add(c.delay.spent), s.now, s.cfg.DgramTarget, p.datagramCopies.n == 1)
}

// useDatagramCopy resolves the target and, for an Adaptive copy, the
// replica allowance again at the actual write opportunity. Refused copies
// are never reinjected.
func (s *Session) useDatagramCopy(p *Pipe, channel bool) *datagramCopy {
	for s.datagramCopyDue(p, channel) {
		c := p.datagramCopies.at(0)
		tier, _ := c.source.mp.effPrio()
		path, ok := s.datagramPlacement(p, p, c.data.len(), c.carrier, c.deadline, true, s.owdBase())
		switch {
		case c.adaptive && uint64(max(c.payload, 1)) > s.replicaRoom():
			s.stats.DatagramCopyBudgetDropped++
		case c.deadline <= s.now || path.late && (p.sh == nil || !p.sh.native.replica) ||
			!ok || !s.replicaEligible(c.source, p, s.replicaTier(tier), false) ||
			c.adaptive && channel != c.targetChannel:
			s.stats.DatagramCopyPathDropped++
		case c.independent && !independentCarriers(c.source, p):
			s.stats.DatagramCopyIndependenceDropped++
		case c.adaptive && !s.allowAdaptiveCopy(c, p, channel):
			s.stats.DatagramCopyPathDropped++
		case s.copyCoDel(p, c):
			s.stats.DatagramCopyPathDropped++
		default:
			return c
		}
		s.removeDatagramCopy(p)
	}
	return nil
}

// allowAdaptiveCopy is the dispatch check of a planned Adaptive copy. It
// only reads: the copy goes out when both evidence revisions bound at
// planning are unchanged and the pair still qualifies under the stored
// latch; no latch is entered, extended or cleared here.
func (s *Session) allowAdaptiveCopy(c *datagramCopy, target *Pipe, channel bool) bool {
	if c.source.datagramRevision(c.originChannel) != c.originRevision || target.datagramRevision(channel) != c.targetRevision {
		return false
	}
	if c.urgent {
		return true
	}
	_, ok := s.datagramPairNow(c.source, target, c.originChannel, channel, false)
	return ok
}

func (s *Session) countDatagramCopy(p *Pipe, channel bool) {
	c := p.datagramCopies.at(0)
	if c.adaptive {
		s.replicaBytes(uint64(max(c.payload, 1)), true)
	}
	if !channel {
		s.datagramDispatch(p, false, c.sequence)
		s.stats.DatagramCopiesSent++
		s.stats.DatagramCopyBytes += uint64(c.payload)
		p.datagramBytesSent += uint64(c.payload)
	}
	s.removeDatagramCopy(p)
}
