package core

import (
	"fmt"
	"maps"
	"math"
	"math/bits"
	"slices"
)

// PipeIDs returns the IDs of the session's attachments.
func (s *Session) PipeIDs(dst []uint64) []uint64 {
	for _, p := range s.pipes {
		if p.known() {
			dst = append(dst, p.id)
		}
	}
	return dst
}

// known reports whether the host still sees the attachment.
func (p *Pipe) known() bool { return p.mp == nil || p.mp.peer != peerDiscarded }

// HasPipe reports whether the session has attachment id.
func (s *Session) HasPipe(id uint64) bool {
	p := s.pipe(id)
	return p != nil && p.known()
}

// sentPosition excludes the standalone record's ordering reservation.
// An ACK can race the writer's return, but cannot prove a write result.
func (s *Session) sentPosition(p *Pipe, l *outLane) uint64 {
	if p.id == 0 && l.lane == 0 && s.pendingParams != nil {
		return 0
	}
	return l.pos
}

// syncUnsent brings st's share of the session's unsent bytes up to date;
// it follows every change of what unsentPayload reads (the queue's end,
// the sent offset, the preamble, a reset) and the stream's end.
func (s *Session) syncUnsent(st *Stream) {
	s.syncCredit(st)
	sp := &st.snd
	cl := classOf(st)
	pre := st.unsent() - st.unsentPayload()
	if st.discarded || st.cancelled || s.state == StateClosed {
		cl = heldClass{}
		pre = 0
	}
	s.conn.preQueued += pre - uint64(sp.preQueued)
	sp.preQueued = uint16(pre)
	waiting := s.streamQueues != nil && len(s.roomWaiters) != 0
	if waiting && cl.held > max(sp.unsentC, uint64(smallHeld)) {
		if head, _ := s.roomOrder(); head != nil && head.st != st {
			head.bypassed = true
		}
	}
	if sp.big {
		s.conn.bigCount--
	} else {
		s.conn.smallHeld -= sp.unsentC
	}
	if cl.big {
		s.conn.bigCount++
	} else {
		s.conn.smallHeld += cl.held
	}
	if cl.held == 0 && sp.unsentC != 0 {
		s.scheduleJudgment()
	}
	recheck := cl.held < sp.unsentC
	endTurn := waiting && (!sp.wwait || cl.held > sp.unsentC)
	idle := s.unsent == 0
	s.unsent = s.unsent - sp.unsentC + cl.held
	sp.unsentC, sp.big = cl.held, cl.big
	if s.q.floorSet && idle && s.unsent != 0 {
		// Without a usable pipe no acknowledgement follows that would check it.
		s.checkCapacityFloor()
	}
	if endTurn {
		s.endRoomTurn(st)
	}
	if recheck && s.streamQueues != nil && (len(s.roomWaiters) != 0 || len(s.roomWatch) != 0) {
		s.wakeRoomWaiters()
	}
	if st.optional().pkt != nil {
		s.releaseWrittenCapsules(st.optional().pkt)
		s.packetDue(st.optional().pkt)
	}
}

// CheckWaiting recounts what waits in every stream and compares it with the
// running sums behind SessionGauges, for tests.
func (s *Session) CheckWaiting() error {
	var payload, blocked uint64
	var unopened [2]uint64
	add := func(streams []*Stream) {
		for _, st := range streams {
			w := s.waitShare(st)
			payload += w.unsent
			blocked += w.blocked
			if w.opening != 0 {
				unopened[w.opening-1] += w.unsent
			}
		}
	}
	add(slices.Collect(maps.Values(s.streams)))
	add(s.provisionalStreams())
	if c := &s.conn; payload != c.payload || blocked != c.streamBlocked || unopened != c.unopened {
		return fmt.Errorf("waiting %d, beyond stream windows %d, unopened %v; recounted %d, %d, %v",
			c.payload, c.streamBlocked, c.unopened, payload, blocked, unopened)
	}
	return nil
}

// RecvBufferedSum recomputes SessionGauges.BytesUnread from every
// stream, for tests that check the running sum.
func (s *Session) RecvBufferedSum() uint64 {
	var n uint64
	for _, st := range s.streams {
		n += st.rcv.buf.buffered()
	}
	return n
}

// waitShare is a sending part's share of the session's running totals of
// written payload that is not sent yet.
type waitShare struct {
	unsent  uint64
	blocked uint64 // of an opened stream: beyond its own window
	opening uint8  // the stream is not opened yet: its type index + 1
}

func (s *Session) waitShare(st *Stream) (w waitShare) {
	if n := st.unsentPayload(); n != 0 && !st.discarded && !st.cancelled && s.state != StateClosed {
		w.unsent = n
		if !st.idSet {
			w.opening = uint8(typeIndex(st.bidi)) + 1
		} else if sp := &st.snd; sp.sendEnd() > sp.maxData {
			w.blocked = min(n, sp.sendEnd()-sp.maxData)
		}
	}
	return w
}

// syncWaiting brings st's share up to date; it follows every change of its
// unsent payload, its window and its identifier.
func (s *Session) syncWaiting(st *Stream) {
	w := s.waitShare(st)
	old, c := &st.snd.waiting, &s.conn
	if w == *old {
		return
	}
	c.payload += w.unsent - old.unsent
	c.streamBlocked += w.blocked - old.blocked
	if old.opening != 0 {
		c.unopened[old.opening-1] -= old.unsent
	}
	if w.opening != 0 {
		c.unopened[w.opening-1] += w.unsent
	}
	*old = w
}

// unsentPayload is the written payload of st's sending part not yet sent.
func (st *Stream) unsentPayload() uint64 {
	if !st.hasS {
		return 0
	}
	sp := &st.snd
	from := max(sp.sent, sp.preLen, sp.q.base)
	if end := sp.sendEnd(); end > from {
		return end - from
	}
	return 0
}

// CountCreditWait counts an open that waits for stream-count credit.
func (s *Session) CountCreditWait() { s.stats.StreamCreditWaits++ }

func (st *Stream) receivedBytes() uint64 {
	r := &st.rcv
	return r.arrived.total() - r.arrived.covered(0, r.preSize)
}

// mulDivCeil is ceil(a x b / d) for d > 0 without overflowing the product;
// math.MaxUint64 when the quotient does not fit.
func mulDivCeil(a, b, d uint64) uint64 {
	hi, lo := bits.Mul64(a, b)
	lo, c := bits.Add64(lo, d-1, 0)
	hi += c
	if hi >= d {
		return math.MaxUint64
	}
	q, _ := bits.Div64(hi, lo, d)
	return q
}
