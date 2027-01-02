package core

import (
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// pingState is QX_PING: at most one request outstanding, one
// response owed.
type pingState struct {
	waiters      []*Signal
	next         uint64 // next request sequence number
	outstanding  uint64 // seq+1 of the outstanding request, 0 = none
	sentAt       Time   // when it was produced
	late         uint64 // seq+1 of the oldest request that timed out unanswered
	lateAt       Time   // when that was produced
	expires      Time   // stops being outstanding then
	oweSeq       uint64 // the largest unanswered request
	reqSeen      uint64 // largest request seq + 1 received
	respSeen     uint64 // largest response seq + 1 received
	maxSent      uint64 // largest request seq + 1 sent
	completed    uint64 // responses received (tickets)
	lastRTT      Duration
	lastRTTAt    Time   // when lastRTT was measured
	fence        uint64 // seq+1 that completes the GOAWAY fence
	pipe         uint64 // pipe that carried the outstanding request
	keepPipe     uint64
	nextTry      Time // blocked by the plain QMux sliding window, or zero
	keepRequest  bool // next request is this idle period's first keep-alive
	keepSent     bool // still eligible for one retry on another path
	want         bool // a request should be sent
	requestFirst bool // the first record of an endpoint without a carrier RTT
	owe          bool // a response is owed
}

func (p *pingState) wants() bool { return p.owe || p.want && p.outstanding == 0 || p.requestFirst }

func (p *pingState) wakeAll(s *Session) {
	for _, w := range p.waiters {
		s.wake(w)
	}
	p.waiters = nil
}

// Ping asks for a QX_PING request, or joins the outstanding one. It returns
// a ticket: the ping completes once PingDone(ticket) is true.
func (s *Session) Ping(sig *Signal) (uint64, error) {
	if s.err != nil {
		return 0, s.err
	}
	if s.ping.outstanding == 0 {
		s.ping.want = true
		s.wakeAllWriters()
	}
	if sig != nil {
		s.ping.waiters = append(s.ping.waiters, sig)
	}
	return s.ping.completed + 1, nil
}

// PingDone reports whether the ticket completed, with the measured RTT.
func (s *Session) PingDone(ticket uint64) (bool, Duration, error) {
	if s.ping.completed >= ticket {
		return true, s.ping.lastRTT, nil
	}
	if s.err != nil {
		return false, 0, s.err
	}
	return false, 0, nil
}

// CancelPingWait removes sig.
func (s *Session) CancelPingWait(sig *Signal) { s.ping.waiters = removeSig(s.ping.waiters, sig) }

// writePing writes an owed response and a wanted request.
func (s *Session) writePing(w *recWriter) {
	s.writePingResponse(w)
	s.writePingRequest(w)
}

// writePingResponse answers the largest pending request.
func (s *Session) writePingResponse(w *recWriter) {
	p := &s.ping
	if p.owe {
		seq := p.oweSeq
		n := 8 + varint.SizeVarint(seq)
		if !w.frame(n, true, func(b []byte) []byte { return wire.AppendPing(b, true, seq) }) {
			return
		}
		p.owe = false
		w.onlyPing = false
		w.activity = true
	}
}

// writePingRequest sends a wanted request when none is outstanding.
func (s *Session) writePingRequest(w *recWriter) {
	p := &s.ping
	if (p.want || p.requestFirst) && p.outstanding == 0 {
		if !s.peerZmux && !s.noEffect.available(s.now) {
			p.nextTry = s.noEffect.times[s.noEffect.next].Add(Second)
			return
		}
		p.nextTry = 0
		seq := p.next
		n := 8 + varint.SizeVarint(seq)
		if !w.frame(n, true, func(b []byte) []byte { return wire.AppendPing(b, false, seq) }) {
			return
		}
		p.next++
		p.pipe = w.b.Pipe
		if p.keepRequest {
			p.keepRequest, p.keepSent, p.keepPipe = false, true, p.pipe
		}
		p.outstanding = seq + 1
		p.maxSent = seq + 1
		p.sentAt = s.now
		p.expires = s.now.Add(maxD(Second, MulD(s.srtt(), 3)))
		p.want, p.requestFirst = false, false
		w.activity = true
		s.recordNoEffect()
	}
}

// onPing processes QX_PING.
func (s *Session) onPing(f *wire.Frame) *wire.Error {
	p := &s.ping
	if !f.Response {
		if f.Value+1 <= p.reqSeen {
			if !s.feat.Multipath {
				return wire.NewError(wire.ProtocolViolation, "QX_PING request not increasing", "value", f.Value)
			}
			return nil // outdated: ignored, never chargeable
		}
		p.reqSeen = f.Value + 1
		if p.owe {
			s.charge()
		}
		p.owe, p.oweSeq = true, f.Value
		s.wakeAllWriters()
		return nil
	}
	if f.Value+1 > p.maxSent {
		return wire.NewError(wire.ProtocolViolation, "QX_PING response above the largest request", "value", f.Value)
	}
	if f.Value+1 <= p.respSeen {
		if !s.feat.Multipath {
			s.charge()
		}
		return nil
	}
	p.respSeen = f.Value + 1
	if now := p.outstanding != 0 && f.Value+1 >= p.outstanding; now || p.late != 0 && f.Value+1 == p.late {
		at := p.lateAt
		if now {
			at = p.sentAt
			p.outstanding = 0
		}
		rtt := s.now.Sub(at)
		p.lastRTT, p.lastRTTAt = rtt, s.now
		p.completed++
		s.tunePingSample(rtt)
		s.pacePing(rtt)
		s.pingAnswered(rtt)
		p.wakeAll(s)
		if p.fence != 0 && f.Value+1 >= p.fence {
			s.fenceDone()
		}
	}
	if f.Value+1 >= p.late {
		p.late = 0
	}
	return nil
}

// retryKeepAlive keeps the original idle deadline. A timeout can
// precede suspicion, so remember the path even after pingExpired.
func (s *Session) retryKeepAlive() {
	p := &s.ping
	if !p.keepSent || s.state == StateSuspended || s.isClosing() {
		return
	}
	if old := s.pipe(p.keepPipe); old != nil && old.mp.out != OutSuspect && old.mp.out != OutFailed {
		return
	}
	next, _ := s.primary()
	// Do not spend the single retry on another silent path before
	// its probe returns. A later Join may be the first usable route.
	if next == nil || next.id == p.keepPipe || !next.effectiveOut() {
		return
	}
	p.keepSent = false
	if p.outstanding != 0 && p.pipe == p.keepPipe {
		s.pingExpired()
	}
	p.want = true
	s.wakeAllWriters()
}

// pingTimedOut lets another request out. The answer can still come, and
// measures the round trip then.
func (s *Session) pingTimedOut() {
	p := &s.ping
	if p.late == 0 {
		p.late, p.lateAt = p.outstanding, p.sentAt
	}
	s.pingExpired()
}

// pingExpired handles an outstanding request that has no answer to wait for.
func (s *Session) pingExpired() {
	p := &s.ping
	p.outstanding = 0
	if len(p.waiters) > 0 || p.fence != 0 {
		p.want = true
		if p.fence != 0 {
			p.fence = p.next + 1
		}
		s.wakeAllWriters()
	}
}

// ---- no-effect budget ----

const (
	budgetCap    = 4096
	budgetRefill = 32
)

type budget struct {
	tokens int64
	last   Time
}

// charge subtracts one token for a chargeable frame.
func (s *Session) charge() { s.chargeN(1) }

// chargeN subtracts n tokens for work a peer frame costs n frames' worth.
func (s *Session) chargeN(n int64) {
	b := &s.budget
	el := s.now.Sub(b.last)
	if el >= Second/budgetRefill {
		add := el / (Second / budgetRefill)
		b.tokens = min(budgetCap, b.tokens+add)
		b.last = b.last.Add(add * (Second / budgetRefill))
		if b.tokens == budgetCap {
			b.last = s.now
		}
	}
	b.tokens -= n
	if b.tokens < 0 {
		s.failLocal(wire.NewError(wire.ExcessiveLoad, "no-effect budget exhausted"))
	}
}

// BudgetTokens returns the current tokens (statistic); 0 once exhausted.
func (s *Session) BudgetTokens() uint64 { return uint64(max(s.budget.tokens, 0)) }
