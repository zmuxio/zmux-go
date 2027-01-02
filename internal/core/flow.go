package core

import (
	"math"
	"math/bits"
)

// blockedLimit stores one plus the largest peer report. Zero means unseen,
// including before the first report of a zero limit. Wire limits fit in 62 bits.
type blockedLimit uint64

func (b *blockedLimit) repeated(limit uint64) bool {
	if uint64(*b) > limit {
		return true
	}
	*b = blockedLimit(limit + 1)
	return false
}

// connFlow is the session-level flow control.
type connFlow struct {
	preQueued uint64
	// Receiving.
	rx    recvMemory
	use   windowUse
	taken uint64 // read, as far as it counts for use
	// Sending.
	sendMax         uint64 // peer's MAX_DATA
	sent            uint64 // sum of the highest offsets sent
	blocked         uint64 // limit+1 at which DATA_BLOCKED was queued
	blockedReported uint64
	creditAt        Time // when credit last arrived while data waited for it
	creditHeld      int  // streams awaiting credit that may go on any pipe (holdCredit)
	// Written payload not sent yet (syncWaiting): all of it, the part beyond
	// the windows of its own streams, and that of streams not opened, by type.
	payload       uint64
	streamBlocked uint64
	unopened      [2]uint64
	// Send-buffer water-filling.
	leased    uint64
	smallHeld uint64 // bytes held by small directions
	bigCount  int    // directions that are not small
	win       uint64 // window W
	funded    uint64 // reserved window, including previously advertised credit
	growTo    uint64 // approved increase waiting for its physical backing
	growWait  *BudgetWait
	adv       uint64 // advertised limit L
	rel       uint64 // released credit (C = rel + win)
	recv      uint64 // sum over streams of max(highest, final)
	settled   uint64 // a consumed byte or one that can no longer occupy storage
	buffered  uint64 // unread buffered bytes
	turnWait  *BudgetWait
	held      uint64 // received at or above the cap, credit not released
	blockSeen blockedLimit
	peerBlock bool // DATA_BLOCKED at the current limit received
}

func (c *connFlow) initRecv(w uint64) {
	c.win, c.adv, c.funded = w, w, w
}

// sessionWindowCapFloor is the 96 MiB floor of the default cap.
const sessionWindowCapFloor = 96 << 20

// bufferCap is max(session window cap, S).
func (s *Session) bufferCap() uint64 {
	c := uint64(sessionWindowCapFloor)
	if s.cfg.ConnWindowCap > 0 {
		c = s.cfg.ConnWindowCap
	}
	l := &s.cfg.Local
	hiB, loB := bits.Mul64(s.rem[0].initial, l.MaxStreamDataBidiRem)
	hiU, loU := bits.Mul64(s.rem[1].initial, l.MaxStreamDataUni)
	if hiB|hiU|s.localRecvHigh != 0 {
		return math.MaxUint64
	}
	return max(c, satAdd(satAdd(loB, loU), s.localRecvLow))
}

// Keep the exact sum so a later close can undo even a saturated cap.
func (s *Session) localWindowChanged(st *Stream, old, next uint64) {
	if !st.local || !st.bidi || !st.idSet || !st.hasR || old == next {
		return
	}
	lo, borrow := bits.Sub64(s.localRecvLow, old, 0)
	lo, carry := bits.Add64(lo, next, 0)
	s.localRecvLow = lo
	s.localRecvHigh += carry - borrow
	s.receiveCapacityChanged()
}

func (s *Session) compactReceives(current *Buf) {
	s.conn.rx.compact(current)
}

// bufAdd accounts n bytes stored in a stream buffer and releases session
// credit for them below the cap. It is the only function that raises the
// buffered count.
func (s *Session) bufAdd(n uint64) {
	if n == 0 {
		return
	}
	c := &s.conn
	c.buffered += n
	c.held += n
	if c.buffered >= s.bufferCap() {
		s.tn.paused = true
	}
	s.releaseOnReceipt()
	s.connCreditChanged()
}

// bufSub accounts n buffered bytes consumed (read, discarded, released).
// It is the only function that lowers the buffered count.
func (s *Session) bufSub(n uint64) {
	if n == 0 {
		return
	}
	c := &s.conn
	if n > c.buffered {
		panic("zmux: buffered bytes below zero")
	}
	s.compactReceives(nil)
	c.buffered -= n
	c.settled += n
	// Held positions settle first. Each additional consumed byte had
	// already bought a replacement and returns that extra reservation.
	d := min(n, c.held)
	c.held -= d
	c.rel += d
	if n > d && s.cfg.receiveHold != 0 {
		s.shrinkReceive(n - d)
	}
	s.releaseOnReceipt()
	s.connCreditChanged()
}

// releaseOnReceipt buys replacement positions before earning credit.
// The funded amount above W is exactly buffered-held, so neither
// compaction nor a later limit change can revoke a mandatory update.
func (s *Session) releaseOnReceipt() {
	c := &s.conn
	c.turnWait.Cancel()
	c.turnWait = nil
	if c.held == 0 || s.state >= StateClosing {
		return
	}
	n := min(c.held, s.unpaidCapacity())
	if n == 0 {
		return
	}
	if s.cfg.receiveHold != 0 {
		n, c.turnWait = s.fundPositions(windowWait{rx: c.rx.account, initial: s.initConnWin}, n, true)
	}
	c.held -= n
	c.rel += n
}

// releaseUnbuffered releases session credit for bytes that are never
// buffered (discarded on arrival, a reset's gap).
func (s *Session) releaseUnbuffered(n uint64) {
	if n == 0 {
		return
	}
	s.conn.rel += n
	s.conn.settled += n
	s.connCreditChanged()
}

// Round fractional update thresholds up to whole bytes.
func updateThreshold(w uint64) uint64 {
	return min64((w+3)/4, max64((w+15)/16, 256<<10))
}

// creditDue decides whether a scope's released credit must be sent now.
// received is what the peer has sent there.
func creditDue(c, l, w, received uint64, blockedFrame bool) bool {
	if c <= l {
		return false
	}
	d := c - l
	if d >= updateThreshold(w) {
		return true
	}
	if received >= l || blockedFrame {
		return true
	}
	if l-received < w/4 && d >= min64(w/4, 32<<10) {
		return true
	}
	return false
}

// connCreditChanged queues MAX_DATA when due.
func (s *Session) connCreditChanged() {
	c := &s.conn
	s.reclaimReceiveWindow()
	if creditDue(s.nextReceiveCredit(), c.adv, c.win, c.recv, c.peerBlock) {
		s.pend.maxData = true
		s.wakeAllWriters()
	}
}

func (s *Session) nextReceiveCredit() uint64 {
	c := &s.conn
	v := c.rel + c.win
	if s.cfg.receiveHold != 0 {
		// A high offset does not settle an unfilled gap.
		v = min(v, c.settled+c.funded+(c.buffered-c.held))
	}
	return max64(v, c.adv)
}

func (r *recvPart) blockedAtLimit() bool { return r.blockSeen == blockedLimit(r.adv+1) }

// streamCreditChanged queues MAX_STREAM_DATA when due.
func (s *Session) streamCreditChanged(st *Stream) {
	r := &st.rcv
	if r.finKnown || r.stopped || r.reset {
		return
	}
	if creditDue(r.readOff+r.window, r.adv, r.window, r.highest, r.blockedAtLimit()) {
		s.queueCtl(st, ctlMaxStreamData)
	}
}

// queueCtl marks a pending control frame of st.
func (s *Session) queueCtl(st *Stream, bit uint8) {
	if st.discarded || st.cancelled {
		return
	}
	credit := st.inCtl && st.ctl&ctlMaxStreamData != 0
	st.ctl |= bit
	if st.ctlWaits() {
		return
	}
	if !st.inCtl {
		st.inCtl = true
		st.ctlNext, st.ctlPrev = nil, s.ctlTail
		if s.ctlTail == nil {
			s.ctlHead = st
		} else {
			s.ctlTail.ctlNext = st
		}
		s.ctlTail = st
	}
	if !credit && st.ctl&ctlMaxStreamData != 0 {
		s.creditStreams++
	}
	s.wakeAllWriters()
}

func (s *Session) clearCtl(st *Stream, bits uint8) {
	if st.inCtl && st.ctl&bits&ctlMaxStreamData != 0 {
		s.creditStreams--
	}
	st.ctl &^= bits
}

// A control frame may open the stream once all earlier identifiers of
// its type have appeared. Until then only its pending bits are needed.
func (st *Stream) ctlWaits() bool {
	return st.local && (!st.idSet || !st.sess.openingTurn(st))
}

// openedCtl queues control frames once their identifier can go out.
func (s *Session) openedCtl(st *Stream) {
	if st.ctl != 0 {
		s.queueCtl(st, 0)
	}
}
