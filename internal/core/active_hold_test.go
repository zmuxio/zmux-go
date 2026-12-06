package core

import "testing"

// heldBootstrap runs a pair until the responder's held bootstrap reached
// its activation point (Activating), then closes the responder.
func heldBootstrap(t *testing.T) *cwSim {
	t.Helper()
	m := newCWSim(t, cwConfigs(), CarrierInfo{Framing: FramingRecords}, 5*Millisecond)
	m.end[1].HoldBootstrap()
	if !m.run(Second, m.end[1].BootstrapActiveDue) {
		t.Fatal("activation point not reached")
	}
	m.end[1].Close(0, nil)
	return m
}

// written reports the records of side i in flight to its peer.
func (m *cwSim) written(i int) (n int) {
	for k, l := range m.links {
		if k.from == i {
			n += len(l.q)
		}
	}
	return n
}

// Hold states: a close that became pending while the hook runs is kept,
// nothing is written, and Released writes it through the ordinary path.
func TestActivatingKeepsCloseUntilReleased(t *testing.T) {
	m := heldBootstrap(t)
	s := m.end[1]
	if m.run(200*Millisecond, func() bool { return m.written(1) != 0 || m.end[0].state >= StateClosing }) {
		t.Fatal("the held bootstrap wrote while the hook ran")
	}
	if !s.closeFr.pending {
		t.Fatal("the close was not kept")
	}
	if s.ReleaseActive(0) {
		t.Fatal("release of a closing session reported a live pipe")
	}
	if !m.run(200*Millisecond, func() bool { return m.closeSent(1) }) {
		t.Fatal("CONNECTION_CLOSE not written after Released")
	}
	if !m.run(200*Millisecond, func() bool { return m.end[0].state >= StateClosing }) {
		t.Fatal("the peer did not read the close")
	}
}

// A failed hook ends the session at once and writes no record,
// CONNECTION_CLOSE included, also when a close was pending.
func TestFailedHoldWritesNoClose(t *testing.T) {
	m := heldBootstrap(t)
	s := m.end[1]
	s.FailActive(0, "BeforeActive: refused")
	if s.state != StateClosed {
		t.Fatalf("state %v after a failed hook, want closed", s.state)
	}
	if m.run(200*Millisecond, func() bool { return m.written(1) != 0 || m.end[0].state >= StateClosing }) {
		t.Fatal("a record was written after the hook failed")
	}
}

// Entering Activating fails while a close is pending: the hook is not
// called and the close follows the parameters as in Presenting.
func TestActivatingRefusedWithPendingClose(t *testing.T) {
	m := newCWSim(t, cwConfigs(), CarrierInfo{Framing: FramingRecords}, 5*Millisecond)
	s := m.end[1]
	s.HoldBootstrap()
	if !m.run(Second, func() bool { return s.bootSetup && s.peerSeen }) {
		t.Fatal("activation point not reached")
	}
	s.closeFr.pending = true // a close became pending in the window
	if s.BootstrapActiveDue() {
		t.Fatal("Activating entered with a close pending")
	}
	if s.bootPhase != holdPresenting {
		t.Fatalf("phase %v, want Presenting", s.bootPhase)
	}
	s.closeFr.pending = false
	s.Close(0, nil)
	if s.BootstrapActiveDue() {
		t.Fatal("Activating entered by a closing session")
	}
	if !m.run(200*Millisecond, func() bool { return m.end[0].state >= StateClosing }) {
		t.Fatal("the close did not follow the parameters")
	}
}

// A close kept while the hook runs is bounded by the close linger: once
// the session is Closed, Released writes nothing.
func TestReleasedAfterClosedWritesNothing(t *testing.T) {
	m := heldBootstrap(t)
	s := m.end[1]
	if !m.run(10*Second, func() bool { return s.state == StateClosed }) {
		t.Fatal("the close linger did not end the session")
	}
	s.ReleaseActive(0)
	if m.run(200*Millisecond, func() bool { return m.written(1) != 0 || m.end[0].state >= StateClosing }) {
		t.Fatal("a closed session wrote after Released")
	}
}

// A held bootstrap whose parameters record never leaves (the peer does not
// read) is not established though the peer's parameters were processed
// (SPEC.md Section 6.1 step 3): the handshake timeout still ends it.
func TestPresentingUnwrittenParamsHandshakeTimeout(t *testing.T) {
	m := newCWSim(t, cwConfigs(), CarrierInfo{Framing: FramingRecords}, 5*Millisecond)
	s := m.end[1]
	s.HoldBootstrap()
	m.flush(0)
	m.now = m.now.Add(m.delay)
	s.SetNow(m.now)
	m.deliver(1)
	if !s.peerSeen || s.bootSetup {
		t.Fatalf("peerSeen %v bootSetup %v, want the peer's parameters only", s.peerSeen, s.bootSetup)
	}
	deadline := m.now.Add(s.cfg.HandshakeTimeout)
	next := s.NextTimeout()
	if next > deadline {
		t.Fatalf("no timer bounds the unwritten parameters (next %v, want <= %v)", next, deadline)
	}
	m.now = next
	s.HandleTimeout(m.now)
	if s.state != StateClosed || s.err == nil || s.err.Kind != CloseHandshakeTimeout {
		t.Fatalf("state %v err %v, want closed by the handshake timeout", s.state, s.err)
	}
}
