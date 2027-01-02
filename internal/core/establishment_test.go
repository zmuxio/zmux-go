package core

import (
	"errors"
	"testing"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// The peer has the bytes of the first write. Its sender still owns the
// batch and can observe either success or a terminal error.
func pendingParameters(t *testing.T) (*cwSim, *Batch) {
	t.Helper()
	cfg := cwMPConfigs()
	for i := range cfg {
		cfg[i].Local.Has |= wire.HasResume
		cfg[i].Local.ResumeGrace = 10000
		cfg[i].Resume = 10 * Second
		cfg[i].KeepAlive = Second
		cfg[i].IdleTimeout = 3 * Second
		cfg[i].HandshakeTimeout = 10 * Second
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords, MinRTT: true}, Millisecond)
	s := m.end[1]
	b := GetBatch()
	if !s.PollTransmit(0, 0, b, DefaultBatch, m.now) {
		t.Fatal("no local parameters")
	}
	m.flush(0)
	m.now = m.now.Add(m.delay)
	m.deliver(1)
	for _, msg := range b.Messages() {
		receiveMessageTest(m.end[0], 0, 0, msg, m.now)
	}
	if !s.hasPeer() || s.Established() || !m.end[0].Established() {
		t.Fatalf("unexpected exchange %v / %v", s.exchange, m.end[0].exchange)
	}
	t.Cleanup(func() {
		if b.owner != nil {
			s.WriteDone(b, 0, errCWDead, m.now)
		}
		PutBatch(b)
		for _, end := range m.end {
			end.Discard()
		}
	})
	return m, b
}

func TestJoinWaitsForLocalParameters(t *testing.T) {
	m, b := pendingParameters(t)
	client, server := m.end[0], m.end[1]
	id, _, err := client.AddPipe(JoinOptions{In: m.info, Out: m.info, Dir: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, ready, err := client.JoinPrepare(id, NewSignal()); !ready || err != nil {
		t.Fatalf("JoinPrepare %v / %v", ready, err)
	}
	hello, _, err := client.JoinHello(id, m.info.Framing, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := join.ParseHelloExact(hello, join.Message)
	if err != nil {
		t.Fatal(err)
	}
	if pj, res := server.OpenHello(h, m.info.Framing, nil); pj != nil || res != JoinHold {
		t.Errorf("Join before the local write returned %v", res)
	}
	server.WriteDone(b, b.Len(), nil, m.now)
	if pj, res := server.OpenHello(h, m.info.Framing, nil); pj == nil || res != JoinAccepted {
		t.Errorf("Join after the local write returned %v", res)
	}
}

func TestEstablishingCannotSuspend(t *testing.T) {
	for _, loss := range []string{"eof", "read", "write", "physical"} {
		t.Run(loss, func(t *testing.T) {
			m, b := pendingParameters(t)
			s := m.end[1]
			switch loss {
			case "eof", "read":
				s.PipeEnded(0, 0, loss == "eof", false, errCWDead, nil, m.now)
				s.WriteDone(b, b.Len(), nil, m.now)
			case "write":
				s.WriteDone(b, 0, errCWDead, m.now)
			case "physical":
				s.WriteDone(b, b.Len(), errCWDead, m.now, &PhysicalFault{})
			}
			s.HandleTimeout(m.now.Add(2 * Second))
			if s.state != StateClosed || s.Established() || s.SessionStats().Suspensions != 0 ||
				s.err == nil || s.err.Kind != ClosePipesLost || !errors.Is(s.err.Cause, errCWDead) {
				t.Errorf("state %v, exchange %v, suspensions %d, error %v", s.state, s.exchange, s.SessionStats().Suspensions, s.err)
			}
		})
	}
}

func TestHandshakeInputBeforeVerdict(t *testing.T) {
	m := newCWSim(t, cwConfigs(), CarrierInfo{Framing: FramingRecords}, Millisecond)
	s := m.end[1]
	defer s.Discard()
	defer m.end[0].Discard()
	m.flush(1)
	m.flush(0)
	m.now = s.timers.handshake
	m.deliver(1)
	s.HandleTimeout(m.now)
	if !s.Established() {
		t.Fatalf("peer parameters lost to timer: %v", s.Err())
	}
}

func TestHandshakeDeadlineWinsCompletion(t *testing.T) {
	for _, last := range []string{"local", "offered", "restart", "read failure", "write failure", "timeout first"} {
		t.Run(last, func(t *testing.T) {
			var s *Session
			switch last {
			case "local":
				m, b := pendingParameters(t)
				s = m.end[1]
				s.WriteDone(b, b.Len(), nil, s.timers.handshake)
			case "read failure", "write failure", "timeout first":
				m, b := pendingParameters(t)
				s = m.end[1]
				at := s.timers.handshake
				switch last {
				case "read failure":
					s.PipeEnded(0, 0, false, false, errCWDead, nil, at)
				case "write failure":
					s.PipeWriteFailed(0, 0, errCWDead, nil, at)
				case "timeout first":
					s.HandleTimeout(at)
				}
				s.WriteDone(b, b.Len(), nil, at)
			case "restart":
				s = New(DefaultConfig(), Time(Second))
				s.AttachBootstrap(CarrierInfo{}, CarrierInfo{}, nil)
				if s.RestartEarly(CarrierInfo{}, nil, false, s.timers.handshake) {
					t.Fatal("restart at the original deadline")
				}
			case "offered":
				cfg := cwConfigs()
				s = New(cfg[1], Time(Second))
				n := s.ReserveParameters(CarrierInfo{}, nil, 100, nil)
				if e := s.processPeerParams(&cfg[0].Local); e != nil {
					t.Fatal(e)
				}
				s.SetNow(s.timers.handshake.Add(1))
				s.CompleteParameters(ParameterResult{Bytes: n})
			}
			defer s.Discard()
			if s.state != StateClosed || s.Established() || s.err == nil || s.err.Kind != CloseHandshakeTimeout || s.closeFr.pending {
				t.Fatalf("state %v, exchange %v, error %v, close pending %v", s.state, s.exchange, s.err, s.closeFr.pending)
			}
		})
	}
}

func TestActivityAndBindingStartAtCommit(t *testing.T) {
	m, b := pendingParameters(t)
	s := m.end[1]
	if s.SessionBinding() != nil || s.sessionTimeout() != Never || s.timers.keepHas {
		t.Errorf("before commit binding %x, deadline %v, keep %v", s.SessionBinding(), s.sessionTimeout(), s.timers.keepHas)
	}
	m.now = m.now.Add(4 * Second)
	s.HandleTimeout(m.now)
	if s.state != StateEstablishing || s.ping.want {
		t.Errorf("idle while establishing: %v, ping %v", s.err, s.ping.want)
	}
	s.WriteDone(b, b.Len(), nil, m.now)
	if !s.Established() || len(s.SessionBinding()) != 32 || s.timers.lastActivity != m.now || !s.timers.keepHas {
		t.Fatalf("after commit state %v, timers %+v", s.state, s.timers)
	}
}

func TestParameterCompletionConsumesReservation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		result  ParameterResult
		records uint64
		written bool
	}{
		{"success", ParameterResult{Bytes: 128}, 1, true},
		{"terminal error", ParameterResult{Bytes: 128, Err: errCWDead}, 1, false},
		{"partial", ParameterResult{PartialBytes: 4, Err: errCWDead}, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := New(DefaultConfig(), Time(Second))
			defer s.Discard()
			n := s.ReserveParameters(CarrierInfo{}, nil, 128, nil)
			s.CompleteParameters(tc.result)
			s.CompleteParameters(ParameterResult{Bytes: n})
			if got := s.SessionStats(); got.RecordsSent != tc.records || got.BytesSent != tc.result.Bytes+tc.result.PartialBytes || s.BootParamsWritten() != tc.written {
				t.Errorf("settled %d records, %d bytes, written %v", got.RecordsSent, got.BytesSent, s.BootParamsWritten())
			}
		})
	}
}

// The peer may acknowledge an entire held first flight before the writer
// reports its result. That ACK retires bytes but cannot activate a path.
func TestBootstrapFirstFlightAcknowledgedBeforeCommit(t *testing.T) {
	cfg := cwMPConfigs()
	cfg[0].HoldFirstFlight = true
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, Millisecond)
	c, peer := m.end[0], m.end[1]
	defer c.Discard()
	defer peer.Discard()
	st, err := c.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	data := []byte("first flight")
	if n, err := c.Write(st, data, false); n != len(data) || err != nil {
		t.Fatalf("queued %d, %v", n, err)
	}
	m.flush(1)
	m.now = m.now.Add(m.delay)
	m.deliver(0)
	c.ReleaseFirstFlight(m.now)
	b := GetBatch()
	defer func() {
		if b.owner != nil {
			c.WriteDone(b, 0, errCWDead, m.now)
		}
		PutBatch(b)
	}()
	if !c.PollTransmit(0, 0, b, DefaultBatch, m.now) || c.Gauges().BytesRetained != uint64(len(data)) {
		t.Fatalf("did not retain the first flight: %+v", c.Gauges())
	}
	for _, msg := range b.Messages() {
		receiveMessageTest(peer, 0, 0, msg, m.now)
	}
	if !peer.Established() || peer.Gauges().BytesUnread != uint64(len(data)) {
		t.Fatalf("peer: %v, %+v", peer.Err(), peer.Gauges())
	}
	m.flush(1)
	m.now = m.now.Add(m.delay)
	m.deliver(0)
	if c.state != StateEstablishing || c.Gauges().BytesRetained != 0 || c.Gauges().PipesActive != 0 || c.JoinReady() {
		t.Fatalf("before return: %v, %+v", c.state, c.Gauges())
	}
	c.WriteDone(b, b.Len(), nil, m.now)
	if !c.Established() || c.Gauges().BytesRetained != 0 || c.Gauges().PipesActive != 1 {
		t.Fatalf("after return: %v, %+v", c.state, c.Gauges())
	}
}

func TestBootstrapPathControlsBeforeCommit(t *testing.T) {
	for _, control := range []string{"priority", "hold", "release", "abandon", "unseen", "untaken"} {
		t.Run(control, func(t *testing.T) {
			m, b := pendingParameters(t)
			s := m.end[1]
			var msg []byte
			switch control {
			case "priority":
				msg = wire.AppendPipeStatus(nil, 0, 1, wire.PipeStatusStandby, 2)
			case "hold", "release":
				msg = wire.AppendPipeStatus(nil, 0, 1, wire.PipeStatusHeld, 0)
				if control == "release" {
					msg = wire.AppendPipeStatus(msg, 0, 2, wire.PipeStatusAvailable, 0)
				}
			case "abandon":
				msg = wire.AppendPipeAbandon(nil, 0, wire.PipeFailed)
			case "unseen":
				msg = wire.AppendPipeAbandon(nil, 2, wire.PipeFailed)
			case "untaken":
				msg = wire.AppendPipeStatus(nil, 1, 1, wire.PipeStatusAvailable, 0)
			}
			receiveMessageTest(s, 0, 0, msg, m.now)
			if s.Established() || s.SessionStats().Suspensions != 0 || s.Epoch() != 0 || s.JoinPendingNow() || s.JoinReady() {
				t.Fatalf("provisional path became live: %v", s.state)
			}
			if out, in, _ := s.PipeState(0); out == OutActive || in == InOpen {
				t.Fatalf("directions %v and %v", out, in)
			}
			s.WriteDone(b, b.Len(), nil, m.now)
			switch control {
			case "abandon":
				if s.Established() || s.Err() == nil || s.Err().Kind != ClosePipesLost {
					t.Fatalf("lost bootstrap: %v, %v", s.state, s.Err())
				}
			case "untaken":
				if s.Established() || s.Err() == nil || s.Err().Code != wire.ProtocolViolation {
					t.Fatalf("untaken pipe: %v, %v", s.state, s.Err())
				}
			case "hold":
				if !s.Established() || s.state != StateSuspended || s.SessionStats().Suspensions != 1 {
					t.Fatalf("held pair after commit: %v, %v", s.state, s.Err())
				}
				receiveMessageTest(s, 0, 0, wire.AppendPipeStatus(nil, 0, 2, wire.PipeStatusAvailable, 0), m.now)
				if s.state != StateActive {
					t.Fatalf("released pair: %v", s.state)
				}
			default:
				if s.state != StateActive || s.SessionStats().Suspensions != 0 {
					t.Fatalf("bootstrap: %v, %v", s.state, s.Err())
				}
				if pi := detailsOf(t, s, 0); control == "priority" && (!pi.PeerStandby || pi.PeerPriority != 2) {
					t.Fatalf("lost status: %+v", pi)
				}
				if control == "unseen" && !s.mp.idRetired(2) {
					t.Fatal("forgot abandoned pipe ID")
				}
			}
		})
	}
}

// Exercise all orderings of peer input (P), Write returning (W), losing
// the carrier (L) and reaching the original handshake deadline (T).
// The first failure before both successes wins even when the other
// callbacks were already in flight. After both succeed only L suspends.
func TestBootstrapCompletionOrders(t *testing.T) {
	for _, order := range []string{
		"PWLT", "PWTL", "PLWT", "PLTW", "PTWL", "PTLW",
		"WPLT", "WPTL", "WLPT", "WLTP", "WTPL", "WTLP",
		"LPWT", "LPTW", "LWPT", "LWTP", "LTPW", "LTWP",
		"TPWL", "TPLW", "TWPL", "TWLP", "TLPW", "TLWP",
	} {
		t.Run(order, func(t *testing.T) {
			checkBootstrapOrder(t, order, nil)
			checkBootstrapOrder(t, order, errCWDead)
		})
	}
}

func checkBootstrapOrder(t *testing.T, order string, writeErr error) {
	t.Helper()
	cfg := cwMPConfigs()
	for i := range cfg {
		cfg[i].Local.Has |= wire.HasResume
		cfg[i].Local.ResumeGrace = 10000
		cfg[i].Resume = 10 * Second
		cfg[i].HandshakeTimeout = Second
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, Millisecond)
	s := m.end[1]
	defer m.end[0].Discard()
	defer s.Discard()
	deadline := s.timers.handshake
	b := GetBatch()
	defer func() {
		if b.owner != nil {
			s.WriteDone(b, 0, errCWDead, m.now)
		}
		PutBatch(b)
	}()
	if !s.PollTransmit(0, 0, b, DefaultBatch, m.now) {
		t.Fatal("no local parameters")
	}
	m.flush(0)
	m.now = m.now.Add(m.delay)
	var gotPeer, written, lost bool
	want := StateEstablishing
	var cause CloseKind
	for _, event := range order {
		switch event {
		case 'P':
			m.deliver(1)
			gotPeer = true
		case 'W':
			s.WriteDone(b, b.Len(), writeErr, m.now)
			written = true
		case 'T':
			m.now = deadline
			s.HandleTimeout(deadline)
		case 'L':
			s.PipeEnded(0, 0, false, false, errCWDead, nil, m.now)
			lost = true
		}
		if want == StateEstablishing {
			switch {
			case event == 'T':
				want, cause = StateClosed, CloseHandshakeTimeout
			case lost || written && writeErr != nil:
				want, cause = StateClosed, ClosePipesLost
			case gotPeer && written:
				want = StateActive
			}
		} else if want == StateActive && lost {
			want = StateSuspended
		}
		committed := want == StateActive || want == StateSuspended
		if s.State() != want || s.Established() != committed || (s.SessionStats().Suspensions != 0) != (want == StateSuspended) ||
			want == StateClosed && (s.Err() == nil || s.Err().Kind != cause) {
			t.Fatalf("after %c (write error %v): state %v, exchange %v, cause %v, want %v/%v", event, writeErr, s.State(), s.exchange, s.Err(), want, cause)
		}
	}
}

func TestBootstrapGoAwaySurvivesCommitAndResume(t *testing.T) {
	m, b := pendingParameters(t)
	s := m.end[1]
	receiveMessageTest(s, 0, 0, wire.AppendGoAway(nil, 0, 0, 0), m.now)
	if s.State() != StateEstablishing {
		t.Fatalf("GOAWAY left establishment early: %v", s.State())
	}
	s.WriteDone(b, b.Len(), nil, m.now)
	if s.State() != StateDraining {
		t.Fatalf("missing GOAWAY after commit: %v", s.State())
	}
	receiveMessageTest(s, 0, 0, wire.AppendPipeStatus(nil, 0, 1, wire.PipeStatusHeld, 0), m.now)
	if s.State() != StateSuspended {
		t.Fatalf("hold: %v", s.State())
	}
	receiveMessageTest(s, 0, 0, wire.AppendPipeStatus(nil, 0, 2, wire.PipeStatusAvailable, 0), m.now)
	if s.State() != StateDraining || !s.Established() {
		t.Fatalf("missing GOAWAY after resume: %v", s.State())
	}
}
