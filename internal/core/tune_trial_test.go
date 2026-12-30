package core

import (
	"bytes"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

const trialWindow = uint64(16 << 10)

func trialSession(t *testing.T, stream, conn uint64, predicate bool) *Session {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Local.MaxStreamDataBidiRem = stream
	cfg.Local.InitialMaxData = conn
	cfg.WindowPredicate = predicate
	cfg.Budget = NewBudget(UnlimitedBudget)
	s := admitBudgetSession(t, cfg)
	s.exchange = awaitingLocal
	return s
}

// Keep input, application consumption and control output separate so a FIN,
// a change of path or an approval can intervene before credit goes out.
func trialFeed(t *testing.T, s *Session, id, n uint64, dt Duration) *Stream {
	t.Helper()
	s.SetNow(s.now.Add(dt))
	var off uint64
	if st := s.streams[id]; st != nil {
		off = st.rcv.highest
	}
	f := wire.Frame{Kind: wire.KindStream, StreamID: id, Offset: off, Data: make([]byte, n)}
	if e := onStreamTest(s, &f); e != nil {
		t.Fatal(e)
	}
	st := s.streams[id]
	if got, _, err := s.Read(st, f.Data); err != nil || uint64(got) != n {
		t.Fatalf("stream %d read %d of %d: %v", id, got, n, err)
	}
	return st
}

func trialRounds(t *testing.T, s *Session, id uint64, rounds int, n uint64, dt Duration) {
	t.Helper()
	for range rounds {
		trialFeed(t, s, id, n, dt)
		publishReceiveCredit(s)
	}
}

// The first arrival opens the measurement. The next two windows exhaust
// credit at the same rate. Keep that rate after growth, in smaller steps.
func trialStart(t *testing.T, s *Session) *Stream {
	t.Helper()
	trialRounds(t, s, 1, 3, trialWindow, 100*Millisecond)
	return s.streams[1]
}

func trialHalfWindows(t *testing.T, s *Session, count int) {
	t.Helper()
	trialRounds(t, s, 1, count, trialWindow/2, 50*Millisecond)
}

func trialProposal(t *testing.T, s *Session) uint64 {
	t.Helper()
	w, delta, ok := s.WindowProposal()
	if !ok || w != 2*trialWindow || delta != trialWindow {
		t.Fatalf("first growth proposal = %d (+%d), present %v", w, delta, ok)
	}
	return w
}

// The callback sees a delta. Rolling the window back while the callback
// runs must not increase the amount it can authorize.
func TestTrialLateDelta(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, 8*w, w, true)
	s.SetCarrierMinRTT(10 * Millisecond)
	trialStart(t, s)
	s.ApplyWindowProposal(trialProposal(t, s), true)
	publishReceiveCredit(s)
	if s.conn.win != 2*w {
		t.Fatalf("initial trial window = %d", s.conn.win)
	}
	// 3/4 W in 10 ms gives a normal target of 3 W at a 40 ms horizon.
	// This burst precedes the cut, so it cannot validate the trial.
	trialRounds(t, s, 1, 1, 3*w/4, 10*Millisecond)
	trialDelayedDelta(t, s)
}

// Exercise the same interleaving with the second request made by a stream.
func TestTrialDeltaData(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, w, w, true)
	trialStart(t, s)
	s.ApplyWindowProposal(trialProposal(t, s), true)
	publishReceiveCredit(s)
	trialRounds(t, s, 1, 1, w, 100*Millisecond)
	if s.conn.win != 2*w {
		t.Fatalf("session window before the second decision = %d", s.conn.win)
	}
	trialDelayedDelta(t, s)
}

func trialDelayedDelta(t *testing.T, s *Session) {
	t.Helper()
	target, delta, ok := s.WindowProposal()
	if ok && (target != 3*trialWindow || delta != trialWindow) {
		t.Fatalf("second proposal = %d (+%d)", target, delta)
	}
	trialHalfWindows(t, s, 12)
	before := s.conn.win
	if before != trialWindow {
		t.Fatalf("session window after unsuccessful trial = %d", before)
	}
	// A tuner may defer the second request until validation completes.
	if ok {
		s.ApplyWindowProposal(target, true)
		if s.conn.win > before+delta {
			t.Fatalf("approval for +%d raised the window from %d to %d", delta, before, s.conn.win)
		}
	}
}

// The ninth half-window completes validation. The release immediately
// preceding output has already earned a quarter-window update.
func TestTrialUndo(t *testing.T) {
	const w = trialWindow
	for _, tc := range []struct {
		name         string
		stream, conn uint64
	}{
		{"conn", 8 * w, w},
		{"stream", w, 8 * w},
		{"both", w, w},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := trialSession(t, tc.stream, tc.conn, false)
			r := &trialStart(t, s).rcv
			c := &s.conn
			if tc.conn == w && c.win != 2*w {
				t.Errorf("one update grew the session from %d to %d, want %d", w, c.win, 2*w)
			}
			trialHalfWindows(t, s, 8)
			oldConn, oldStream := c.adv, r.adv
			trialFeed(t, s, 1, w/2, 50*Millisecond)
			connDue, streamDue := s.nextReceiveCredit(), r.readOff+r.window
			publishReceiveCredit(s)
			if tc.conn == w && tc.stream != w {
				if connDue <= oldConn || c.adv < connDue {
					t.Errorf("MAX_DATA: previous %d, earned %d, advertised %d", oldConn, connDue, c.adv)
				}
			}
			if tc.stream == w {
				if streamDue <= oldStream || r.adv < streamDue {
					t.Errorf("MAX_STREAM_DATA: previous %d, earned %d, advertised %d", oldStream, streamDue, r.adv)
				}
			}
			if tc.name == "stream" {
				// Losing the last grant must replay at least the current limit.
				limit := r.adv
				s.lost(&frameDesc{kind: dMaxStreamData, id: 1, val: limit})
				var out Batch
				var wr recWriter
				wr.init(&out, FramingRecords, 1024, 4096)
				s.writeControl(&wr)
				wr.end()
				want := wire.AppendMaxStreamData(nil, 1, r.adv)
				if msgs := out.Messages(); r.adv < limit || len(msgs) != 1 || !bytes.Equal(msgs[0], want) {
					t.Errorf("repair for limit %d = %x, want %x", limit, msgs, want)
				}
			}
			trialHalfWindows(t, s, 10)
			if c.win != tc.conn || c.funded != tc.conn || r.window != tc.stream {
				t.Errorf("after turnover: session %d funded %d stream %d, want %d/%d", c.win, c.funded, r.window, tc.conn, tc.stream)
			}
		})
	}
}

// Change the budget between quotation and grant, then let the evidence
// expire or the partially granted trial fail before releasing the budget.
func TestTrialWait(t *testing.T) {
	const w = trialWindow
	for _, tc := range []struct {
		name string
		room uint64
	}{{"none", 0}, {"partial", w / 2}} {
		t.Run(tc.name, func(t *testing.T) {
			s := trialSession(t, 8*w, w, true)
			b := s.cfg.Budget
			trialStart(t, s)
			target := trialProposal(t, s)
			b.SetLimit(b.Used() + receiveCreditCost*(s.cfg.Local.MaxRecordSize+tc.room) + 1)
			s.ApplyWindowProposal(target, true)
			if s.conn.win > w+tc.room {
				t.Fatalf("granted %d with room for %d", s.conn.win, w+tc.room)
			}
			publishReceiveCredit(s)
			trialHalfWindows(t, s, 10)
			if s.conn.win != w {
				t.Fatalf("window before budget relief = %d, want %d", s.conn.win, w)
			}
			b.SetLimit(UnlimitedBudget)
			s.MemoryWait()
			publishReceiveCredit(s)
			if wait := s.MemoryWait().Window; s.conn.win != w || wait != nil {
				t.Fatalf("expired trial survived relief: window %d, waiting %v", s.conn.win, wait != nil)
			}
		})
	}
}

func trialMultipath(s *Session) {
	s.AttachBootstrap(CarrierInfo{}, CarrierInfo{}, nil)
	s.mp = &multiPath{}
	s.pipes[0].mp = &attach{out: OutActive, in: InOpen, probOpt: -1, weight: 1}
	s.rxPipe = s.pipes[0]
	s.feat.Multipath = true
	s.state = StateActive
}

func trialResume(t *testing.T, s *Session) {
	t.Helper()
	s.suspend(nil)
	s.pathChange()
	s.checkResumed()
	if s.state != StateActive {
		t.Fatalf("session did not resume: %v", s.state)
	}
}

// Replacing the path invalidates the trial in each scope.
func TestTrialResume(t *testing.T) {
	const w = trialWindow
	for _, tc := range []struct {
		name         string
		stream, conn uint64
	}{{"stream", w, 8 * w}, {"conn", 8 * w, w}} {
		t.Run(tc.name, func(t *testing.T) {
			s := trialSession(t, tc.stream, tc.conn, false)
			trialMultipath(s)
			r := &trialStart(t, s).rcv
			if min(r.window, s.conn.win) != 2*w {
				t.Fatalf("missing trial: stream %d session %d", r.window, s.conn.win)
			}
			trialResume(t, s)
			trialHalfWindows(t, s, 20)
			if r.window != tc.stream || s.conn.win != tc.conn || s.conn.funded != tc.conn {
				t.Fatalf("after resume: stream %d session %d funded %d, want %d/%d", r.window, s.conn.win, s.conn.funded, tc.stream, tc.conn)
			}
		})
	}
}

func TestTrialPathRepetition(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, 8*w, w, false)
	trialMultipath(s)
	s.cfg.StreamWindowCap = 8 * w
	for i := range 3 {
		for range 3 {
			for s.conn.recv < s.conn.adv {
				trialFeed(t, s, 1, min(w, s.conn.adv-s.conn.recv), 100*Millisecond)
			}
			publishReceiveCredit(s)
		}
		if (i == 0 && s.conn.win != 2*w) || s.conn.win > 2*w {
			t.Fatalf("cycle %d: session window %d at unchanged delivery rate", i+1, s.conn.win)
		}
		trialResume(t, s)
	}
}

// Leave one paid byte unread on a different stream. It occupies the first
// position of the first session window.
func trialUnread(t *testing.T, s *Session) {
	t.Helper()
	if e := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: 5, Data: []byte{42}}); e != nil {
		t.Fatal(e)
	}
}

func trialDrainByte(t *testing.T, s *Session) {
	t.Helper()
	var p [1]byte
	if n, _, err := s.Read(s.streams[5], p[:]); n != 1 || err != nil || p[0] != 42 {
		t.Fatalf("unread byte: read %d, data %x, error %v", n, p, err)
	}
}

// One unread position must not pin an entire failed trial.
func TestTrialHeld(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, 8*w, w, false)
	trialUnread(t, s)
	base := s.cfg.Budget.Used()
	trialRounds(t, s, 1, 1, w-1, 100*Millisecond)
	trialRounds(t, s, 1, 2, w, 100*Millisecond)
	if s.conn.win != 2*w {
		t.Fatalf("trial window = %d", s.conn.win)
	}
	for range 99 {
		trialHalfWindows(t, s, 1)
		s.MemoryWait()
	}
	c := &s.conn
	if c.buffered != 1 || c.win != w || c.funded != w || s.cfg.Budget.Used() != base {
		t.Errorf("one unread byte: buffered %d window %d funded %d budget %d, want budget %d", c.buffered, c.win, c.funded, s.cfg.Budget.Used(), base)
	}
	trialDrainByte(t, s)
	if c.buffered != 0 || c.funded != w || s.cfg.Budget.Used() != base-receiveCreditCost {
		t.Fatalf("after final read: buffered %d funded %d budget %d", c.buffered, c.funded, s.cfg.Budget.Used())
	}
}

// Fill each 4 MiB window in record-sized pieces at one clock tick. The
// larger window makes the trial cost exceed the pressure hysteresis band.
const trialLargeWindow = 4 << 20

func trialLargeTrial(t *testing.T, unread bool) *Session {
	t.Helper()
	s := trialSession(t, 8*trialLargeWindow, trialLargeWindow, false)
	if unread {
		trialUnread(t, s)
	}
	left := trialLargeWindow - s.conn.buffered
	for range 3 {
		for left > 0 {
			n := min(left, trialWindow)
			trialFeed(t, s, 1, n, 0)
			left -= n
		}
		publishReceiveCredit(s)
		s.SetNow(s.now.Add(100 * Millisecond))
		left = trialLargeWindow
	}
	if s.conn.win != 2*trialLargeWindow {
		t.Fatalf("trial window = %d", s.conn.win)
	}
	return s
}

func TestTrialHeldPressure(t *testing.T) {
	s := trialLargeTrial(t, true)
	b := s.cfg.Budget
	peak := b.Used()
	trialRounds(t, s, 1, 1536, trialWindow, Millisecond)
	// At the old peak a receiver which returned the trial has ample room.
	b.SetLimit(peak)
	s.MemoryWait()
	for range 256 {
		trialRounds(t, s, 1, 1, trialWindow, Millisecond)
		s.MemoryWait()
	}
	c := &s.conn
	if c.buffered != 1 || c.win != trialLargeWindow || c.funded != trialLargeWindow || b.Pressure() {
		t.Errorf("before last read: buffered %d window %d funded %d used %d pressure %v", c.buffered, c.win, c.funded, b.Used(), b.Pressure())
	}
	trialDrainByte(t, s)
}

// Repeating the same transfer on fresh streams must not leave a
// permanent session increase after the streams revert.
func TestTrialMulti(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, w, w, false)
	for _, id := range []uint64{1, 5, 9, 13} {
		trialRounds(t, s, id, 3, w, 100*Millisecond)
		trialRounds(t, s, id, 15, w/2, 50*Millisecond)
		r := &s.streams[id].rcv
		if r.window != w || s.conn.win != w || s.conn.funded != w {
			t.Errorf("stream %d: window %d session %d funded %d, want %d", id, r.window, s.conn.win, s.conn.funded, w)
		}
	}
}

func TestTrialTwo(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, w, 2*w, false)
	pair := func(n uint64, dt Duration) {
		t.Helper()
		trialFeed(t, s, 1, n, dt)
		trialFeed(t, s, 5, n, dt)
	}
	for range 3 {
		pair(w, 50*Millisecond)
		publishReceiveCredit(s)
	}
	a, b := &s.streams[1].rcv, &s.streams[5].rcv
	if s.conn.win != 4*w || a.window != 2*w || b.window != 2*w {
		t.Fatalf("simultaneous trials: session %d streams %d/%d", s.conn.win, a.window, b.window)
	}
	for range 17 {
		pair(w/2, 25*Millisecond)
		publishReceiveCredit(s)
	}
	if s.conn.win != 2*w || s.conn.funded != 2*w || a.window != w || b.window != w {
		t.Fatalf("after reversion: session %d funded %d streams %d/%d", s.conn.win, s.conn.funded, a.window, b.window)
	}
}

func TestTrialStreamDelayed(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, w, 2*w, true)
	st := trialStart(t, s)
	target, delta, ok := s.WindowProposal()
	if ok && (target != 3*w || delta != w) {
		t.Fatalf("stream-driven proposal = %d (+%d)", target, delta)
	}
	trialHalfWindows(t, s, 12)
	if st.rcv.window != w {
		t.Fatalf("stream did not revert: %d", st.rcv.window)
	}
	if ok {
		s.ApplyWindowProposal(target, true)
	}
	if s.conn.win != 2*w || s.conn.funded != 2*w {
		t.Fatalf("failed stream trial raised session to %d, funded %d", s.conn.win, s.conn.funded)
	}
}

// The first carrier minimum can change readiness without another arrival.
func TestTrialLateMinimum(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, 8*w, w, true)
	trialStart(t, s)
	target := trialProposal(t, s)
	s.SetCarrierMinRTT(100 * Millisecond)
	s.ApplyWindowProposal(target, true)
	if s.conn.win != w || s.conn.funded != w {
		t.Fatalf("expired approval raised session to %d, funded %d", s.conn.win, s.conn.funded)
	}
}

// A FIN can arrive between queuing MAX_STREAM_DATA and selecting it
// for output. The sending half remains open.
func TestTrialFIN(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, w, 2*w, false)
	trialRounds(t, s, 1, 2, w, 100*Millisecond)
	st := trialFeed(t, s, 1, w, 100*Millisecond)
	r := &st.rcv
	limit := r.adv
	if st.ctl&ctlMaxStreamData == 0 {
		t.Fatal("expected a queued stream grant before FIN")
	}
	if e := onStreamTest(s, &wire.Frame{Kind: wire.KindStream, StreamID: 1, Offset: r.highest, Fin: true}); e != nil {
		t.Fatal(e)
	}
	publishReceiveCredit(s)
	publishReceiveCredit(s)
	if r.adv != limit || r.window != w || s.conn.win != 2*w || s.conn.funded != 2*w {
		t.Errorf("growth after FIN: stream %d limit %d session %d funded %d", r.window, r.adv, s.conn.win, s.conn.funded)
	}
	if r.tune != nil && (r.tune.delivery.settling || r.tune.delivery.validating) {
		t.Fatal("a trial is waiting for credit or data after FIN")
	}
}

// Pressure may retire only part of the trial before the next update.
func TestTrialPressure(t *testing.T) {
	s := trialLargeTrial(t, false)
	b := s.cfg.Budget
	limit := s.conn.adv
	b.SetLimit(b.Used())
	if !b.Pressure() {
		t.Fatal("failed to enter pressure")
	}
	s.MemoryWait()
	if s.conn.adv != limit || s.conn.funded+s.conn.settled < limit {
		t.Fatal("pressure revoked or underfunded advertised credit")
	}
	b.SetLimit(UnlimitedBudget)
	trialRounds(t, s, 1, 512, trialWindow, Millisecond)
	if s.conn.win != trialLargeWindow || s.conn.funded != trialLargeWindow {
		t.Fatalf("interrupted trial retained window %d funded %d, want %d", s.conn.win, s.conn.funded, trialLargeWindow)
	}
}

// No data arrives between the path change and the pending update.
// That update itself must notice the interruption and consume the undo.
func TestTrialPath(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, w, 8*w, false)
	s.SetCarrierMinRTT(Millisecond)
	r := &trialStart(t, s).rcv
	if r.window != 2*w {
		t.Fatalf("trial window = %d", r.window)
	}
	trialFeed(t, s, 1, w/2, 50*Millisecond)
	s.SetCarrierMinRTT(2 * Millisecond)
	publishReceiveCredit(s)
	if r.tune.delivery.validating || r.tune.delivery.undo && r.adv > r.readOff+r.window {
		t.Errorf("first update after the change left the old trial pending: window %d", r.window)
	}
	trialHalfWindows(t, s, 3)
	if r.window != w {
		t.Fatalf("interrupted stream window = %d, want %d", r.window, w)
	}
}

// The unreserved core path must also respect the approved session
// window. A refusal alone cannot schedule another callback.
func TestTrialReject(t *testing.T) {
	const w = trialWindow
	for _, name := range []string{"reserved", "unreserved"} {
		t.Run(name, func(t *testing.T) {
			var s *Session
			if name == "reserved" {
				s = trialSession(t, w, w, true)
			} else {
				cfg := DefaultConfig()
				cfg.WindowPredicate = true
				cfg.Local.InitialMaxData = w
				cfg.Local.MaxStreamDataBidiRem = w
				s = New(cfg, 0)
				t.Cleanup(s.finishClose)
				s.exchange = awaitingLocal
			}
			st := trialStart(t, s)
			for i := range 5 {
				target, _, ok := s.WindowProposal()
				if i == 0 && !ok {
					t.Fatal("missing initial session proposal")
				}
				if ok {
					s.ApplyWindowProposal(target, false)
				}
				if st.rcv.window != w || s.conn.win != w {
					t.Fatalf("refusal %d: stream %d session %d, want %d", i+1, st.rcv.window, s.conn.win, w)
				}
				for range 3 {
					publishReceiveCredit(s)
					if s.HasWindowProposal() {
						t.Fatal("refusal caused another proposal without new input")
					}
				}
				trialRounds(t, s, 1, 1, w/4, 25*Millisecond)
			}
		})
	}
}

func trialTiers(t *testing.T) (*Session, *Pipe) {
	t.Helper()
	s, slow := statsMP()
	t.Cleanup(s.finishClose)
	slow.in = &inDir{}
	priority := uint64(2)
	if err := s.SetPipe(slow.id, PipeSettings{RecvPriority: &priority}); err != nil {
		t.Fatal(err)
	}
	s.SetPipeCarrierMinRTT(slow.id, 100*Millisecond)
	s.SetPipeCarrierMinRTT(0, Millisecond)
	s.conn.initRecv(4 * trialWindow)
	s.cfg.Local.MaxStreamDataBidiRem = 4 * trialWindow
	s.feat.Multipath = true
	s.role, s.roleKnown = RoleInitiator, true
	return s, slow
}

func trialRange(t *testing.T, s *Session, p *Pipe, off, n uint64) {
	t.Helper()
	s.rxPipe = p
	f := wire.Frame{Kind: wire.KindStream, StreamID: 1, Offset: off, Data: make([]byte, n)}
	if e := onStreamTest(s, &f); e != nil {
		t.Fatal(e)
	}
}

func trialRTT(t *testing.T, s *Session, want Duration) {
	t.Helper()
	for scope, u := range map[string]*tuner{"stream": s.streams[1].rcv.tune, "session": s.conn.tune} {
		if u == nil {
			t.Fatalf("missing %s tuner", scope)
		}
		if got, ok := s.tuneBaseRTT(u); !ok || got != want {
			t.Errorf("%s base RTT = %d, present %v, want %d", scope, got, ok, want)
		}
	}
}

func TestTrialActualMP(t *testing.T) {
	s, slow := trialTiers(t)
	fast := s.pipes[0]
	trialRange(t, s, slow, 0, 1)
	s.SetNow(s.now.Add(Millisecond))
	trialRange(t, s, fast, 2, trialWindow)
	priority := uint64(3)
	if err := s.SetPipe(slow.id, PipeSettings{RecvPriority: &priority}); err != nil {
		t.Fatal(err)
	}
	// The first observation in the new class is a gap fill. Its RTT must
	// expire even though it did not start a new arrival-rate interval.
	trialRange(t, s, slow, 1, 1)
	trialRTT(t, s, 100*Millisecond)
	for _, u := range []*tuner{s.streams[1].rcv.tune, s.conn.tune} {
		if u.delivery.bytes != 0 || u.delivery.open {
			t.Fatal("gap fill advanced the delivery measurement")
		}
	}
	s.SetNow(s.now.Add(Second))
	trialRange(t, s, slow, 1, 1) // duplicate cannot refresh the slow class
	s.SetNow(s.now.Add(Millisecond))
	trialRange(t, s, fast, trialWindow+2, trialWindow)
	trialRTT(t, s, Millisecond)
}

func TestTrialLocal(t *testing.T) {
	const w = trialWindow
	cfg := DefaultConfig()
	cfg.Local.MaxStreamDataBidiLoc = w
	cfg.Local.InitialMaxData = 8 * w
	cfg.Budget = NewBudget(UnlimitedBudget)
	s := admitBudgetSession(t, cfg)
	s.exchange = awaitingLocal
	s.loc[0].limit = 1
	st, err := s.TryOpen(true, nil, nil)
	if err != nil || !s.allocID(st) {
		t.Fatalf("opening local stream: %v", err)
	}
	st.opened = true
	check := func(want uint64) {
		t.Helper()
		if s.localRecvLow != want || s.localRecvHigh != 0 {
			t.Fatalf("local receive total = (%d,%d), want (0,%d)", s.localRecvHigh, s.localRecvLow, want)
		}
	}
	check(w)
	trialRounds(t, s, st.id, 3, w, 100*Millisecond)
	check(2 * w)
	trialRounds(t, s, st.id, 8, w/2, 50*Millisecond)
	trialFeed(t, s, st.id, w/2, 50*Millisecond)
	due := st.rcv.readOff + st.rcv.window
	publishReceiveCredit(s)
	if st.rcv.adv < due {
		t.Errorf("local stream lost earned credit: advertised %d, want at least %d", st.rcv.adv, due)
	}
	check(st.rcv.window)
	trialRounds(t, s, st.id, 3, w/2, 50*Millisecond)
	check(w)
	st.rcv.state = recvDataRead
	st.snd.state = sendDataRecvd
	s.maybeDiscard(st)
	check(0)
}

func TestTrialCap(t *testing.T) {
	const w = trialWindow
	s := trialSession(t, w, 8*w, false)
	s.cfg.StreamWindowCap = w + 1
	r := &trialStart(t, s).rcv
	if r.window != w+1 {
		t.Fatalf("capped trial window = %d", r.window)
	}
	trialRounds(t, s, 1, 1024, w/4, 25*Millisecond)
	if r.window != w || r.tune.delivery.settling || r.tune.delivery.validating || r.tune.delivery.paused {
		t.Fatalf("one-byte trial did not finish: window %d, evidence %+v", r.window, r.tune.delivery)
	}
}
