package core

import (
	"errors"
	"slices"
	"testing"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// heldPipes is two quiet pipes with holding negotiated; held is the
// second.
func heldPipes(t *testing.T) (s *Session, active, held *Pipe) {
	t.Helper()
	s, active, held = quietWriterPipes()
	s.feat.Multipath, s.feat.Hold = true, true
	s.gates.Multipath, s.gates.Hold = true, true
	for _, p := range s.pipes {
		p.in = &inDir{lanes: []*inLane{{}}}
	}
	s.peer.MaxStreamDataBidiRem, s.conn.sendMax, s.loc[0].limit = 1<<20, 1<<20, 16
	s.feat.Preamble = false
	return s, active, held
}

func hold(t *testing.T, s *Session, p *Pipe, on bool) {
	t.Helper()
	if err := s.SetPipe(p.id, PipeSettings{Hold: &on}); err != nil {
		t.Fatal(err)
	}
}

// pollAll polls p until it has nothing at the current time and returns
// every frame it sent, with the PIPE_STATUS and PIPE_ABANDON pipe IDs.
func pollAll(t *testing.T, s *Session, p *Pipe) (kinds []wire.Kind, ids []uint64) {
	t.Helper()
	b := GetBatch()
	defer PutBatch(b)
	for range 16 {
		if !s.PollTransmit(p.id, 0, b, DefaultBatch, s.now) {
			return kinds, ids
		}
		var all []byte
		for _, x := range b.Bufs() {
			all = append(all, x...)
		}
		for len(all) > 0 {
			size, n := varint.ConsumeVarint(all)
			rec := all[n : n+int(size)]
			all = all[n+int(size):]
			for len(rec) > 0 {
				var f wire.Frame
				l, err := wire.DecodeFrame(rec, &f)
				if err != nil {
					t.Fatal(err)
				}
				kinds = append(kinds, f.Kind)
				if f.Kind == wire.KindPipeStatus || f.Kind == wire.KindPipeAbandon {
					ids = append(ids, f.PipeID)
				}
				rec = rec[l:]
			}
		}
		s.WriteDone(b, b.Len(), nil, s.now)
	}
	t.Fatalf("pipe %d kept writing at a fixed time: %v", p.id, kinds)
	return nil, nil
}

// heldOnly fails unless a held pipe sent only what S1a allows.
func heldOnly(t *testing.T, p *Pipe, kinds []wire.Kind, ids []uint64) {
	t.Helper()
	for _, k := range kinds {
		switch k {
		case wire.KindPipePing, wire.KindPipeAck, wire.KindPipeStatus, wire.KindPipeAbandon, wire.KindClose, wire.KindPadding:
		default:
			t.Fatalf("held pipe %d sent %v (all: %v)", p.id, k, kinds)
		}
	}
	for _, id := range ids {
		if id != p.id {
			t.Fatalf("held pipe %d carried PIPE_STATUS/PIPE_ABANDON of pipe %d", p.id, id)
		}
	}
}

// U-H-gate: maySend admits neither data nor control on a held direction in
// any state; only the held-allowed class passes.
func TestHoldGateEveryClass(t *testing.T) {
	s, _, p := heldPipes(t)
	hold(t, s, p, true)
	for _, st := range []OutState{OutActive, OutSuspect, OutDraining} {
		p.mp.out = st
		if maySend(p, false) || maySend(p, true) {
			t.Fatalf("%v: maySend admits a held pipe", st)
		}
		if holdAdmits(p.mp, sendData) || holdAdmits(p.mp, sendControl) || !holdAdmits(p.mp, sendHeldAllowed) {
			t.Fatalf("%v: hold gate by class wrong", st)
		}
		if s.pipeUsable(p, true) {
			t.Fatalf("%v: a held pipe is usable", st)
		}
	}
	p.mp.out = OutActive
	hold(t, s, p, false)
	if !maySend(p, false) || !maySend(p, true) {
		t.Fatal("a released pipe is not admitted")
	}
}

// H-1: with stream data, datagrams' worth of control and a PIPE_PING due,
// the held pipe carries only the S1a list; the data goes on the other.
func TestHoldPipeCarriesOnlyAllowedFrames(t *testing.T) {
	s, a, p := heldPipes(t)
	hold(t, s, p, true)
	a.mp.statusQ, p.mp.statusQ = nil, nil
	pollAll(t, s, a)
	pollAll(t, s, p)
	st, err := s.OpenStream(true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(st, make([]byte, 3000), true); err != nil {
		t.Fatal(err)
	}
	s.pend.maxData, s.pend.forceMaxData = true, true
	p.mp.needPing, p.mp.pingSince = true, s.now
	kinds, ids := pollAll(t, s, p)
	heldOnly(t, p, kinds, ids)
	if !slices.Contains(kinds, wire.KindPipePing) {
		t.Fatalf("held pipe sent no PIPE_PING: %v", kinds)
	}
	ak, _ := pollAll(t, s, a)
	if !slices.Contains(ak, wire.KindStream) || !slices.Contains(ak, wire.KindMaxData) {
		t.Fatalf("active pipe sent %v", ak)
	}
}

// H-3: the only other pipe suspect, credit and PIPE_ACK still go there,
// never on the held pipe.
func TestHoldNeverPrimaryControl(t *testing.T) {
	s, a, p := heldPipes(t)
	hold(t, s, p, true)
	a.mp.out = OutSuspect
	s.refreshPathTopology()
	if prim, second := s.primary(); prim != a || second != nil {
		t.Fatalf("primary %v, second %v", prim, second)
	}
	s.pend.maxData, s.pend.forceMaxData = true, true
	kinds, ids := pollAll(t, s, p)
	heldOnly(t, p, kinds, ids)
	if s.sessionControlOn(p) {
		t.Fatal("session control offered to the held pipe")
	}
}

// U-H-trigger, H-2: holding the last serving pipe suspends with resume in
// the same step, or closes with NO_VIABLE_PATH, CONNECTION_CLOSE going on
// the held pipes too.
func TestHoldLastServingPipe(t *testing.T) {
	for _, resume := range []bool{true, false} {
		s, a, p := heldPipes(t)
		s.feat.Resume = resume
		hold(t, s, p, true)
		if s.state != StateActive {
			t.Fatalf("resume %v: one serving pipe left, state %v", resume, s.state)
		}
		hold(t, s, a, true)
		if resume {
			if s.state != StateSuspended {
				t.Fatalf("held last serving pipe: state %v, want suspended", s.state)
			}
			// Probing goes on while suspended, and nothing else.
			p.mp.needPing, p.mp.pingSince = true, s.now
			kinds, ids := pollAll(t, s, p)
			heldOnly(t, p, kinds, ids)
			if !slices.Contains(kinds, wire.KindPipePing) {
				t.Fatalf("no PIPE_PING while suspended: %v", kinds)
			}
			// H-4: the holder's release ends the suspension at once.
			hold(t, s, a, false)
			if s.state != StateActive {
				t.Fatalf("released while suspended: state %v", s.state)
			}
			continue
		}
		if s.state != StateClosing || s.closeFr.code != wire.NoViablePath {
			t.Fatalf("no resume: state %v, close %#x", s.state, s.closeFr.code)
		}
		if k, _ := pollAll(t, s, p); !slices.Contains(k, wire.KindClose) {
			t.Fatalf("held pipe got no CONNECTION_CLOSE: %v", k)
		}
	}
}

// U-H-notneg: without negotiation the hold fails and changes nothing.
func TestHoldNotNegotiated(t *testing.T) {
	s, _, p := heldPipes(t)
	s.feat.Hold = false
	seq := p.mp.statusSeq
	on := true
	if err := s.SetPipe(p.id, PipeSettings{Hold: &on}); !errors.Is(err, ErrNotNegotiated) {
		t.Fatalf("err %v", err)
	}
	if p.mp.keepaliveOnly() || p.mp.statusSeq != seq || len(p.mp.statusQ) != 0 {
		t.Fatal("a refused hold changed the attachment")
	}
	if _, _, err := s.AddPipe(JoinOptions{Hold: true}); !errors.Is(err, ErrNotNegotiated) {
		t.Fatalf("AddPipe: %v", err)
	}
}

func peerStatus(t *testing.T, s *Session, p *Pipe, seq, status, prio uint64) {
	t.Helper()
	f := wire.Frame{Kind: wire.KindPipeStatus, PipeID: p.id, Seq: seq, Status: status, Priority: prio}
	if err := s.onPipeStatus(&f); err != nil {
		t.Fatal(err)
	}
}

// H-5, U-H-seq: local settings neither override nor release the peer's
// hold; only a newer Status 0/1 from the peer does, and an older frame
// changes nothing.
func TestHoldPeerOnlyHolderReleases(t *testing.T) {
	s, _, p := heldPipes(t)
	peerStatus(t, s, p, 2, wire.PipeStatusHeld, 9)
	if !p.mp.keepaliveOnly() || p.mp.heldBy() != HoldPeer || p.mp.peerPrio != 0 {
		t.Fatalf("peer hold: held %v by %v prio %d", p.mp.keepaliveOnly(), p.mp.heldBy(), p.mp.peerPrio)
	}
	off, zero, active := false, uint64(0), false
	if err := s.SetPipe(p.id, PipeSettings{Hold: &off, SendPriority: &zero, SendStandby: &active}); err != nil {
		t.Fatal(err)
	}
	if !p.mp.keepaliveOnly() || s.pipeUsable(p, true) {
		t.Fatal("local settings released the peer's hold")
	}
	peerStatus(t, s, p, 1, wire.PipeStatusAvailable, 0) // older
	if !p.mp.keepaliveOnly() {
		t.Fatal("an older PIPE_STATUS released the hold")
	}
	peerStatus(t, s, p, 3, wire.PipeStatusStandby, 4)
	if p.mp.keepaliveOnly() || p.mp.peerPrio != 4 || !p.mp.peerStandby {
		t.Fatalf("release: held %v prio %d standby %v", p.mp.keepaliveOnly(), p.mp.peerPrio, p.mp.peerStandby)
	}
	ev := 0
	for e, ok := s.PollEvent(); ok; e, ok = s.PollEvent() {
		if e.Kind == EvPipeHold && e.Pipe == p.id {
			ev++
		}
	}
	if ev != 2 {
		t.Fatalf("%d EvPipeHold events, want 2", ev)
	}
}

// Both ends hold: the local release leaves the peer's hold in force.
func TestHoldBothEnds(t *testing.T) {
	s, _, p := heldPipes(t)
	hold(t, s, p, true)
	peerStatus(t, s, p, 1, wire.PipeStatusHeld, 0)
	if p.mp.heldBy() != HoldLocal|HoldPeer {
		t.Fatalf("held by %v", p.mp.heldBy())
	}
	hold(t, s, p, false)
	if !p.mp.keepaliveOnly() || p.mp.heldBy() != HoldPeer {
		t.Fatal("the local release ended the peer's hold")
	}
}

// The hold and its release are PIPE_STATUS Status 2 and then the
// underlying request, here written on the attachment itself.
func TestHoldStatusFrames(t *testing.T) {
	s, a, p := heldPipes(t)
	a.mp.out = OutFailed // the held pipe is the only outbound one
	s.refreshPathTopology()
	p.mp.recvStandby, p.mp.recvPrio = true, 3
	hold(t, s, p, true)
	if r := p.mp.statusQ[len(p.mp.statusQ)-1]; !r.held {
		t.Fatal("no held request queued")
	}
	hold(t, s, p, false)
	if r := p.mp.statusQ[len(p.mp.statusQ)-1]; r.held || !r.standby || r.prio != 3 {
		t.Fatalf("release request %+v", r)
	}
}

// U-H-release-noprobation: a released pipe takes data with no time passed.
func TestHoldReleaseNoProbation(t *testing.T) {
	s, _, p := heldPipes(t)
	hold(t, s, p, true)
	hold(t, s, p, false)
	if p.mp.prob.on || !s.pipeUsable(p, false) {
		t.Fatal("a released pipe is not usable at once")
	}
}

// U-H-coverage: a held pipe covers nothing; its member counts it as held
// and stays complete.
func TestHoldCoverage(t *testing.T) {
	s, a, p := heldPipes(t)
	s.syncPipeHealth(p)
	before, _ := s.Coverage([]uint64{a.id})
	hold(t, s, p, true)
	after, _ := s.Coverage([]uint64{a.id})
	if before == 0 || after != 0 {
		t.Fatalf("coverage without the active pipe: %v before, %v held", before, after)
	}
	if s.HeldAttachments() != 1 {
		t.Fatal("held attachments not counted")
	}
}

// U-H-probe-idle: an idle session probes a held pipe every StandbyProbe,
// probes turned off or not, and with StandbyProbe off at its default.
func TestHoldProbesWhileIdle(t *testing.T) {
	s, _, p := heldPipes(t)
	s.mp.busyUntil = 0
	p.mp.live.ProbeInterval = -1 // probes off for this pipe
	p.mp.unacked, p.mp.needPing = false, false
	if at := s.pathDeadlineAt(p, pathProbe); at != Never {
		t.Fatalf("probes off: deadline %v", at)
	}
	hold(t, s, p, true)
	ref := max(p.mp.liveAt, p.mp.lastElicit)
	if at := s.pathDeadlineAt(p, pathProbe); at != ref.Add(s.cfg.StandbyProbe) {
		t.Fatalf("held: deadline %v, want %v", at, ref.Add(s.cfg.StandbyProbe))
	}
	s.cfg.StandbyProbe = 0
	if at := s.pathDeadlineAt(p, pathProbe); at != ref.Add(Second) {
		t.Fatalf("held, standby probing off: deadline %v", at)
	}
}

// U-H-standby-failover: with the non-standby pipe gone, a standby pipe
// takes over and the held pipe keeps zero data.
func TestHoldNoStandbyTakeover(t *testing.T) {
	s, a, p := heldPipes(t)
	r := capacityExtra(s)
	r.id = 4
	r.in = &inDir{lanes: []*inLane{{}}}
	r.out.lanes[0].confirmed, r.out.lanes[0].tpSent = true, true
	r.out.sig = &WriteSignal{}
	sb := true
	for _, q := range []*Pipe{p, r} {
		if err := s.SetPipe(q.id, PipeSettings{SendStandby: &sb}); err != nil {
			t.Fatal(err)
		}
	}
	hold(t, s, p, true)
	a.mp.out = OutFailed
	s.refreshPathTopology()
	g := s.buildGate(&s.mp.gateBuf)
	if g == nil || !g.cls.standby || slices.Contains(g.pipes, p) || !slices.Contains(g.pipes, r) {
		t.Fatalf("gate %+v", g)
	}
	if p.mp.takeover {
		t.Fatal("a held pipe took over")
	}
}

// H-8: frames that were in flight when the hold took effect are
// processed and counted.
func TestHoldArrivalsProcessed(t *testing.T) {
	s, _, p := heldPipes(t)
	hold(t, s, p, true)
	body := wire.AppendStreamHeader(nil, 1, 0, 2, true, true)
	body = append(body, 'h', 'i')
	body = wire.AppendPipePing(body)
	rec := append(varint.AppendVarint(nil, uint64(len(body))), body...)
	receiveTest(s, p.id, 0, rec, s.now)
	if s.isClosing() {
		t.Fatalf("closed: %v", s.err)
	}
	if got := s.SessionStats().HeldArrivals; got != 1 {
		t.Fatalf("HeldArrivals %d, want 1", got)
	}
	if st := s.streams[1]; st == nil || st.rcv.buf.contiguous(0) != 2 {
		t.Fatal("the STREAM frame was not processed")
	}
}

// H-9: suspended at the attachment cap, a held attachment is displaced
// for a rejoin like one that serves no missing direction.
func TestHoldDisplacedAtCap(t *testing.T) {
	s, a, p := heldPipes(t)
	p.mp.joinerLocal = true
	hold(t, s, p, true)
	a.mp.out, a.mp.in = OutFailed, InEnded
	if c := s.roomCandidate(true, true, true); c != p {
		t.Fatalf("room candidate %v, want the held pipe", c)
	}
}

// V-H5..V-H7: a held Hello is accepted only when holding is negotiated and
// its first batch is empty; the acceptor's direction is then held.
func TestHoldHello(t *testing.T) {
	for _, c := range []struct {
		name       string
		negotiated bool
		batch      bool
		ok         bool
	}{{"negotiated", true, false, true}, {"not negotiated", false, false, false}, {"first batch", true, true, false}} {
		s, _ := statsMP()
		s.role, s.roleKnown = RoleInitiator, true
		s.peerSeen, s.bootSetup, s.mp.cap = true, true, 16
		s.feat.Multipath, s.feat.Hold = true, c.negotiated
		su, _ := join.LookupSuite(join.SuiteAES)
		psk := make([]byte, 32)
		setTestKeys(s, su.ID, psk)
		j, err := join.NewJoiner(join.JoinerConfig{Suite: su, Group: testJoinGroup, Mode: join.Trusted, Framing: join.Stream, Locator: []byte("L"), PSK: psk})
		if err != nil {
			t.Fatal(err)
		}
		pl := join.HelloPayload{Pipe: join.Pipe{ID: 7, Direction: 2, Status: join.StatusHeld}}
		if c.batch {
			pl.FirstBatch = wire.AppendStreamHeader(nil, 1, 0, 1, true, false)
			pl.FirstBatch = append(pl.FirstBatch, 'x')
		}
		hello, err := j.WriteHello(nil, pl)
		if err != nil {
			t.Fatal(err)
		}
		h, _, err := join.ParseHello(hello, join.Stream)
		if err != nil {
			t.Fatal(err)
		}
		pj, res := s.OpenHello(h, FramingBytes, nil)
		if (res == JoinAccepted) != c.ok {
			t.Fatalf("%s: OpenHello %v", c.name, res)
		}
		if !c.ok {
			if s.SessionStats().JoinAuthFailures != 1 {
				t.Fatalf("%s: not counted as bad_field", c.name)
			}
			continue
		}
		car := Carrier{HasIn: true, HasOut: true}
		reply, res, _ := s.ClaimHello(pj, car, 0, 1<<20, &JoinWrite{})
		if res != JoinAccepted {
			t.Fatalf("claim %v", res)
		}
		if _, _, err := j.ReadReply(reply); err != nil {
			t.Fatal(err)
		}
		confirm, _ := j.WriteConfirm(nil, 0)
		if _, _, done, err := pj.ReadConfirm(confirm); err != nil || !done {
			t.Fatal(done, err)
		}
		if s.ConfirmJoin(pj, car) != JoinAccepted {
			t.Fatal("not attached")
		}
		q := s.pipe(7)
		if q == nil {
			t.Fatal("held join did not attach pipe 7")
			return
		}
		if q.mp.heldBy() != HoldPeer || maySend(q, false) {
			t.Fatal("a held join is not held from its first byte")
		}
		q.mp.statusQ = nil
		kinds, ids := pollAll(t, s, q)
		heldOnly(t, q, kinds, ids)
		if slices.Contains(kinds, wire.KindPipeAck) {
			t.Fatalf("held join's first record carried the snapshot: %v", kinds)
		}
	}
}

// The joiner's Hello says Status 2 for a held join, and carries no first
// batch.
func TestHoldJoinerHello(t *testing.T) {
	a := &attach{keepaliveLocal: true, recvStandby: true}
	if helloStatus(a) != join.StatusHeld {
		t.Fatal("held join without Status 2")
	}
	a.keepaliveLocal = false
	if helloStatus(a) != join.StatusStandby {
		t.Fatal("standby request lost")
	}
}

// H-6: an epoch offer goes on the pipes that are not held, never on a held
// one, on its first send or its repeats; the held pipe's wire carries only
// the S1a list.
func TestHoldNoEpochOnHeldPipe(t *testing.T) {
	s, a, p := heldPipes(t)
	a.mp.mode, p.mp.mode = join.Sealed, join.Sealed
	hold(t, s, p, true)
	pollAll(t, s, a)
	pollAll(t, s, p)
	s.mp.ep.list = []*epoch{{}}
	if err := s.AdvanceEpoch(); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if i > 0 {
			s.SetNow(s.now.Add(30 * Second))
			s.expirePathDeadlines(s.now)
		}
		p.mp.needPing, p.mp.pingSince = true, s.now
		kinds, ids := pollAll(t, s, p)
		heldOnly(t, p, kinds, ids)
		if slices.Contains(kinds, wire.KindSessionEpoch) {
			t.Fatalf("round %d: SESSION_EPOCH on the held pipe", i)
		}
		ak, _ := pollAll(t, s, a)
		if i == 0 && !slices.Contains(ak, wire.KindSessionEpoch) {
			t.Fatalf("the serving pipe sent no SESSION_EPOCH: %v", ak)
		}
	}
}

// A held join that waits for activation reports its hold only once the host
// releases it; a join the host refuses in BeforeActive reports none.
func TestHoldJoinEventFollowsActivation(t *testing.T) {
	for _, release := range []bool{true, false} {
		s, _ := statsMP()
		s.role, s.roleKnown = RoleInitiator, true
		s.peerSeen, s.bootSetup, s.mp.cap = true, true, 16
		s.feat.Multipath, s.feat.Hold = true, true
		su, _ := join.LookupSuite(join.SuiteAES)
		psk := make([]byte, 32)
		setTestKeys(s, su.ID, psk)
		j, err := join.NewJoiner(join.JoinerConfig{Suite: su, Group: testJoinGroup, Mode: join.Trusted, Framing: join.Stream, Locator: []byte("L"), PSK: psk})
		if err != nil {
			t.Fatal(err)
		}
		hello, err := j.WriteHello(nil, join.HelloPayload{Pipe: join.Pipe{ID: 7, Direction: 2, Status: join.StatusHeld}})
		if err != nil {
			t.Fatal(err)
		}
		h, _, err := join.ParseHello(hello, join.Stream)
		if err != nil {
			t.Fatal(err)
		}
		pj, res := s.OpenHello(h, FramingBytes, nil)
		if res != JoinAccepted {
			t.Fatalf("OpenHello %v", res)
		}
		car := Carrier{HasIn: true, HasOut: true, HoldActive: true}
		reply, res, _ := s.ClaimHello(pj, car, 0, 1<<20, &JoinWrite{})
		if res != JoinAccepted {
			t.Fatalf("claim %v", res)
		}
		if _, _, err := j.ReadReply(reply); err != nil {
			t.Fatal(err)
		}
		confirm, _ := j.WriteConfirm(nil, 0)
		if _, _, done, err := pj.ReadConfirm(confirm); err != nil || !done {
			t.Fatal(done, err)
		}
		if s.ConfirmJoin(pj, car) != JoinAccepted {
			t.Fatal("not attached")
		}
		holds := func() (n int) {
			for e, ok := s.PollEvent(); ok; e, ok = s.PollEvent() {
				if e.Kind == EvPipeHold && e.Pipe == 7 {
					n++
				}
			}
			return n
		}
		if n := holds(); n != 0 {
			t.Fatalf("%d EvPipeHold before activation", n)
		}
		if release {
			if !s.ReleaseActive(7) {
				t.Fatal("release refused")
			}
			if n := holds(); n != 1 {
				t.Fatalf("%d EvPipeHold after release, want 1", n)
			}
		} else {
			s.FailActive(7, "refused by host")
			if n := holds(); n != 0 {
				t.Fatalf("%d EvPipeHold for a refused join", n)
			}
		}
	}
}
