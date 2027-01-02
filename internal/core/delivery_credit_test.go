package core

import "testing"

// creditRig drives a session through its real write path: each poll runs
// the writer, hands the batch off and ends the write opportunity.
type creditRig struct {
	t *testing.T
	s *Session
}

func newCreditRig(t *testing.T) *creditRig {
	t.Helper()
	s, _ := multiSession(t, 65535, 0)
	s.ack = newAckState(s)
	s.SetNow(Time(Second))
	// Credit, not the startup flight, holds the data back.
	s.pipes[0].path().setRate(s.now, 1e9, true)
	return &creditRig{t: t, s: s}
}

// newCreditPaths is a rig of two pipes under the affinity policy.
func newCreditPaths(t *testing.T) (*creditRig, *Pipe, *Pipe) {
	t.Helper()
	s, p, q := quietWriterPipes()
	s.feat.Multipath = true
	s.cfg.Policy = PolicyAffinity
	s.conn.sendMax, s.loc[0].limit, s.peer.MaxStreamDataBidiRem = 1<<30, 10, 1<<30
	s.SetNow(Time(Second))
	return &creditRig{t: t, s: s}, p, q
}

func (r *creditRig) stream(n int) *Stream {
	r.t.Helper()
	st, err := r.s.TryOpen(true, nil, nil)
	if err != nil {
		r.t.Fatal(err)
	}
	r.write(st, n)
	return st
}

// control queues a record without stream data.
func (r *creditRig) control() {
	r.s.ping.outstanding, r.s.ping.want = 0, true
	r.s.wakeAllWriters()
}

func (r *creditRig) write(st *Stream, n int) {
	r.t.Helper()
	if got, err := r.s.Write(st, make([]byte, n), false); got != n || err != nil {
		r.t.Fatalf("wrote %d of %d, %v", got, n, err)
	}
}

// drain polls p until it has nothing to send.
func (r *creditRig) drain(p *Pipe) {
	r.t.Helper()
	b := GetBatch()
	defer PutBatch(b)
	for range 100 {
		if !r.s.PollTransmit(p.id, 0, b, DefaultBatch, r.s.now) {
			return
		}
		r.s.WriteDone(b, b.Len(), nil, r.s.now)
	}
	r.t.Fatal("the writer never went quiet")
}

// wantMoment drains p and checks whose moment its last write opportunity
// was.
func (r *creditRig) wantMoment(p *Pipe, credit bool) {
	r.t.Helper()
	r.drain(p)
	ps := &p.out.snd
	if got := ps.creditBubble == ps.so && ps.so != 0; got != credit {
		r.t.Fatalf("pipe %d: sent %d, credit moment %d, application moment %d; want credit %v",
			p.id, ps.so, ps.creditBubble, ps.appBubble, credit)
	}
	if !credit && ps.appBubble != ps.so {
		r.t.Fatalf("pipe %d: no moment at %d (application %d)", p.id, ps.so, ps.appBubble)
	}
}

func (r *creditRig) wantHeld(n int) {
	r.t.Helper()
	got := r.s.conn.creditHeld
	for _, p := range r.s.pipes {
		got += p.creditHeld
	}
	if got != n {
		r.t.Fatalf("%d streams counted as awaiting credit, want %d", got, n)
	}
}

// A write opportunity that ends with data waiting for stream or connection
// credit is the peer's, also after control records sent meanwhile; once
// credit arrives and the data is out, it is the application's again.
func TestCreditMoment(t *testing.T) {
	for _, conn := range []bool{false, true} {
		r := newCreditRig(t)
		s, p := r.s, r.s.pipes[0]
		if conn {
			s.conn.sendMax = 8 << 10
		} else {
			s.peer.MaxStreamDataBidiRem = 8 << 10
		}
		st := r.stream(32 << 10)
		r.wantMoment(p, true)
		app := p.out.snd.appBubble
		for range 3 {
			before := p.out.snd.so
			r.control()
			r.wantMoment(p, true)
			if p.out.snd.so == before {
				t.Fatal("no control record was sent")
			}
		}
		if p.out.snd.appBubble != app {
			t.Fatalf("conn %v: the application moment moved while data waited for credit", conn)
		}
		if conn {
			s.conn.sendMax = 1 << 30
			s.sched.releaseConnectionCredit()
		} else {
			r.wantHeld(1)
			s.onSendCredit(st, 1<<20)
		}
		r.wantHeld(0)
		r.wantMoment(p, false)
	}
}

// The stream limit holds back data only when a stream with buffered data
// waits for an identifier.
func TestCreditStreamLimit(t *testing.T) {
	r := newCreditRig(t)
	s, p := r.s, r.s.pipes[0]
	r.stream(100)
	r.drain(p)
	st := r.stream(0)
	s.loc[0].limit = s.loc[0].next
	st.openWant = true
	s.sched.ensure(st)
	r.control()
	r.wantMoment(p, false)
	r.write(st, 100)
	r.control()
	r.wantMoment(p, true)
	r.wantHeld(1)
	s.loc[0].limit++
	r.wantMoment(p, false)
	r.wantHeld(0)
}

// A stream awaiting credit marks the pipe it is bound to; one that may go
// on any pipe, and connection credit, mark every pipe.
func TestCreditMomentPerPipe(t *testing.T) {
	r, p, q := newCreditPaths(t)
	s := r.s
	s.peer.MaxStreamDataBidiRem = 8 << 10
	st := r.stream(32 << 10)
	r.drain(p)
	r.drain(q)
	if !st.snd.mps.bind.set {
		t.Fatal("the stream was not bound")
	}
	bound, other := p, q
	if st.snd.mps.bind.pipe == q.id {
		bound, other = q, p
	}
	if bound.creditHeld != 1 || other.creditHeld != 0 || s.conn.creditHeld != 0 {
		t.Fatalf("held on bound %d, other %d, any %d", bound.creditHeld, other.creditHeld, s.conn.creditHeld)
	}
	if !s.creditHolds(bound) || s.creditHolds(other) {
		t.Fatal("stream credit marked the wrong pipe")
	}
	s.SetPolicy(PolicySpreadETA)
	if s.conn.creditHeld != 1 || bound.creditHeld != 0 {
		t.Fatal("the count did not follow the lost binding")
	}
	if !s.creditHolds(bound) || !s.creditHolds(other) {
		t.Fatal("an unbound stream marks every pipe")
	}
	s.onSendCredit(st, 1<<20)
	r.wantHeld(0)
	s.conn.sendMax = s.conn.sent
	if !s.creditHolds(bound) || !s.creditHolds(other) {
		t.Fatal("connection credit marks every pipe")
	}
}

// Every end of a stream that awaits credit ends its count.
func TestCreditHoldEnds(t *testing.T) {
	for name, end := range map[string]func(*Session, *Stream){
		"reset":   func(s *Session, st *Stream) { s.Reset(st, 1) },
		"stopped": func(s *Session, st *Stream) { s.onStopSending(st, 1) },
		"adopted": func(s *Session, _ *Stream) {
			s.peer.MaxStreamDataBidiRem = 1 << 20
			s.earlyAdopt()
		},
		"closed": func(s *Session, _ *Stream) {
			s.CloseTransport(1)
			s.SetNow(s.now.Add(Second * 60))
			s.HandleTimeout(s.now)
		},
	} {
		r := newCreditRig(t)
		r.s.peer.MaxStreamDataBidiRem = 8 << 10
		st := r.stream(32 << 10)
		r.drain(r.s.pipes[0])
		r.wantHeld(1)
		end(r.s, st)
		if st.snd.creditHold != nil {
			t.Fatalf("%s: the stream still awaits credit", name)
		}
		r.wantHeld(0)
	}
}

// Redundant copies neither prove nor disprove a backlog: a batch of copies
// alone is a delivery to measure, and limits no window it falls in.
func TestCopiesLeaveDeliveryAlone(t *testing.T) {
	r, p, q := newCreditPaths(t)
	s := r.s
	st := r.stream(4 << 10)
	r.drain(p)
	r.drain(q)
	if !st.snd.mps.bind.set {
		t.Fatal("the stream was not bound")
	}
	to := p
	if st.snd.mps.bind.pipe == p.id {
		to = q
	}
	if !s.deliveryUnrestricted(to) {
		t.Fatal("the pipe itself is restricted")
	}
	s.cfg.ReplicaPercent = 100
	s.queueCopy(&to.mp.copyQ, &copyRec{st: st, end: st.snd.q.end})
	s.wakeAllWriters()
	r.drain(to)
	x := to.out.snd.samples.at(to.out.snd.samples.n - 1)
	if to.mp.redundantBytes == 0 || !x.stream || x.limits&limitRestricted != 0 {
		t.Fatalf("copied %d bytes, stream %v, limits %b", to.mp.redundantBytes, x.stream, x.limits)
	}
}

// What the carrier tells of its queue decides no load: data that waited all
// the time proves a backlog, unless the limiter held it back.
func TestDeliveryLoadOfAnyCarrier(t *testing.T) {
	for _, lowWater := range []bool{false, true} {
		r := newCreditRig(t)
		s, p := r.s, r.s.pipes[0]
		s.conn.sendMax, s.loc[0].limit, s.peer.MaxStreamDataBidiRem = 1<<30, 10, 1<<30
		p.out.lanes[0].info.LowWater = lowWater
		if s.blind(p) == lowWater {
			t.Fatal("not the carrier asked for")
		}
		r.stream(1 << 20)
		r.drain(p)
		ps := &p.out.snd
		if ps.samples.n < 2 {
			t.Fatalf("%d batches sent", ps.samples.n)
		}
		for i := range ps.samples.n {
			if x := ps.samples.at(i); !x.stream || s.deliveryLoad(x.limits, x.stream) != LoadBacklogged {
				t.Errorf("low-water mark %t, batch %d: stream %t, limits %b", lowWater, i, x.stream, x.limits)
			}
		}
	}
}
