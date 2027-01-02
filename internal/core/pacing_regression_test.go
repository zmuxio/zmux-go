package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestPacingControl(t *testing.T) {
	s := capacitySession()
	s.ack = newAckState(s)
	p := s.pipes[0]
	l := s.limiterOf(p)
	if l == nil {
		t.Fatal("no limiter")
	}
	l.setRate(s.now, initialRate, true)
	l.tokens, l.hasTokens = 100, true
	send := func(data int) {
		var b Batch
		defer b.Discard()
		var w recWriter
		w.init(&b, FramingBytes, 16382, DefaultBatch)
		if !w.frame(200, false, func(dst []byte) []byte { return append(dst, make([]byte, 200)...) }) {
			t.Fatal("control did not fit")
		}
		if data > 0 && !w.stream(0, 0, make([]byte, data), pin{}, false, data) {
			t.Fatal("stream did not fit")
		}
		w.end()
		s.afterBatch(&w, p, p.out.lanes[0])
	}
	send(80)
	if l.tokens != 1 || s.paceRoom(p) == 0 {
		t.Errorf("mixed write left %v tokens", l.tokens)
	}
	send(97) // Two header bytes and two Size bytes, with one token left.
	if l.tokens != -100 {
		t.Errorf("data balance %v", l.tokens)
	}
	for range 128 {
		send(0)
	}
	if l.tokens != -100 || s.paceRoom(p) != 0 {
		t.Errorf("control changed debt to %v", l.tokens)
	}
	s.now = s.now.Add(Millisecond)
	if s.paceRoom(p) == 0 {
		t.Fatal("repaid debt still holds data")
	}
}

// A record DATAGRAM is application data even when it shares a write with control.
func TestPacingDatagram(t *testing.T) {
	s := capacitySession()
	s.ack = newAckState(s)
	p := s.pipes[0]
	l := s.limiterOf(p)
	if l == nil {
		t.Fatal("no limiter")
	}
	l.setRate(s.now, initialRate, true)
	l.tokens, l.hasTokens = 1, true
	var b Batch
	defer b.Discard()
	var w recWriter
	w.init(&b, FramingBytes, 16382, DefaultBatch)
	if !w.frame(1, false, func(dst []byte) []byte { return append(dst, 0) }) {
		t.Fatal("padding did not fit")
	}
	if ok, _ := w.datagram(dgramView{head: make([]byte, 98)}, nil, 16382, -1); !ok {
		t.Fatal("DATAGRAM copy did not fit")
	}
	w.end()
	s.afterBatch(&w, p, p.out.lanes[0])
	if l.tokens != -100 {
		t.Fatalf("balance %v, want one token less Size, type and 98 bytes", l.tokens)
	}
}

func TestPacingPrefix(t *testing.T) {
	s := capacitySession()
	a, p := newAckState(s), s.pipes[0]
	ol := p.out.lanes[0]
	b := Batch{recs: []recMark{{size: 998, eliciting: true}, {size: 998, eliciting: true}}}
	w := recWriter{b: &b, anyElic: true, elicEnd: 2000, framing: FramingBytes}
	for i := 1; i <= 20; i++ {
		at := Time(i * int(Millisecond))
		start := ol.pos
		ol.pos += 2000
		a.onSent(p, ol, start, &w, at, 0)
		ol.acked = start + 1000
		a.advanced(p, ol, wire.AckEntry{Position: ol.acked}, at.Add(Millisecond))
		ps := &p.out.snd
		if ps.cum != ol.acked || ps.samples.n != 1 || ps.samples.at(0).sent != at || p.path().re.measured {
			t.Fatalf("prefix %d: cum %d pending %d measured %v", i, ps.cum, ps.samples.n, p.path().re.measured)
		}
	}
}

func TestPacingTail(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		s := capacitySession()
		a, p := newAckState(s), s.pipes[0]
		ol := p.out.lanes[0]
		send := func(n uint64, elicit bool, at Time) {
			start := ol.pos
			ol.pos += n
			a.onSent(p, ol, start, &recWriter{anyElic: elicit, framing: FramingRecords}, at, 0)
		}
		ack := func(pos uint64, at Time) {
			ol.acked = pos
			a.advanced(p, ol, wire.AckEntry{Position: pos}, at)
		}
		send(100, true, 0)
		ack(100, Time(Millisecond))
		send(5000, true, Time(Millisecond))
		// Equal timestamps still denote distinct writes.
		send(1000, true, Time(10*Millisecond))
		send(100, false, Time(10*Millisecond))
		if unknown {
			send(100, false, Time(19*Millisecond))
		}
		ack(6200, Time(20*Millisecond))
		if p.path().re.measured {
			t.Errorf("tail proved a queue (unknown=%t)", unknown)
		}
		want := 10 * Millisecond
		if unknown {
			want = Millisecond
		}
		if p.rtt().latest != want {
			t.Errorf("RTT %v, want %v", p.rtt().latest, want)
		}
	}
}

func TestBlockedCrossing(t *testing.T) {
	s, p := channelSession(t, nil, false)
	st, err := s.lookupStream(streamID(0, true, s.role == RoleInitiator), true)
	if err != nil || st == nil {
		t.Fatal(st, err)
	}
	s.conn.rel, st.rcv.readOff = 1, 1
	frames := []wire.Frame{
		{Kind: wire.KindDataBlocked, Value: s.conn.adv},
		{Kind: wire.KindStreamDataBlocked, StreamID: st.id, Value: st.rcv.adv},
	}
	s.pend.maxData = true
	s.queueCtl(st, ctlMaxStreamData)
	publishReceiveCredit(s)
	if s.conn.adv <= frames[0].Value || st.rcv.adv <= frames[1].Value {
		t.Fatal("credit did not advance")
	}
	for _, f := range frames {
		limit := f.Value
		for _, report := range []struct {
			value  uint64
			repeat bool
		}{{0, false}, {0, true}, {limit, false}, {limit, true}, {limit - 1, true}, {limit, true}} {
			f.Value = report.value
			want := s.BudgetTokens()
			if report.repeat {
				want--
			}
			if e := s.dispatch(p, &f, Input{}); e != nil {
				t.Fatal(e)
			}
			if got := s.BudgetTokens(); got != want {
				t.Errorf("%v limit %d: budget %d, want %d", f.Kind, f.Value, got, want)
			}
		}
	}
}
