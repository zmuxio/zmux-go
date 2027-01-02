package core

import (
	"bytes"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func TestRetainedRecovery(t *testing.T) {
	for _, tc := range []struct {
		name    string
		rate    int
		pause   Duration
		exclude bool
	}{{"slow", 64 << 10, 2300 * Millisecond, false}, {"pause", 8 << 20, 2300 * Millisecond, false}, {"exclude", 8 << 20, 0, true}} {
		t.Run(tc.name, func(t *testing.T) {
			m := newCWSim(t, cwMPConfigs(), CarrierInfo{Framing: FramingRecords}, 5*Millisecond)
			m.seed([2]uint64{15, 23})
			m.established()
			m.run(200*Millisecond, func() bool { return false })
			s := m.end[0]
			st, err := s.TryOpen(true, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			body := cwPayload(256<<10, 3)
			rd := cwReader{m: m, i: 1}
			start := m.now
			busy := start.Add(tc.pause)
			sent := 0
			for m.now < start.Add(12*Second) && !st.sendDone() {
				if sent < len(body) {
					n, _ := s.Write(st, body[sent:], true)
					sent += n
				}
				m.step()
				if tc.exclude && m.now == start.Add(Millisecond) {
					s.SetTopologyExclusion(0, true, false)
					if st.snd.mps.resend.len() == 0 {
						t.Fatal("no loss queued")
					}
					s.SetTopologyExclusion(0, false, false)
				}
				// Serialize only the records newly handed to the carrier this tick.
				q := m.link(0, 0, 0).q
				i := len(q)
				for i > 0 && q[i-1].at == m.now.Add(m.delay) {
					i--
				}
				for ; i < len(q); i++ {
					busy = maxT(busy, q[i].at).Add(Duration(len(q[i].data)) * Second / Duration(tc.rate))
					q[i].at = busy
				}
				rd.read()
			}
			if !tc.exclude && s.pipe(0).mp.suspects == 0 {
				t.Fatal("no suspicion")
			}
			if !bytes.Equal(rd.got, body) || !st.sendDone() || s.mp.retained != 0 {
				t.Fatalf("received %d, done %t, retained %d", len(rd.got), st.sendDone(), s.mp.retained)
			}
			if n := s.StreamInfo(st).BytesSent - uint64(len(body)); n != 0 || s.SessionStats().BytesReinjected != 0 {
				t.Fatalf("duplicate %d, reinjected %d", n, s.SessionStats().BytesReinjected)
			}
		})
	}
}

func TestRetainedRecoveryPartial(t *testing.T) {
	t.Run("no_copy", func(t *testing.T) { checkRetainedFailure(t, false) })
	t.Run("partial_copy", func(t *testing.T) { checkRetainedFailure(t, true) })
}

func checkRetainedFailure(t *testing.T, partial bool) {
	t.Helper()
	x := newPrefixReplay(t)
	s, p := x.sim.end[0], x.source
	body := cwPayload(8192, 7)
	s.SetTopologyExclusion(x.alt.id, true, false)
	p.mp.needPing = true
	probe := x.transmit(0, p.id)
	ack := p.out.lanes[0].pos
	if len(probe) == 0 {
		t.Fatal("no probe")
	}
	if n, err := s.Write(x.st, body, true); err != nil || n != len(body) {
		t.Fatal(n, err)
	}
	original := x.transmit(0, p.id)
	if !x.st.snd.finSent {
		t.Fatal("FIN not sent")
	}
	s.SetTopologyExclusion(x.alt.id, false, false)
	s.makeSuspect(p)
	m := x.st.snd.mps
	var copied [][]byte
	if partial {
		b := GetBatch()
		defer PutBatch(b)
		if !s.PollTransmit(x.alt.id, 0, b, 1024, x.sim.now) {
			t.Fatal("no partial copy")
		}
		for _, r := range b.Messages() {
			copied = append(copied, bytes.Clone(r))
		}
		s.WriteDone(b, b.Len(), nil, x.sim.now)
		if m.resend.total() == 0 || m.resend.total() >= x.st.snd.sent {
			t.Fatalf("no split: %d", m.resend.total())
		}
	}
	// Only the probe ahead of the original has arrived.
	for _, r := range probe {
		receiveMessageTest(x.sim.end[1], 0, 0, r, x.sim.now)
	}
	for _, id := range []uint64{p.id, x.alt.id} {
		for _, r := range x.transmit(1, id) {
			receiveMessageTest(s, id, 0, r, x.sim.now)
		}
	}
	if p.out.lanes[0].acked != ack {
		t.Fatal("probe not acknowledged")
	}
	x.arrive(x.alt.id, copied, x.sim.now)
	// The ACK covers none of the stream, so the proven pipe still repeats it.
	if p.mp.out != OutActive || !m.finResend || m.resend.total()+s.SessionStats().BytesReinjected != x.st.snd.sent {
		t.Fatalf("pending after recovery: %d FIN %t", m.resend.total(), m.finResend)
	}
	if partial {
		s.makeSuspect(p)
		if m.resend.total()+s.SessionStats().BytesReinjected != x.st.snd.sent {
			t.Fatal("resent the live copy")
		}
	}
	s.failPipe(p, wire.PipeFailed, nil)
	if !m.finResend || len(original) == 0 {
		t.Fatal("missing FIN")
	}
	rd := cwReader{m: x.sim, i: 1}
	x.sim.run(5*Second, func() bool { rd.read(); return x.st.sendDone() })
	if !x.st.sendDone() || !bytes.Equal(body, rd.got) || s.SessionStats().BytesReinjected != x.st.snd.sent {
		t.Fatalf("received %d reinjected %d of %d", len(rd.got), s.SessionStats().BytesReinjected, x.st.snd.sent)
	}
}

func TestRetainedRecoveryControl(t *testing.T) {
	x := newPrefixReplay(t)
	s, p := x.sim.end[0], x.source
	x.put(p, []byte{1})
	s.SetTopologyExclusion(x.alt.id, true, false)
	s.Reset(x.st, 42)
	x.transmit(0, p.id)
	if !x.st.snd.resetSent {
		t.Fatal("reset not sent")
	}
	s.makeSuspect(p)
	if x.st.ctl&ctlReset != 0 {
		t.Fatal("reset queued on its only carrier")
	}
	before := p.mp.pingsSent
	x.transmit(0, p.id)
	if p.mp.pingsSent == before {
		t.Fatal("probe suppressed")
	}
	s.SetTopologyExclusion(x.alt.id, false, false)
	x.transmit(0, x.alt.id)
	count := func(p *Pipe) int {
		l := p.out.lanes[0]
		n := 0
		for i := range l.log.n {
			if l.log.at(i).d.kind == dReset {
				n++
			}
		}
		return n
	}
	if count(p) != 1 || count(x.alt) != 1 {
		t.Fatalf("reset copies on source %d, alternative %d", count(p), count(x.alt))
	}
}
