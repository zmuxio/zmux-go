package core

import (
	"testing"
	"time"
)

// A request can reserve the only confirmed data lane for its copy
// while lane zero is still building the batch containing the request.
func TestLaneZeroBulkMigration(t *testing.T) {
	const rate = 2e6 // 16 Mbit/s
	const rtt = 500 * Millisecond
	fast := bulkWithRequests(t, rate, rtt, 100*Millisecond)
	slow := bulkWithRequests(t, rate, rtt, 200*Millisecond)
	if min(fast, slow) < 0.9*rate || max(fast, slow)-min(fast, slow) > 0.05*rate {
		t.Errorf("bulk goodput with 10 and 5 requests/s: %.2f and %.2f Mbit/s", fast*8e-6, slow*8e-6)
	}
}

func bulkWithRequests(t *testing.T, rate float64, rtt, period Duration) float64 {
	t.Helper()
	cfg := cwMPConfigs()
	for i := range cfg {
		cfg[i].Policy = PolicySessionAffinity
		cfg[i].ProbeJitter = 0
	}
	m := newCWSim(t, cfg, CarrierInfo{Lanes: true, LowWater: true, BatchBound: true}, rtt/2)
	m.seed([2]uint64{1, 2})
	a, b := m.end[0], m.end[1]
	defer a.finishClose()
	defer b.finishClose()
	a.greaseFirst, b.greaseFirst = false, false
	m.established()
	m.info = CarrierInfo{Lanes: true} // additional QUIC streams
	p := nonNil(a.pipe(0))
	p.out.sig = new(WriteSignal)
	bulk, err := a.TryOpen(false, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	a.SetPriority(bulk, 3, true)
	urgent, err := a.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	a.SetPriority(urgent, 0, false)

	sender := laneSender{pending: make(map[*outLane]laneWrite)}
	defer sender.discard(a)
	data := make([]byte, 256<<10)
	var dst *Stream
	var confirmed, moved Time
	var end uint64
	var got, base int
	const rounds = 8
	for elapsed := Duration(0); elapsed < 2*rounds*rtt; elapsed += Millisecond {
		m.now = m.now.Add(Millisecond)
		for i, s := range m.end {
			s.SetNow(m.now)
			m.deliver(i)
			if s.NextTimeout() <= m.now {
				s.HandleTimeout(m.now)
			}
			if s.Err() != nil {
				t.Fatal(s.Err())
			}
		}
		if dst == nil {
			dst, _ = b.TryAccept(false)
		}
		if dst != nil {
			n, _, err := b.Read(dst, data)
			if err != nil {
				t.Fatal(err)
			}
			got += n
		}
		if elapsed == rounds*rtt {
			base = got
		}
		if bulk.unsent() < uint64(len(data)) {
			if _, err := a.Write(bulk, data, false); err != nil {
				t.Fatal(err)
			}
		}
		if elapsed%period == 0 {
			if n, err := a.Write(urgent, data[:1], false); err != nil || n != 1 {
				t.Fatalf("request %d: %v", n, err)
			}
		}
		m.flush(1)
		m.carrier(0)
		if confirmed == 0 && len(p.out.lanes) > 1 && p.out.lanes[1].confirmed {
			lane, pos, ok := boundOn(p, bulk)
			if !ok || lane != 0 {
				t.Fatal("bulk was not bound to lane zero at confirmation")
			}
			confirmed, end = m.now, pos
		}
		sender.flush(m, rate)
		if confirmed != 0 && moved == 0 {
			lane, pos, ok := boundOn(p, bulk)
			if ok && lane == 0 && pos != end {
				t.Fatalf("lane zero extended the bulk binding from %d to %d", end, pos)
			}
			if ok && lane != 0 {
				if p.out.lanes[0].acked < end {
					t.Fatal("bulk moved before acknowledgement")
				}
				moved = m.now
			}
		}
	}
	if confirmed == 0 || moved == 0 || moved.Sub(confirmed) > 3*rtt || p.mp.redundantBytes == 0 {
		t.Errorf("confirmed at %d, moved at %d, copied %d bytes", confirmed, moved, p.mp.redundantBytes)
	}
	goodput := float64(got-base) * 1e9 / float64(rounds*rtt)
	t.Logf("requests every %v, bulk moved after %v, %.3f Mbit/s", time.Duration(period), time.Duration(moved.Sub(confirmed)), goodput*8e-6)
	return goodput
}

// Each writer waits for its batch to leave the shared serializer.
type laneSender struct {
	free    Time
	pending map[*outLane]laneWrite
}

type laneWrite struct {
	batch *Batch
	done  Time
}

func (w *laneSender) discard(s *Session) {
	for _, v := range w.pending {
		s.DiscardBatch(v.batch)
		PutBatch(v.batch)
	}
}

func (w *laneSender) flush(m *cwSim, rate float64) {
	s := m.end[0]
	p := nonNil(s.pipe(0))
	s.TakePollRequests()
	for _, l := range p.out.lanes {
		if l.lane != 0 && l.sig == nil {
			l.sig = new(WriteSignal)
			s.wakeLaneWriter(p, l)
		}
		if v, ok := w.pending[l]; ok {
			if v.done > m.now {
				continue
			}
			s.WriteDone(v.batch, v.batch.Len(), nil, m.now)
			PutBatch(v.batch)
			delete(w.pending, l)
		}
		if !s.ClaimWrite(0, l.lane, p.writeSignal(l)) {
			continue
		}
		b := GetBatch()
		if !s.PollTransmit(0, l.lane, b, DefaultBatch, m.now) {
			PutBatch(b)
			continue
		}
		w.free = max(w.free, m.now).Add(timeAt(uint64(b.Len()), rate))
		link := m.link(0, 0, l.lane)
		link.q = append(link.q, cwMsg{data: b.Flat(), at: w.free.Add(m.delay)})
		w.pending[l] = laneWrite{batch: b, done: w.free}
	}
}
