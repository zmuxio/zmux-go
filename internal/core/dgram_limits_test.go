package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// sendCharge and recvCharge are what n datagrams of payload bytes in all
// take of a byte bound.
func sendCharge(n, payload int) int       { return payload + n*sendEntryCost }
func recvCharge(n, payload uint64) uint64 { return payload + n*uint64(receiveEntryCost) }

// arrive runs a one-byte session DATAGRAM through the receive path and
// reports whether the application got it.
func arrive(t testing.TB, s *Session, p *Pipe, seq uint64) bool {
	t.Helper()
	data := append(varint.AppendVarint(nil, seq), 0, 1)
	if err := s.onDatagram(p, &wire.Frame{Data: data}, nil, false); err != nil {
		t.Fatal(err)
	}
	_, ok := s.RecvDatagram()
	return ok
}

// A 64 KiB burst of small packets fits every queue in both directions.
func TestDatagramBurstKeepsEveryPacket(t *testing.T) {
	const packets, size = 128, 512
	for _, stream := range []bool{false, true} {
		s, _ := channelSession(t, nil, false)
		var st *Stream
		if stream {
			st = s.newStream(true, true)
			st.id, st.idSet, st.opened = 0, true, true
			s.streams[0] = st
		}
		for range packets {
			if err := s.TrySendDatagram(st, 0, make([]byte, size), DatagramOptions{}, s.now); err != nil {
				t.Fatal(err)
			}
			e, ok := s.retainReceivedDatagram(0, make([]byte, size), nil)
			if !ok || !s.queueDatagram(st, e) {
				t.Fatal("arrival refused")
			}
		}
		if s.dg.sendCount != packets || s.stats.DatagramsDroppedSend != 0 {
			t.Errorf("stream %v: %d of %d queued to send", stream, s.dg.sendCount, packets)
		}
		if s.stats.DatagramsDroppedRecv != 0 {
			t.Errorf("stream %v: %d of %d arrivals dropped", stream, s.stats.DatagramsDroppedRecv, packets)
		}
	}
}

// At 100,000 packets per second a copy arrives thousands of packets after
// its original's path moved on. It still replaces a lost original, and a
// copy of a delivered original still counts as a duplicate.
func TestDuplicateAcrossPathDelay(t *testing.T) {
	s, p := channelSession(t, nil, false)
	const packets, lag = 30000, 5000 // 50 ms at 10 us per packet
	delivered := 0
	for i := range uint64(packets + lag) {
		s.SetNow(s.now.Add(10 * Microsecond))
		if i < packets && i%10 != 7 && arrive(t, s, p, i) {
			delivered++
		}
		if i >= lag && arrive(t, s, p, i-lag) {
			delivered++
		}
	}
	if delivered != packets || s.stats.DatagramStaleDropped != 0 {
		t.Fatalf("%d of %d delivered, %d stale", delivered, packets, s.stats.DatagramStaleDropped)
	}
}

// Acknowledgments cover every packet in flight, also when a round trip
// holds far more of them than the first allocation.
func TestDatagramHistoryCoversFlight(t *testing.T) {
	s, p := channelSession(t, nil, false)
	s.gates.DatagramAck = true
	const packets, flight, batch = 40000, 10000, 2500 // 100 ms and 25 ms
	for i := range uint64(packets) {
		s.SetNow(s.now.Add(10 * Microsecond))
		s.datagramDispatch(p, false, i)
		if i >= flight && i%batch == 0 {
			s.onDatagramAck(&wire.DatagramAck{PipeID: p.id, Largest: i - flight, FirstRange: i - flight})
		}
	}
	h := &p.datagramFeedback.sent[0]
	if want := uint64(packets - batch - flight + 1); h.acknowledged != want || h.rtt < 99*Millisecond {
		t.Fatalf("%d of %d acknowledged, RTT %v", h.acknowledged, want, h.rtt)
	}
}

// An explicit Duplicate is a request, not an estimate: every packet gets
// its copies for as long as the application asks. Only a configured limit
// lowers the number.
func TestDuplicateSustained(t *testing.T) {
	for limit, copies := range map[int]int{0: 2, 2: 1, 4: 2} {
		testDuplicateSustained(t, limit, copies)
	}
}

func testDuplicateSustained(t *testing.T, limit, copies int) {
	t.Helper()
	s, a, b, c := adaptiveDatagramPaths(t)
	s.cfg.DatagramCopyLimit = limit
	const packets = 2000
	for i := range packets {
		s.SetNow(s.now.Add(Millisecond))
		o := DatagramOptions{Copy: DatagramDuplicate, Copies: 3}
		if err := s.TrySendDatagram(nil, 0, make([]byte, 1000), o, s.now); err != nil {
			t.Fatal(err)
		}
		sent := 0
		for _, p := range []*Pipe{a, b, c} {
			out, _ := s.PollChannel(p.id, p.chUse, nil, s.now)
			sent += len(out)
			s.ChannelDone(out, s.now)
		}
		if sent != 1+copies {
			t.Fatalf("limit %d, packet %d: sent %d times", limit, i, sent)
		}
	}
	if s.stats.DatagramCopiesSent != uint64(copies*packets) || s.stats.DatagramCopyBudgetDropped != 0 {
		t.Fatalf("%d copies, %d refused", s.stats.DatagramCopiesSent, s.stats.DatagramCopyBudgetDropped)
	}
}

// The window follows the packets that arrived. One huge number moves it
// without growing it, and it shrinks again after the traffic.
func TestDedupWindowFollowsArrivals(t *testing.T) {
	s, p := channelSession(t, nil, false)
	w := func() int { return len(s.dg.window.blocks) }
	arrive(t, s, p, 0)
	arrive(t, s, p, varint.MaxVarint/2)
	if w() != dedupBaseBlocks || s.dg.window.low != varint.MaxVarint/2+1-s.dg.window.width {
		t.Fatalf("one number grew the window to %d blocks", w())
	}
	for i := range uint64(50000) {
		s.SetNow(s.now.Add(10 * Microsecond))
		arrive(t, s, p, varint.MaxVarint/2+1+i)
	}
	if got := s.dg.window.width; got < 50000 || got > 2*dedupPerArrival*50000 {
		t.Fatalf("50000 arrivals keep %d positions", got)
	}
	s.SetNow(s.now.Add(20 * Second))
	arrive(t, s, p, varint.MaxVarint/2+60000)
	if w() != dedupBaseBlocks || arrive(t, s, p, varint.MaxVarint/2+50000) {
		t.Fatalf("idle window keeps %d blocks or forgot a delivery", w())
	}
}

// A configured width holds from the first packets on, at any size.
func TestDedupWindowFixedWidth(t *testing.T) {
	s, p := channelSession(t, nil, false)
	s.cfg.DgramWindow = 20000
	arrive(t, s, p, 0)
	arrive(t, s, p, 30000)
	if !arrive(t, s, p, 10001) || arrive(t, s, p, 10001) || arrive(t, s, p, 10000) {
		t.Fatal("the window does not cover the configured width exactly")
	}
}

// Growth is paid for. A refusal keeps a correct narrow window and marks
// lost dispatch records, and the session returns every charge.
func TestDatagramEvidenceWithinBudget(t *testing.T) {
	const packets = 20000
	for _, funded := range []bool{true, false} {
		cfg := DefaultConfig()
		cfg.Budget = NewBudget(UnlimitedBudget)
		s, p := channelSessionWithConfig(t, cfg, nil, false)
		s.gates.DatagramAck = true
		s.dgState()
		idle := cfg.Budget.Used()
		if !funded {
			cfg.Budget.SetLimit(idle + 2<<10)
		}
		for i := range uint64(packets) {
			s.SetNow(s.now.Add(10 * Microsecond))
			s.datagramDispatch(p, false, i)
			s.advanceDatagramWindow(i)
			s.dg.window.set(i, true)
			s.recordDatagramArrival(&p.feedback().received[0], 2*i)
		}
		q, _ := s.DatagramQuality(p.id, false)
		if used := cfg.Budget.Used() - idle; used != s.observationBytes || used == 0 || !funded && used > 2<<10 {
			t.Fatalf("funded %v: %d charged of %d", funded, used, s.observationBytes)
		}
		if q.Incomplete == funded || funded && q.Tracking != packets {
			t.Fatalf("funded %v: %+v", funded, q)
		}
		if w := &s.dg.window; (w.width >= packets) != funded || !w.has(packets-1) || w.low+w.width < packets {
			t.Fatalf("funded %v: window of %d", funded, w.width)
		}
		s.Close(0, nil)
		s.finishClose()
		if cfg.Budget.Used() != 0 {
			t.Fatalf("funded %v: %d left after close", funded, cfg.Budget.Used())
		}
	}
}

// A lost packet does not hold the confirmed ones behind it, and leaving
// the history does not turn it into a delivery.
func TestDatagramHistoryRetiresWithCounts(t *testing.T) {
	s, p := channelSession(t, nil, false)
	s.gates.DatagramAck = true
	const packets = 300000 // 3 s
	for i := range uint64(packets) {
		s.SetNow(s.now.Add(10 * Microsecond))
		s.datagramDispatch(p, false, i)
		if i%2500 == 2499 { // the first packet of every 25 ms is lost
			s.onDatagramAck(&wire.DatagramAck{PipeID: p.id, Largest: i, FirstRange: 2498})
		}
	}
	h := &p.datagramFeedback.sent[0]
	q, _ := s.DatagramQuality(p.id, false)
	if q.Tracking != packets || q.Awaiting != packets/2500 || q.Arrived != packets-packets/2500 || q.Incomplete {
		t.Fatalf("%+v", q)
	}
	if h.entries.n > 150000 {
		t.Fatalf("%d records held", h.entries.n)
	}
}

// A path slower than the requested copies drops late copies and refuses
// no original.
func TestDuplicateOnSlowPathKeepsOriginals(t *testing.T) {
	s, a, b, _ := adaptiveDatagramPaths(t)
	s.pipes = s.pipes[:2]
	const packets = 5000
	for i := range packets {
		s.SetNow(s.now.Add(100 * Microsecond))
		if err := s.TrySendDatagram(nil, 0, make([]byte, 1000), DatagramOptions{Copy: DatagramDuplicate, Copies: 2}, s.now); err != nil {
			t.Fatal(err)
		}
		out, _ := s.PollChannel(a.id, a.chUse, nil, s.now)
		if len(out) != 1 {
			t.Fatalf("packet %d not sent", i)
		}
		s.ChannelDone(out, s.now)
		if i%10 == 0 { // a tenth of the rate
			if s.useDatagramCopy(b, true) != nil {
				s.countDatagramCopy(b, true)
			}
		}
	}
	st := &s.stats
	if st.DatagramsDroppedSend != 0 || st.DatagramCopyBudgetDropped == 0 || st.DatagramCopyPathDropped == 0 {
		t.Fatalf("originals dropped %d, copies evicted %d, late %d", st.DatagramsDroppedSend, st.DatagramCopyBudgetDropped, st.DatagramCopyPathDropped)
	}
}
