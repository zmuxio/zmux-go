package core

import (
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// BenchmarkDatagramNative exercises a complete native submission with a
// live ledger, round-robin over peer streams. Reuse the driver's output slice.
func BenchmarkDatagramNative(b *testing.B) {
	cfg := DefaultConfig()
	if err := cfg.ReserveReceive(); err != nil {
		b.Fatal(err)
	}
	ch := &testChannel{max: 1500, hasID: true}
	s, p := channelSessionWithConfig(b, cfg, ch, true)
	defer s.finishClose()
	var streams [120]*Stream
	for i := range streams {
		st := s.newStream(true, false)
		st.id, st.idSet, st.opened = uint64(4*i+1), true, true
		streams[i] = st
		s.streams[st.id] = st
	}
	payload := make([]byte, 1200)
	var out []ChannelOut
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for i := range b.N {
		if err := s.TrySendDatagram(streams[i%len(streams)], 0, payload, DatagramOptions{}, s.Now()); err != nil {
			b.Fatal(err)
		}
		out, _ = s.PollChannel(p.id, ch.use(), out[:0], s.now)
		if len(out) != 1 {
			b.Fatal("no output")
		}
		s.ChannelDone(out, s.now)
	}
}

// BenchmarkDatagramReceive includes transfer of a private copy to the caller.
func BenchmarkDatagramReceive(b *testing.B) {
	cfg := DefaultConfig()
	if err := cfg.ReserveReceive(); err != nil {
		b.Fatal(err)
	}
	s, _ := channelSessionWithConfig(b, cfg, nil, false)
	defer s.finishClose()
	st := s.newStream(true, false)
	payload := make([]byte, 1200)
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	b.ResetTimer()
	for range b.N {
		e, ok := s.retainReceivedDatagram(1, payload, nil)
		if !ok || !s.queueDatagram(st, e) {
			b.Fatal("refused")
		}
		if _, p, ok := s.RecvStreamDatagram(st); !ok || len(p) != len(payload) {
			b.Fatal("missing")
		}
	}
}

// BenchmarkDatagramDedup receives 100,000 packets per second twice, the
// second copy 20 ms later, and makes the report due every 25 ms.
func BenchmarkDatagramDedup(b *testing.B) {
	s, p := channelSession(b, nil, false)
	s.dgState()
	h := &p.feedback().received[0]
	const lag = 2000
	step := func(seq uint64) {
		if !s.duplicateDatagram(seq) {
			s.advanceDatagramWindow(seq)
			s.dg.window.set(seq, true)
		}
		s.datagramArrival(p, false, seq)
	}
	b.ReportAllocs()
	for i := range uint64(b.N) {
		s.SetNow(s.now.Add(10 * Microsecond))
		step(i)
		if i >= lag {
			step(i - lag)
		}
		if i%2500 == 2499 {
			s.makeDatagramReport(p.id, 0, h)
		}
	}
}

// BenchmarkDatagramFeedback tracks 100,000 packets per second over a
// 50 ms round trip with a report every 25 ms.
func BenchmarkDatagramFeedback(b *testing.B) {
	s, p := channelSession(b, nil, false)
	s.gates.DatagramAck = true
	const flight = 5000
	b.ReportAllocs()
	for i := range uint64(b.N) {
		s.SetNow(s.now.Add(10 * Microsecond))
		s.datagramDispatch(p, false, i)
		if i >= flight && i%2500 == 0 {
			s.onDatagramAck(&wire.DatagramAck{PipeID: p.id, Largest: i - flight, FirstRange: min(i-flight, 10000)})
		}
	}
}

// BenchmarkDatagramStanding sends through a standing queue of 60 packets
// that all carry a lifetime.
func BenchmarkDatagramStanding(b *testing.B) {
	cfg := DefaultConfig()
	cfg.DgramTarget = 0
	if err := cfg.ReserveReceive(); err != nil {
		b.Fatal(err)
	}
	s, _ := channelSessionWithConfig(b, cfg, &testChannel{max: 1500}, true)
	defer s.finishClose()
	payload := make([]byte, 1200)
	send := func() {
		s.SetNow(s.now.Add(10 * Microsecond))
		if err := s.TrySendDatagram(nil, 0, payload, DatagramOptions{TTL: Second, DeadlineMode: DatagramDeadlineAfter}, s.now); err != nil {
			b.Fatal(err)
		}
	}
	for range 60 {
		send()
	}
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	for b.Loop() {
		send()
		s.removeDatagram(s.dg.flows[nil], true)
	}
}

// queueDepths are standing depths of a per-stream queue: about 3,400
// one-byte entries fill a byte bound of 1 MiB.
var queueDepths = [...]int{64, 512, 3400}

func streamQueueSession(b *testing.B, native bool) (*Session, *Pipe, *Stream) {
	b.Helper()
	cfg := DefaultConfig()
	cfg.DgramTarget = 0
	cfg.DgramStreamSize, cfg.DatagramSendBytes = 2<<20, 2<<20
	var ch *testChannel
	if native {
		ch = &testChannel{max: 1500}
	}
	s, p := channelSessionWithConfig(b, cfg, ch, native)
	st := s.newStream(true, false)
	st.id, st.idSet, st.opened = 1, true, true
	s.streams[st.id] = st
	return s, p, st
}

// BenchmarkDatagramStreamQueue admits and dispatches through a standing
// per-stream queue, with and without a delay planned for each datagram.
func BenchmarkDatagramStreamQueue(b *testing.B) {
	for _, native := range []bool{true, false} {
		for _, shaped := range []bool{false, true} {
			for _, depth := range queueDepths {
				b.Run(fmt.Sprintf("native=%v/delay=%v/%d", native, shaped, depth), func(b *testing.B) {
					s, p, st := streamQueueSession(b, native)
					defer s.finishClose()
					if shaped {
						sh := &fallbackDelayShaper{delayShaper{delay: 10 * time.Microsecond}}
						if !s.ConfigureShaper(func(uint64, uint8, int) shaping.Shaper { return sh }, new(windowBudget(1, 0, 0, time.Second))) {
							b.Fatal("budget refused")
						}
					}
					payload := make([]byte, 200)
					send := func() {
						if err := s.TrySendDatagram(st, 0, payload, DatagramOptions{}, s.now); err != nil {
							b.Fatal(err)
						}
					}
					for range depth {
						send()
					}
					var out []ChannelOut
					batch := GetBatch()
					defer PutBatch(batch)
					poll := func() {
						if native {
							out, _ = s.PollChannel(p.id, p.chUse, out[:0], s.now)
							s.ChannelDone(out, s.now)
							return
						}
						batch.reset()
						if s.PollTransmit(p.id, 0, batch, 1500, s.now) {
							s.WriteDone(batch, batch.Len(), nil, s.now)
						}
					}
					// Every departure is replaced while the next delay runs. A
					// turn without a delay may dispatch more than one.
					sent := s.stats.DatagramsSent
					start := sent
					b.ReportAllocs()
					for b.Loop() {
						poll()
						for ; sent < s.stats.DatagramsSent; sent++ {
							send()
						}
						s.SetNow(s.now.Add(10 * Microsecond))
						poll()
					}
					b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(s.stats.DatagramsSent-start), "ns/datagram")
					if n := uint64(s.dg.sendCount) + s.stats.DatagramsSent - sent; n != uint64(depth) {
						b.Fatalf("depth %d, want %d", n, depth)
					}
				})
			}
		}
	}
}

// BenchmarkDatagramQueueExpiry keeps a standing queue in which every
// datagram outlives the previous one by a tick, and expires one per tick.
func BenchmarkDatagramQueueExpiry(b *testing.B) {
	for _, depth := range queueDepths {
		b.Run(strconv.Itoa(depth), func(b *testing.B) {
			s, p, st := streamQueueSession(b, true)
			defer s.finishClose()
			p.chUse.Room = 0
			options := DatagramOptions{Carrier: DatagramRequireNative, TTL: Duration(depth) * Microsecond, DeadlineMode: DatagramDeadlineAfter}
			step := func() {
				s.SetNow(s.now.Add(Microsecond))
				s.expireDatagramSends(s.now)
				if err := s.TrySendDatagram(st, 0, []byte{1}, options, s.now); err != nil {
					b.Fatal(err)
				}
			}
			for range depth {
				step()
			}
			b.ReportAllocs()
			for b.Loop() {
				step()
			}
		})
	}
}

// BenchmarkDatagramQueueDrop empties a full queue through one event. Every
// fourth datagram outlives the expiry.
func BenchmarkDatagramQueueDrop(b *testing.B) {
	for _, event := range []string{"expiry", "policy", "close"} {
		for _, depth := range queueDepths {
			b.Run(fmt.Sprintf("%s/%d", event, depth), func(b *testing.B) {
				for range b.N {
					b.StopTimer()
					s, p, st := streamQueueSession(b, true)
					p.chUse.Room = 0
					for i := range depth {
						options := DatagramOptions{Carrier: DatagramRequireNative, TTL: Second, DeadlineMode: DatagramDeadlineAfter}
						if i%4 == 0 {
							options.TTL = 2 * Second
						}
						if err := s.TrySendDatagram(st, 0, []byte{1}, options, s.now); err != nil {
							b.Fatal(err)
						}
						if event == "policy" && i%4 != 0 {
							f := s.dg.flows[st]
							f.queue[len(f.queue)-1].egress.policy = &PacketEgressPolicy{}
						}
					}
					b.StartTimer()
					switch event {
					case "expiry":
						s.SetNow(s.now.Add(Second))
						s.expireDatagramSends(s.now)
					case "policy":
						if err := s.SetPacketEgressPolicy(st, nil); err != nil {
							b.Fatal(err)
						}
					case "close":
						s.closeDatagramSends()
					}
					b.StopTimer()
					s.finishClose()
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*depth), "ns/datagram")
			})
		}
	}
}

// BenchmarkDatagramManyFlows keeps one datagram queued on each of many
// streams. A dispatch is followed by the next datagram of a stream. Under
// pressure nothing leaves and each admission evicts the oldest entry, a
// datagram or a capsule.
func BenchmarkDatagramManyFlows(b *testing.B) {
	for _, mode := range []string{"native", "record", "evict", "evict-capsule"} {
		for _, flows := range []int{64, 1024, 8192} {
			b.Run(fmt.Sprintf("%s/%d", mode, flows), func(b *testing.B) { benchManyFlows(b, mode, flows) })
		}
	}
}

func benchManyFlows(b *testing.B, mode string, flows int) {
	b.Helper()
	const size = 200
	native, evict := mode != "record", mode == "evict" || mode == "evict-capsule"
	cfg := DefaultConfig()
	cfg.DgramTarget = 0
	cfg.DatagramSendBytes = 16 << 20
	entries := flows
	if mode == "evict-capsule" {
		entries *= 2 // each stream also holds a committed one
	}
	if evict {
		cfg.DatagramSendBytes = entries * (size + sendEntryCost)
	}
	var ch *testChannel
	if native {
		ch = &testChannel{max: 1500}
	}
	s, p := channelSessionWithConfig(b, cfg, ch, native)
	defer s.finishClose()
	if evict {
		p.chUse.Room = 0
	}
	payload := make([]byte, size)
	streams := make([]*Stream, flows)
	send := func(st *Stream) {
		var err error
		if mode == "evict-capsule" {
			_, _, err = s.SendPacket(DatagramRequest{Stream: st, Payload: payload, At: s.now, Representation: CapsuleOnly, PacketMax: size}, false)
		} else {
			err = s.TrySendDatagram(st, 0, payload, DatagramOptions{}, s.now)
		}
		if err != nil {
			b.Fatal(err)
		}
	}
	for i := range streams {
		st := s.newStream(true, true)
		st.id, st.idSet, st.opened = uint64(4*i), true, true
		s.streams[st.id], streams[i] = st, st
		if mode == "evict-capsule" {
			s.EnablePacketStream(st, size)
			send(st)
		}
		send(st)
	}
	full := ch.use() // the carrier is full after every burst
	full.Room = 0
	var out []ChannelOut
	batch := GetBatch()
	defer PutBatch(batch)
	next, sent := 0, s.stats.DatagramsSent
	b.ReportAllocs()
	b.ResetTimer()
	start := sent
	for i := 0; i < b.N; {
		s.SetNow(s.now.Add(10 * Microsecond))
		switch {
		case evict:
			send(streams[next%flows])
			next, i = next+1, i+1
			continue
		case native:
			out, _ = s.PollChannel(p.id, ch.use(), out[:0], s.now)
			s.ChannelDone(out, s.now)
			s.PollChannel(p.id, full, nil, s.now)
		default:
			batch.reset()
			if s.PollTransmit(p.id, 0, batch, 1500, s.now) {
				s.WriteDone(batch, batch.Len(), nil, s.now)
			}
		}
		if sent == s.stats.DatagramsSent {
			b.Fatal("nothing sent")
		}
		for ; sent < s.stats.DatagramsSent; sent++ {
			send(streams[next%flows])
			next, i = next+1, i+1
		}
	}
	if !evict {
		b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(sent-start), "ns/datagram")
	}
	if n := s.dg.sendCount + s.dg.capsuleCount; n != entries {
		b.Fatalf("%d entries, want %d", n, entries)
	}
}
