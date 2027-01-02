package core

import (
	"bytes"
	"testing"
)

// tunePath is one bulk stream over a path that changes at change.
type tunePath struct {
	window       uint64 // initial stream window
	first, later Duration
	change, run  Duration
	rate         float64
	read, write  uint64   // bytes per millisecond the applications move, if set
	every        Duration // the reader only comes this often, if set
}

type tunePathResult struct {
	mbps         float64 // over the last two seconds
	peak, unread uint64  // largest window and unread data
}

func (c *tunePath) simulate(t *testing.T) (r tunePathResult) {
	t.Helper()
	cfg := cwConfigs()
	for i := range cfg {
		l := &cfg[i].Local
		l.InitialMaxData, l.MaxStreamDataBidiRem, l.MaxStreamDataBidiLoc = max(1<<20, c.window), c.window, c.window
		if err := cfg[i].ReserveReceive(); err != nil {
			t.Fatal(err)
		}
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords, LowWater: true, MinRTT: true}, c.first/2)
	m.seed([2]uint64{1, 2})
	m.established()
	links := [2]simLink{{rate: c.rate, delay: c.first / 2}, {rate: c.rate, delay: c.first / 2}}
	a, b := m.end[0], m.end[1]
	defer a.finishClose()
	defer b.finishClose()
	a.SetPipeCarrierMinRTT(0, c.first)
	b.SetPipeCarrierMinRTT(0, c.first)
	st, err := a.TryOpen(true, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	var dst *Stream
	data, read := make([]byte, 4<<20), make([]byte, 64<<10)
	batch := GetBatch()
	defer PutBatch(batch)
	const tick = 50 * Microsecond
	var got, before, sent uint64
	for el := Duration(0); el < c.run; el += tick {
		m.now = m.now.Add(tick)
		if el == c.change {
			links[0].delay, links[1].delay = c.later/2, c.later/2
		}
		if el == c.run-2*Second {
			before = got
		}
		budget := func(perMs uint64) uint64 {
			if perMs == 0 {
				return ^uint64(0)
			}
			return perMs * uint64(el/Millisecond+1)
		}
		for i, s := range m.end {
			s.SetNow(m.now)
			in, out := &links[i^1], &links[i]
			for len(in.q) > 0 && in.q[0].at <= m.now {
				receiveMessageTest(s, 0, 0, in.q[0].data, m.now)
				in.q = in.q[1:]
			}
			if s.NextTimeout() <= m.now {
				s.HandleTimeout(m.now)
			}
			if i == 0 {
				if left := budget(c.write); left > sent {
					n, _ := s.Write(st, data[:min(left-sent, uint64(len(data)))], false)
					sent += uint64(n)
					s.WaitWrite(st)
				}
			} else {
				if dst == nil {
					dst, _ = s.TryAccept(true)
				}
				r.unread = max(r.unread, s.conn.buffered)
				due := c.every == 0 || el%c.every == 0
				for left := budget(c.read); dst != nil && due && got < left; {
					n, _, err := s.Read(dst, read[:min(left-got, uint64(len(read)))])
					if err != nil {
						t.Fatal(err)
					}
					if n == 0 {
						break
					}
					got += uint64(n)
				}
			}
			for {
				q := uint64(out.queued(m.now))
				s.SetCarrierUnsent(0, 0, q, m.now)
				if q >= s.NotsentLowat(0) || !s.WantsWrite(0, 0) || !s.PollTransmit(0, 0, batch, DefaultBatch, m.now) {
					break
				}
				for _, msg := range batch.Messages() {
					out.send(m.now, bytes.Clone(msg))
				}
				s.WriteDone(batch, batch.Len(), nil, m.now)
			}
		}
		if dst != nil {
			r.peak = max(r.peak, dst.rcv.window)
		}
	}
	if dst == nil {
		t.Fatal("the stream never arrived")
	}
	r.mbps = float64(got-before) * 8 / 2e6
	return r
}

// A path that became longer gets its throughput back, whatever the initial
// window and however long ago the change was.
func TestTuneLongerPath(t *testing.T) {
	t.Parallel()
	const us, ms = Microsecond, Millisecond
	for _, c := range []struct {
		name string
		tunePath
		want float64 // Mbit/s
	}{
		{"unchanged", tunePath{window: 32 << 10, first: 10 * ms, later: 10 * ms, rate: 12.5e6}, 99},
		{"short", tunePath{window: 32 << 10, first: 100 * us, later: 100 * us, rate: 125e6}, 990},
		{"before-bulk", tunePath{window: 32 << 10, first: 100 * us, later: 100 * ms, rate: 12.5e6}, 99},
		{"10ms", tunePath{window: 32 << 10, first: 100 * us, later: 10 * ms, change: 2 * Second, rate: 12.5e6}, 99},
		{"100ms", tunePath{window: 32 << 10, first: 100 * us, later: 100 * ms, change: 2 * Second, rate: 12.5e6}, 99},
		{"both-scopes", tunePath{window: 1 << 20, first: 100 * us, later: 100 * ms, change: 2 * Second, rate: 12.5e6}, 99},
		{"10x", tunePath{window: 32 << 10, first: 10 * ms, later: 100 * ms, change: 2 * Second, rate: 12.5e6}, 99},
		{"fast", tunePath{window: 1 << 20, first: 100 * us, later: 100 * ms, change: 2 * Second, rate: 125e6}, 990},
		{"5s", tunePath{window: 256 << 10, first: 5 * Second, later: 5 * Second, run: 90 * Second, rate: 12.5e6}, 99},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.run = max(c.run, 10*Second)
			r := c.simulate(t)
			t.Logf("%.1f Mbit/s, window %d KiB", r.mbps, r.peak>>10)
			if r.mbps < c.want {
				t.Errorf("%.1f Mbit/s, want %.0f", r.mbps, c.want)
			}
		})
	}
}

// Large windows cost no memory with a reader that keeps up. One that is
// slower than the path keeps the window it has.
func TestTuneUnread(t *testing.T) {
	t.Parallel()
	const ms = Millisecond
	const rate = 12.5e6
	for _, c := range []struct {
		name string
		tunePath
		mbps   float64
		unread uint64
	}{
		{"fast-reader", tunePath{}, 99, 128 << 10},
		{"slow-reader", tunePath{read: 1600}, 12.7, 256 << 10},
		{"slow-writer", tunePath{write: 4000}, 31.9, 128 << 10},
		{"bursts", tunePath{every: 200 * ms}, 99, rate * 22 / 100},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.window, c.first, c.later, c.run, c.rate = 256<<10, 10*ms, 10*ms, 20*Second, rate
			r := c.simulate(t)
			t.Logf("%.1f Mbit/s, window %d KiB, unread %d KiB", r.mbps, r.peak>>10, r.unread>>10)
			if r.mbps < c.mbps || r.unread > c.unread {
				t.Errorf("%.1f Mbit/s, want %.1f, unread %d, want %d", r.mbps, c.mbps, r.unread, c.unread)
			}
		})
	}
}
