package zmuxhttp

import (
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"
)

func TestExchangeSlotRecovery(t *testing.T) {
	for _, down := range []bool{false, true} {
		l := newSlotLink(32768, 4, DefaultExchangePieceSize(false), 1, 1)
		l.down = down
		for _, mb := range []int{100, 1} {
			for range 128 {
				l.next(1, mb, false, false)
			}
		}
		for range 16 {
			l.next(100, 100, false, false)
		}
		target, base := l.target, l.base
		rate, n, _ := l.measure(100, 100, false, false)
		t.Logf("down=%t after 16 target=%d base=%v, %.3f Mbit/s mean=%d", down, target, base, rate, n)
		if rate < 90 || n > target+1 || target < 375000 || base < 99*time.Millisecond || base > 101*time.Millisecond {
			t.Fail()
		}
	}
}

func TestExchangeSlotQueue(t *testing.T) {
	l := newSlotLink(32768, 4, DefaultExchangePieceSize(false), 1, 1)
	end := l.now.Add(310 * time.Second)
	for l.now.Before(end) {
		l.next(1, 1, false, false)
	}
	t.Logf("base=%v target=%d", l.base, l.target)
	if l.base != time.Millisecond || l.target != 4096 {
		t.Fail()
	}
}

func TestExchangeShortFlightQueued(t *testing.T) {
	const limit = 64 << 10
	var s pieceSizing
	s.write = 16 << 10
	start := time.Unix(1, 0)
	s.delivered(limit, 4, limit, start.Add(-time.Second), start)
	n := s.size(limit, start)
	gap := time.Duration(n) * 8 * time.Microsecond
	// All four short pieces serialize back to back.
	for i := 1; i <= 4; i++ {
		s.delivered(n, 4, limit, start, start.Add(time.Duration(i)*gap))
	}
	now := start.Add(4 * gap)
	for i := 1; i <= 3; i++ {
		now = now.Add(limit * 8 * time.Microsecond)
		s.delivered(limit, 4, limit, start.Add(time.Duration(i)*gap), now)
	}
	if s.base != 0 || s.size(limit, now) >= n {
		t.Fatalf("busy flight: base=%v next=%d", s.base, s.target)
	}
}

func TestExchangeSlotWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &exClient{upLimit: 4, wake: make(chan struct{}, 1)}
		c.p.upPiece = DefaultExchangePieceSize(false)
		c.wc.L = &c.mu
		w := &exClientWriter{c}
		l := newSlotLink(32768, 4, c.p.upPiece, 1, 1)
		for _, n := range []int{256 << 10, 16 << 10} {
			buf := make([]byte, n)
			for range 8 {
				if _, err := w.Write(buf); err != nil {
					t.Fatal(err)
				}
				c.ups[0].buf.unref()
				c.ups = nil
			}
			l.write = c.sizing.write
			for range 16 {
				l.next(1, 10, false, false)
			}
			t.Logf("write=%d target=%d", n, l.target)
			if l.target != n/4 {
				t.Fail()
			}
		}
	})
}

func TestExchangeDownConcurrency(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, err := (&exCfg{AllowInsecure: true}).config().resolve(nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		var cid [exCIDLen]byte
		c := newExServer(&ExchangeHandler{p: p}, cid, newExKey(nil, cid[:]))
		w := &exServerWriter{c}
		defer w.Abort(nil)
		request := func(seq, ack uint64) {
			c.serveRequest(httptest.NewRecorder(), nil, &exReq{kind: exKindDown, seq: seq, ack: ack}, getExBuf(1), true)
		}
		for i := range uint64(4) {
			request(i, 0)
		}
		if c.slots != 4 {
			t.Fatal(c.slots)
		}
		data := make([]byte, p.downPiece)
		c.sizing.delivered(1, 4, p.downPiece, time.Now().Add(-100*time.Millisecond), time.Now())
		var elapsed time.Duration
		var total int
		for i := range uint64(24) {
			n := c.sizing.size(p.downPiece, time.Now())
			if _, err := w.Write(data[:n]); err != nil {
				t.Fatal(err)
			}
			request(4+i, 4+i)
			d := 100*time.Millisecond + time.Duration(n)*80
			time.Sleep(d)
			if i >= 16 {
				total += n
				elapsed += d
			}
		}
		rate := float64(total) * 8000 / float64(elapsed)
		t.Logf("slots=%d %.3f Mbit/s", c.slots, rate)
		if c.slots != 1 || rate < 40 {
			t.Fail()
		}
		request(31, 28)
		request(28, 27)
		if c.slots != 4 {
			t.Fatalf("reordered DOWN narrowed the active span to %d", c.slots)
		}
	})
}

func TestExchangeSlotTransitions(t *testing.T) {
	for _, down := range []bool{false, true} {
		for _, k := range []int{1, 2, 4} {
			for _, a := range slotPaths {
				l := newSlotLink(32768, k, DefaultExchangePieceSize(false), a[0], 1)
				l.down = down
				for range 64 {
					l.next(a[0], a[1], false, false)
				}
				for _, b := range slotPaths {
					next := *l
					ms, mb := b[0], b[1]
					// Allow outstanding requests to return before counting fresh replies.
					for range k + 16 {
						next.next(ms, mb, false, false)
					}
					bdp := ms * mb * 125
					want := max(32768, 9*bdp)
					if k > 1 {
						want = max(16384/k, (bdp+k-2)/(k-1))
					}
					want = min(want, l.limit)
					// A busy write floor can hide the fixed delay.
					hidden := k > 1 && want == 16384/k && next.base == 0
					if next.target < want || next.cost != 8000/float64(mb) || !hidden && next.base != time.Duration(ms)*time.Millisecond {
						t.Errorf("down=%t slots=%d %v -> %v: size=%d want=%d base=%v ns/byte=%g", down, k, a, b, next.target, want, next.base, next.cost)
					}
				}
			}
		}
	}
}

func TestExchangeSlotSuccessiveChanges(t *testing.T) {
	for _, down := range []bool{false, true} {
		l := newSlotLink(32768, 4, DefaultExchangePieceSize(false), 1, 1)
		l.down = down
		for range 2 {
			for _, path := range [][2]int{{1, 1}, {100, 100}, {1, 100}, {20, 1}, {1, 1000}, {300, 10}, {20, 1000}} {
				ms, mb := path[0], path[1]
				want := min(l.limit, max(4096, (ms*mb*125+2)/3))
				for i := 1; i <= 19+l.slots; i++ {
					l.next(ms, mb, false, false)
					if i >= 19 && l.target == want && (l.base == time.Duration(ms)*time.Millisecond || want == 4096 && l.base == 0) {
						break
					}
					if i == 19+l.slots {
						t.Fatalf("down=%t path=%v size=%d base=%v", down, path, l.target, l.base)
					}
				}
			}
		}
	}
}

func TestExchangeSizingAllocs(t *testing.T) {
	l := newSlotLink(32768, 4, DefaultExchangePieceSize(false), 1, 1)
	n := testing.AllocsPerRun(100, func() {
		for range 32 {
			l.offered(16384)
			l.next(1, 1, false, false)
		}
		for range 32 {
			l.next(100, 100, false, false)
		}
	})
	if n != 0 {
		t.Fatalf("allocations per pair of transitions: %g", n)
	}
}

func TestExchangeAlternatingWrites(t *testing.T) {
	c := &exClient{upLimit: 4, wake: make(chan struct{}, 1)}
	c.p.upPiece = DefaultExchangePieceSize(false)
	c.wc.L = &c.mu
	w := &exClientWriter{c}
	buf := make([]byte, 256<<10)
	for i := range 32 {
		n := len(buf)
		if i%2 == 1 {
			n = 16 << 10
		}
		if _, err := w.Write(buf[:n]); err != nil {
			t.Fatal(err)
		}
		c.ups[0].buf.unref()
		c.ups = nil
		if i >= 8 && c.sizing.write != len(buf) {
			t.Fatalf("write %d changed estimate to %d", i, c.sizing.write)
		}
	}
}

func TestExchangeParallelTrial(t *testing.T) {
	for _, down := range []bool{false, true} {
		l := newSlotLink(32768, 16, DefaultExchangePieceSize(false), 1, 42)
		l.down = down
		for range 512 {
			l.next(1, 1, false, false)
		}
		for range l.slots + 16 {
			l.next(300, 1000, false, false)
		}
		if l.target != l.limit {
			t.Fatalf("down=%t still sending %d-byte pieces", down, l.target)
		}
	}
}

func TestExchangeSlotNoiseSettles(t *testing.T) {
	l := newSlotLink(32768, 4, DefaultExchangePieceSize(false), 20, 42)
	l.noise = slotNoise{epoch: l.now, jitter: 20}
	for range 512 {
		l.next(20, 100, false, false)
	}
	l.noise = slotNoise{}
	for range 144 {
		l.next(20, 100, false, false)
	}
	if l.target > 2*((20*100*125+2)/3) {
		t.Fatalf("stale jitter allowance: size=%d", l.target)
	}
}

func TestExchangeSlotResize(t *testing.T) {
	l := newSlotLink(32768, 4, DefaultExchangePieceSize(false), 100, 42)
	l.down = true
	for _, k := range []int{4, 1, 4} {
		if !l.lastAck.IsZero() {
			l.now = l.lastAck
		}
		l.q = [16]slotFlight{}
		l.slots = k
		for range k + 16 {
			l.next(100, 100, false, false)
		}
		want := l.limit
		if k == 4 {
			want = (100*100*125 + 2) / 3
		}
		if l.target != want {
			t.Fatalf("slots=%d target=%d want=%d", k, l.target, want)
		}
	}
}

func TestExchangeSlotNoisyDrop(t *testing.T) {
	l := newSlotLink(32768, 4, DefaultExchangePieceSize(false), 300, 42)
	l.noise = slotNoise{epoch: l.now, jitter: 20}
	for range 512 {
		l.next(300, 1000, false, false)
	}
	for range l.slots + 16 {
		if l.next(20, 1, false, false) < l.limit {
			return
		}
	}
	t.Fatal("full-sized pieces persisted through a sustained slowdown")
}
