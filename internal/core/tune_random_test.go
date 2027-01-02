package core

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

// tuneReceiver consumes what a virtual link delivers before it updates
// credit in both scopes.
type tuneReceiver struct {
	s     Session
	st    Stream
	limit uint64 // the last one sent, whichever scope set it
}

func newTuneReceiver(w uint64) *tuneReceiver {
	r := &tuneReceiver{limit: w}
	r.s.cfg.Local.MaxStreamDataUni = w
	r.s.initConnWin = w
	r.s.conn.initRecv(w)
	r.st.rcv.window, r.st.rcv.adv = w, w
	return r
}

// receive returns the limit to send, if an update is due.
func (r *tuneReceiver) receive(now Time, n uint64, blocked bool) (uint64, bool) {
	s, c, b := &r.s, &r.s.conn, &r.st.rcv
	s.now = now
	c.recv += n
	b.highest += n
	b.arrived.end = b.highest
	b.readOff, c.rel, c.settled = b.highest, c.recv, c.recv
	if blocked {
		c.use.until, b.use.until = Never, Never
	}
	s.tuneRead(&r.st, n)
	c.adv, b.adv = s.nextReceiveCredit(), b.readOff+b.window
	limit := min(c.adv, b.adv)
	if limit-r.limit < updateThreshold(min(b.window, c.win)) && (!blocked || limit == r.limit) {
		return 0, false
	}
	r.limit = limit
	return limit, true
}

// rampReceiver is what the tuner is compared with. It knows each link and
// multiplies its window by factor a round trip after the link came and then
// once every round trip, until the window covers what the link takes.
type rampReceiver struct {
	factor, window, read, limit uint64
	next                        int
}

func (r *rampReceiver) advance(ms int, l *tuneLink, came bool) {
	switch {
	case came:
	case ms < r.next:
		return
	case r.window < l.need():
		r.window *= r.factor
	}
	r.next = ms + l.rtt
}

func (r *rampReceiver) receive(_ Time, n uint64, blocked bool) (uint64, bool) {
	r.read += n
	limit := r.read + r.window
	if limit == r.limit || !blocked && limit-r.limit < updateThreshold(r.window) {
		return 0, false
	}
	r.limit = limit
	return limit, true
}

type tuneEvent struct {
	at      int
	n       uint64
	blocked bool // sent with the last credit
}

// tuneLink offers service at fixed times, whatever the grants. At a
// millisecond tick a saturated sender fills a finite queue, then the token
// bucket drains it. Times are in milliseconds, the rate in bytes per one.
type tuneLink struct {
	rtt, forward, burst, depth int
	rate                       uint64
	tail                       float64
}

// need is a round trip of the link's service with its mean delays, and the
// burst that its queue lets through at once.
func (l *tuneLink) need() uint64 {
	return l.rate * uint64(l.rtt+min(l.burst, l.depth)+int(2*l.tail))
}

func randomTuneLink(g *rand.Rand) tuneLink {
	rtt := 1 + g.IntN(600)
	return tuneLink{
		rtt: rtt, forward: g.IntN(rtt + 1), burst: 1 + g.IntN(rtt),
		depth: 1 + g.IntN(4*rtt),
		rate:  uint64(math.Round(12.5 * math.Pow(1e4, g.Float64()))),
		tail:  g.Float64() * float64(rtt) / 4,
	}
}

// spread is a Pareto tail with finite mean, clipped to keep a rare outlier
// within the virtual run.
func (l *tuneLink) spread(g *rand.Rand) int {
	return int(min(2000, l.tail*(1/math.Sqrt(1-g.Float64())-1)))
}

// randomTuneRun returns the share of the offered service that the sender
// used over 24 s, with another link from some point on. ramp, if not nil,
// takes the place of the tuner.
func randomTuneRun(t *testing.T, seed uint64, ramp *rampReceiver) float64 {
	t.Helper()
	g := rand.New(rand.NewPCG(seed, seed^0x64ce))
	l := randomTuneLink(g)
	change, period, next, lossEnd, repair := 3000+g.IntN(6000), l.burst, 0, 0, 0
	r := newTuneReceiver(testWindow)
	least := Duration(l.rtt) * Millisecond
	r.s.SetCarrierMinRTT(least)
	credit, receive := r.limit, r.receive
	if ramp != nil {
		ramp.window, ramp.limit, receive = testWindow, credit, ramp.receive
	}
	var flight, updates []tuneEvent
	var bucket, offered, sent, placed, capacity uint64
	last, back := 0, 0
	for ms := range 24000 {
		if ms == change {
			l = randomTuneLink(g)
			// The minimum stays behind when the path became longer.
			r.s.SetCarrierMinRTT(min(least, Duration(l.rtt)*Millisecond))
			period, next = l.burst, ms
		}
		if ramp != nil {
			ramp.advance(ms, &l, ms == 0 || ms == change)
		}
		for len(updates) > 0 && updates[0].at <= ms {
			credit, updates = updates[0].n, updates[1:]
		}
		queue := uint64(l.depth) * l.rate
		placed = max(placed, min(credit, sent+queue))
		if ms == next {
			bucket = uint64(period) * l.rate
			offered = bucket
			next += period
		}
		service := min(offered, queue)
		offered -= service
		capacity += service
		if ms >= lossEnd && g.IntN(2000) == 0 {
			lossEnd = ms + 2 + g.IntN(12)
			repair = lossEnd + l.rtt
		}
		delay := l.spread(g)
		reverse := l.rtt - l.forward + l.spread(g)*l.forward/l.rtt
		if ms < lossEnd {
			delay += repair - ms
		}
		if n := min(placed-sent, bucket, queue); n != 0 {
			bucket -= n
			sent += n
			last = max(last, ms+l.forward+delay)
			flight = append(flight, tuneEvent{last, n, sent == credit})
		}
		for len(flight) > 0 && flight[0].at <= ms {
			e := flight[0]
			flight = flight[1:]
			if limit, ok := receive(Time(ms)*Time(Millisecond), e.n, e.blocked); ok {
				back = max(back, ms+reverse)
				updates = append(updates, tuneEvent{at: back, n: limit})
			}
		}
	}
	if sent == 0 || sent > capacity {
		t.Fatalf("seed %d: served %d of %d", seed, sent, capacity)
	}
	return 100 * float64(sent) / float64(capacity)
}

// The initial window costs service on any path until it has grown, more or
// less of it with the links drawn, so the tuner is compared with receivers
// that know each link, on the same ones. What its sender may have sent should
// at least triple per round trip (growthShare): on average it uses no less
// than a window that does. Where the round trip it knows is outdated it is
// slower, but the fifth percentile stays above that of a window that doubles,
// which is the pace of a sender's own slow start (RFC 9002).
func TestTuneRandom(t *testing.T) {
	skipUnderRace(t)
	const runs = 768
	var tuned, triples, doubles [runs]float64
	var sum, want float64
	for i := range uint64(runs) {
		seed := i * 0x9e3779b97f4a7c15 // spread over all seeds
		tuned[i] = randomTuneRun(t, seed, nil)
		triples[i] = randomTuneRun(t, seed, &rampReceiver{factor: 3})
		doubles[i] = randomTuneRun(t, seed, &rampReceiver{factor: 2})
		sum += tuned[i] / runs
		want += triples[i] / runs
	}
	slices.Sort(tuned[:])
	slices.Sort(doubles[:])
	low, wantLow := tuned[runs/20], doubles[runs/20]
	t.Logf("mean %.2f, tripling %.2f; p5 %.2f, doubling %.2f", sum, want, low, wantLow)
	if sum < want || low < wantLow {
		t.Error("the windows grow too slowly")
	}
}

// A moving receiver: every second or two the round trip and the rate
// change, arrivals spread over 200 ms, and the path fails for 2 s in 20.
// On average the tuner uses no less than a window that knows each link and
// triples every round trip.
func TestTuneMobile(t *testing.T) {
	const runs = 64
	var tuned, triples float64
	for i := range uint64(runs) {
		seed := i * 0x9e3779b97f4a7c15
		tuned += mobileTuneRun(seed, nil) / runs
		triples += mobileTuneRun(seed, &rampReceiver{factor: 3}) / runs
	}
	t.Logf("mean %.2f, tripling %.2f", tuned, triples)
	if tuned < triples {
		t.Error("the windows grow too slowly")
	}
}

// mobileTuneRun returns the share of the offered service that the sender
// used in a minute. ramp, if not nil, takes the place of the tuner.
func mobileTuneRun(seed uint64, ramp *rampReceiver) float64 {
	g := rand.New(rand.NewPCG(seed, 1))
	r := newTuneReceiver(testWindow)
	r.s.SetCarrierMinRTT(60 * Millisecond)
	credit, receive := r.limit, r.receive
	if ramp != nil {
		ramp.window, ramp.limit, receive = testWindow, credit, ramp.receive
	}
	var flight, updates []tuneEvent
	var sent, used, available uint64
	change, rtt, rate, last := 0, 60, 40, 0
	for ms := range 60000 {
		came := ms == change || ms == 0
		if ms == change {
			change, rtt, rate = ms+1000+g.IntN(1001), 60+g.IntN(191), 2+g.IntN(39)
		}
		if ramp != nil {
			ramp.advance(ms, &tuneLink{rtt: rtt, rate: uint64(rate * 125), tail: 50}, came)
		}
		spread := g.IntN(201)
		if ms >= 20000 && ms%20000 < 2000 {
			continue
		}
		for len(updates) > 0 && updates[0].at <= ms {
			credit, updates = updates[0].n, updates[1:]
		}
		capacity := uint64(rate * 125)
		available += capacity
		if n := min(credit-sent, capacity); n != 0 {
			used += n
			sent += n
			last = max(last, ms+rtt/2+spread)
			flight = append(flight, tuneEvent{last, n, sent == credit})
		}
		for len(flight) > 0 && flight[0].at <= ms {
			e := flight[0]
			flight = flight[1:]
			if limit, ok := receive(Time(ms)*Time(Millisecond), e.n, e.blocked); ok {
				updates = append(updates, tuneEvent{at: ms + (rtt+1)/2, n: limit})
			}
		}
	}
	return 100 * float64(used) / float64(available)
}
