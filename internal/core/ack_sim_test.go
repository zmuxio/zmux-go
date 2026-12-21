package core

import (
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// A virtual-clock simulation of two sessions over one carrier, the
// regression base of the acknowledgement rules and the carrier queue
// limiter. The reports run with ZMUX_ACK_SIM=1: TestAckSimMatrix sweeps
// link rate x RTT x traffic x carrier kind over ZMUX_ACK_SEEDS seeds (3)
// with delay jitter; ZMUX_ACK_ONLY limits it to one traffic mode,
// ZMUX_ACK_CASE="mode MB/s ms seed queueBound" runs one case, ZMUX_ACK_TRACE
// logs the sender's limiter every 50 ms and ZMUX_ACK_THR sets the
// receiver's zmux_ack_threshold.

// simLink is one direction of a carrier on a virtual clock: a serialising
// bottleneck of rate bytes per second, then a fixed delay.
type simLink struct {
	q     []simMsg
	arr   []simArr
	rate  float64
	delay Duration
	free  Time // when the bottleneck finishes what it holds
	// jitter: each message's delay gains a uniform extra in [0, jitter),
	// order kept.
	jitter Duration
	rnd    uint64
	// loss: a TCP below losing this share of its 1448-byte segments; a
	// message with a lost segment arrives one round trip (2 x delay) late
	// and holds back every message after it.
	loss  float64
	lrnd  uint64
	last  Time
	bytes uint64
	// window: a TCP below whose receive window stays at window bytes: a
	// message leaves only once the byte window bytes before its end
	// arrived and the acknowledgement of it returned (delay); 0: none.
	window uint64
	// From dropAt the bottleneck runs at dropRate; maxQueue is the largest
	// bottleneck queue (as delay) of a message sent at queueFrom or later.
	dropAt, queueFrom Time
	dropRate          float64
	maxQueue          Duration
}

type simArr struct {
	end uint64 // cumulative bytes through this message
	at  Time   // arrival
}

func (l *simLink) extra() Duration {
	if l.jitter <= 0 {
		return 0
	}
	l.rnd ^= l.rnd << 13
	l.rnd ^= l.rnd >> 7
	l.rnd ^= l.rnd << 17
	return Duration(l.rnd % uint64(l.jitter))
}

type simMsg struct {
	data []byte
	at   Time
}

func (l *simLink) send(now Time, b []byte) {
	l.bytes += uint64(len(b))
	start := max(l.free, now)
	if l.window > 0 && l.bytes > l.window {
		lim := l.bytes - l.window
		for len(l.arr) > 0 && l.arr[0].end < lim {
			l.arr = l.arr[1:]
		}
		if len(l.arr) > 0 {
			start = max(start, l.arr[0].at.Add(l.delay))
		}
	}
	rate := l.rate
	if l.dropAt > 0 && now >= l.dropAt {
		rate = l.dropRate
	}
	if l.queueFrom > 0 && now >= l.queueFrom {
		l.maxQueue = max(l.maxQueue, start.Sub(now))
	}
	l.free = start.Add(Duration(float64(len(b)) * 1e9 / rate))
	extraD := l.extra()
	if l.loss > 0 {
		segs := (len(b) + 1447) / 1448
		l.lrnd ^= l.lrnd << 13
		l.lrnd ^= l.lrnd >> 7
		l.lrnd ^= l.lrnd << 17
		if float64(l.lrnd%1e9)/1e9 < 1-math.Pow(1-l.loss, float64(segs)) {
			extraD += 2 * l.delay
		}
	}
	at := max(l.free.Add(l.delay+extraD), l.last)
	l.last = at
	l.q = append(l.q, simMsg{at: at, data: b})
	if l.window > 0 {
		l.arr = append(l.arr, simArr{end: l.bytes, at: at})
	}
}

// queued is the bytes waiting at the bottleneck.
func (l *simLink) queued(now Time) float64 {
	return max(float64(l.free.Sub(now)), 0) * l.rate / 1e9
}

// simEnd is one endpoint with its outbound link.
type simEnd struct {
	s    *Session
	out  *simLink
	info CarrierInfo
	acks int // PIPE_ACK frames sent
	recs int
}

// simCfg describes a carrier scenario.
type simCfg struct {
	maxRecord int     // carrier record bound; 0: none
	rate      float64 // bottleneck bytes/s
	rtt       Duration
	dur       Duration
	// Application-limited sender: appBytes every appEvery; 0: as fast as
	// the session allows.
	appBytes int
	appEvery Duration
	seed     uint64   // jitter seed; 0: no jitter
	jitter   Duration // link delay jitter with seed
	start    Duration // when the application starts writing
	// downRate is the server-to-client bottleneck; 0: rate.
	downRate float64
	// loss: segment loss of the TCP below both links (see simLink.loss).
	loss float64
	// downWindow: a TCP receive window on the server-to-client link.
	downWindow uint64
	// The client-to-server bottleneck drops to dropTo at dropAt; the result's
	// maxQueue is its largest queue from queueFrom on.
	dropAt, queueFrom Duration
	dropTo            float64
	queueBound        bool // the carrier bounds its queue (no limiter)
	// The server writes back on the same stream as fast as the session
	// allows: both directions of the one pipe are saturated.
	bidi bool
	// A multipath session on its one pipe (suspicion, path quality).
	multipath bool
	// oldPeer: the server predates zmux_ack_time (it does not send it), so
	// PIPE_ACK carries no ACK Time and the limiter has no forward delay.
	oldPeer bool
	// claim: the endpoints write as the driver does, whenever ClaimWrite
	// grants the writer a turn, not only when WantsWrite asks for one.
	claim   bool
	framing Framing
}

type simResult struct {
	srtt, minRTT Duration
	rate         float64 // sender's delivery-rate estimate
	goodput      float64 // bytes/s read by the receiver after warm-up
	acksPerSec   float64
	ackTime      bool // the client's session used ACK Time
	maxQueue     Duration
	recsPerSec   float64
	swin, cwin   uint64 // receiver's stream and session windows
	loop         Duration
	// The server's direction (bidi).
	revRate, revGoodput float64
}

func (r simResult) String() string {
	return fmt.Sprintf("srtt %v min_rtt %v R_p %.1f MB/s goodput %.1f MB/s PIPE_ACK %.0f/s records %.0f/s",
		time.Duration(r.srtt), time.Duration(r.minRTT), r.rate/1e6, r.goodput/1e6, r.acksPerSec, r.recsPerSec) + fmt.Sprintf(" win %dK/%dK loop %v", r.swin>>10, r.cwin>>10, time.Duration(r.loop)) + r.rev()
}

func (r simResult) rev() string {
	if r.revRate == 0 {
		return ""
	}
	return fmt.Sprintf(" | reverse R_p %.2f MB/s goodput %.2f MB/s", r.revRate/1e6, r.revGoodput/1e6)
}

func countAcks(rec []byte, syn wire.Syntax) (int, error) {
	n := 0
	for len(rec) > 0 {
		var f wire.Frame
		l, err := wire.DecodeFrameWith(wire.Parts{Head: rec}, &f, syn)
		if err != nil {
			return 0, err
		}
		if f.Kind == wire.KindPipeAck {
			n++
		}
		rec = rec[l:]
	}
	return n, nil
}

// flush writes everything the endpoint wants to write now.
func (e *simEnd) flush(now Time, sc simCfg) error {
	for range 1000 {
		if sc.queueBound && e.out.queued(now) >= 256<<10 {
			return nil
		}
		if sc.claim {
			sig := e.s.pipes[0].writeSignal(e.s.pipes[0].out.lanes[0])
			sig.Ready.Store(true)
			if !e.s.ClaimWrite(0, 0, sig) {
				return nil
			}
		} else if !e.s.WantsWrite(0, 0) {
			return nil
		}
		b := GetBatch()
		if !e.s.PollTransmit(0, 0, b, DefaultBatch, now) {
			PutBatch(b)
			return nil
		}
		if sc.framing == FramingRecords {
			for _, m := range b.Messages() {
				n, err := countAcks(m, e.s.syntax())
				if err != nil {
					PutBatch(b)
					return err
				}
				e.acks += n
				e.recs++
				e.out.send(now, append([]byte(nil), m...))
			}
		} else {
			all := b.Flat()
			for r := all; len(r) > 0; {
				size, n := varint.ConsumeVarint(r)
				acks, err := countAcks(r[n:n+int(size)], e.s.syntax())
				if err != nil {
					PutBatch(b)
					return err
				}
				e.acks += acks
				e.recs++
				r = r[n+int(size):]
			}
			e.out.send(now, all)
		}
		e.s.WriteDone(b, b.Len(), nil, now)
		PutBatch(b)
	}
	return errors.New("writer spins")
}

func (e *simEnd) deliver(now Time, in *simLink, sc simCfg) {
	for len(in.q) > 0 && in.q[0].at <= now {
		m := in.q[0].data
		in.q = in.q[1:]
		if sc.framing == FramingRecords {
			receiveMessageTest(e.s, 0, 0, m, now)
		} else {
			receiveTest(e.s, 0, 0, m, now)
		}
	}
}

// runSim sends one stream as fast as the session allows from client to
// server over sc and reports the client's estimates.
func runSim(t testing.TB, sc simCfg) simResult {
	t.Helper()
	info := CarrierInfo{Framing: sc.framing, LowWater: sc.queueBound, MaxRecord: sc.maxRecord}
	t0 := Time(Second)
	ccfg := DefaultConfig()
	scfg := DefaultConfig()
	scfg.Role, scfg.TransportRole = RoleResponder, RoleResponder
	if sc.multipath {
		mc := cwMPConfigs()
		ccfg, scfg = mc[0], mc[1]
	}

	if sc.bidi {
		// Many streams in the real workload: stream credit never binds.
		for _, c := range []*Config{&ccfg, &scfg} {
			c.Local.MaxStreamDataBidiLoc, c.Local.MaxStreamDataBidiRem = 64<<20, 64<<20
		}
	}
	if sc.oldPeer {
		scfg.Local.Has &^= wire.HasAckTime
	}
	if v := os.Getenv("ZMUX_ACK_THR"); v != "" {
		var thr uint64
		_, _ = fmt.Sscan(v, &thr)
		scfg.Local.Has |= wire.HasAckThreshold
		scfg.Local.AckThreshold = thr
	}
	up := &simLink{rate: sc.rate, delay: sc.rtt / 2}
	if sc.dropAt > 0 {
		up.dropAt, up.dropRate, up.queueFrom = t0.Add(sc.dropAt), sc.dropTo, t0.Add(sc.queueFrom)
	}
	down := &simLink{rate: sc.rate, delay: sc.rtt / 2}
	if sc.downRate > 0 {
		down.rate = sc.downRate
	}
	down.window = sc.downWindow
	up.loss, up.lrnd = sc.loss, 0x2545f4914f6cdd1d
	down.loss, down.lrnd = sc.loss, 0x9e3779b97f4a7c15
	if v := os.Getenv("ZMUX_ACK_SEED"); v != "" {
		// Another draw of the scenario: other losses and a later start.
		var seed uint64
		_, _ = fmt.Sscan(v, &seed)
		up.lrnd ^= seed * 0xbf58476d1ce4e5b9
		down.lrnd ^= seed * 0x94d049bb133111eb
		sc.start += Duration(seed%16) * 3 * Millisecond
	}
	if sc.seed != 0 {
		up.jitter, up.rnd = sc.jitter, sc.seed*0x9e3779b97f4a7c15|1
		down.jitter, down.rnd = sc.jitter, sc.seed*0xc2b2ae3d27d4eb4f|1
	}
	c := &simEnd{s: New(ccfg, t0), out: up, info: info}
	sv := &simEnd{s: New(scfg, t0), out: down, info: info}
	c.s.rng, sv.s.rng = schedulingRand(1), schedulingRand(2)
	var csig, ssig *WriteSignal
	if sc.claim {
		csig, ssig = new(WriteSignal), new(WriteSignal)
	}
	c.s.AttachBootstrap(info, info, csig)
	sv.s.AttachBootstrap(info, info, ssig)
	if sc.multipath {
		c.s.SetCarrierConn(0, new(int))
		sv.s.SetCarrierConn(0, new(int))
	}
	chunk := make([]byte, 256<<10)
	rbuf := make([]byte, 1<<20)
	var st, rs *Stream
	var read, readWarm, back, backWarm uint64
	var acksWarm, recsWarm int
	warm := t0.Add(sc.dur / 4)
	end := t0.Add(sc.dur)
	warmed := false
	now := t0
	nextApp := t0.Add(sc.start)
	nextTrace := t0
	for now < end {
		c.s.SetNow(now)
		sv.s.SetNow(now)
		if c.s.NextTimeout() <= now {
			c.s.HandleTimeout(now)
		}
		if sv.s.NextTimeout() <= now {
			sv.s.HandleTimeout(now)
		}
		c.deliver(now, down, sc)
		sv.deliver(now, up, sc)
		if c.s.Err() != nil || sv.s.Err() != nil {
			t.Fatalf("session failed: %v %v", c.s.Err(), sv.s.Err())
		}
		if st == nil && c.s.Established() && now >= t0.Add(sc.start) {
			var err error
			if st, err = c.s.TryOpen(true, nil, nil); err != nil {
				t.Fatal(err)
			}
		}
		if st != nil && sc.appBytes > 0 {
			for nextApp <= now {
				if _, err := c.s.Write(st, chunk[:sc.appBytes], false); err != nil {
					t.Fatal(err)
				}
				nextApp = nextApp.Add(sc.appEvery)
			}
		} else if st != nil {
			for {
				n, err := c.s.Write(st, chunk, false)
				if err != nil {
					t.Fatal(err)
				}
				if n < len(chunk) {
					break
				}
			}
		}
		if rs == nil {
			rs, _ = sv.s.TryAccept(true)
		}
		if rs != nil {
			for {
				n, _, err := sv.s.Read(rs, rbuf)
				if err != nil {
					t.Fatal(err)
				}
				if n == 0 {
					break
				}
				read += uint64(n)
			}
			for sc.bidi {
				n, err := sv.s.Write(rs, chunk, false)
				if err != nil {
					t.Fatal(err)
				}
				if n < len(chunk) {
					break
				}
			}
		}
		if st != nil && sc.bidi {
			for {
				n, _, err := c.s.Read(st, rbuf)
				if err != nil {
					t.Fatal(err)
				}
				if n == 0 {
					break
				}
				back += uint64(n)
			}
		}
		if err := c.flush(now, sc); err != nil {
			t.Fatalf("client flush at %v: %v", now, err)
		}
		if err := sv.flush(now, sc); err != nil {
			t.Fatalf("server flush at %v: %v", now, err)
		}
		if !warmed && now >= warm {
			warmed = true
			readWarm, acksWarm, recsWarm, backWarm = read, sv.acks, c.recs, back
		}
		if simTrace && now >= nextTrace {
			nextTrace = nextTrace.Add(50 * Millisecond)
			p := c.s.pipes[0]
			var credit uint64
			if st != nil {
				credit = st.snd.maxData - min64(st.snd.maxData, st.snd.sent)
			}
			l := p.out.snd.lim
			if l != nil {
				pp := c.s.limParams()
				if sc.bidi && rs != nil && sv.s.pipes[0].out.snd.lim != nil {
					q := sv.s.pipes[0]
					t.Logf("  rev R=%.2f in=%d srtt=%v min=%v mode=%d held=%v upq=%.0f downq=%.0f credit=%d conn=%d room=%d", q.out.snd.re.value()/1e6, sv.s.limInFlight(q),
						time.Duration(q.rtt().smoothed), time.Duration(q.rtt().min), q.out.snd.lim.mode, q.out.snd.lim.held, up.queued(now), down.queued(now),
						rs.snd.maxData-min64(rs.snd.maxData, rs.snd.sent), sv.s.conn.sendMax-sv.s.conn.sent, sv.s.paceRoom(q))
				}
				t.Logf("lo=%.2f base=%v cap=%d tok=%.0f min=%v t=%v R=%.1f in=%d mode=%d held=%v srtt=%v credit=%d conn=%d read=%d acks=%d sent=%d room=%d ww=%v rel=%v", p.out.snd.re.lo/1e6, time.Duration(l.baseD), l.cap(p.out.snd.re.value(), p.rtt().smoothed, &pp), l.tokens, time.Duration(p.rtt().min),
					time.Duration(now.Sub(t0)), p.out.snd.re.value()/1e6, c.s.limInFlight(p), l.mode, l.held,
					time.Duration(p.rtt().smoothed), credit, c.s.conn.sendMax-c.s.conn.sent, read, sv.acks, up.bytes, c.s.paceRoom(p), c.s.WantsWrite(0, 0), time.Duration(l.release-now))
			}
		}
		next := now.Add(50 * Microsecond)
		// An application write due before establishment has to wait for
		// carrier progress. A past nextApp would reduce each step to 1 ns.
		if sc.appBytes > 0 && nextApp > now {
			next = minT(next, nextApp)
		}
		next = minT(next, c.s.NextTimeout())
		next = minT(next, sv.s.NextTimeout())
		if len(up.q) > 0 {
			next = minT(next, up.q[0].at)
		}
		if len(down.q) > 0 {
			next = minT(next, down.q[0].at)
		}
		now = max(next, now+1)
	}
	p := c.s.pipes[0]
	r := p.rtt()
	secs := float64(sc.dur-sc.dur/4) / 1e9
	res := simResult{srtt: r.smoothed, minRTT: r.min, rate: p.out.snd.re.value(),
		goodput: float64(read-readWarm) / secs, acksPerSec: float64(sv.acks-acksWarm) / secs,
		recsPerSec: float64(c.recs-recsWarm) / secs, cwin: sv.s.conn.win, loop: sv.s.tn.loopMin.v,
		ackTime: c.s.feat.AckTime, maxQueue: up.maxQueue}
	if rs != nil {
		res.swin = rs.rcv.window
	}
	if sc.bidi {
		res.revRate = sv.s.pipes[0].out.snd.re.value()
		res.revGoodput = float64(back-backWarm) / secs
	}
	return res
}

var simTrace = os.Getenv("ZMUX_ACK_TRACE") != ""

var simScenarios = []struct {
	name string
	sc   simCfg
}{
	// A message carrier paced by the limiter, a record just under the
	// threshold per message.
	{"messages-65525", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 200e6, rtt: 2 * Millisecond, dur: 3 * Second}},
	{"messages-16k", simCfg{framing: FramingRecords, maxRecord: 16384, rate: 200e6, rtt: 2 * Millisecond, dur: 3 * Second}},
	{"messages-65525-rtt20", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 20 * Millisecond, dur: 3 * Second}},
	// A message carrier that never refuses a write (WebSocket over TCP) on a
	// long path: R_p must leave its initial 1 MB/s.
	{"messages-rtt200", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 200 * Millisecond, dur: 20 * Second}},
	{"messages-rtt200-5MB", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 5e6, rtt: 200 * Millisecond, dur: 20 * Second}},
	// Both directions of the pipe saturated on a message carrier that
	// never refuses a write: each direction's PIPE_ACK waits behind the
	// other direction's data. With a slow reverse bottleneck the slow
	// sender's queue delays the fast direction's acknowledgements.
	{"bidi-rtt200", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 200 * Millisecond, dur: 20 * Second, bidi: true}},
	{"bidi-rtt200-2MB", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, downRate: 2e6, rtt: 200 * Millisecond, dur: 30 * Second, bidi: true}},
	{"mp-bidi-rtt200", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 200 * Millisecond, dur: 20 * Second, bidi: true, multipath: true}},
	{"bidi-rtt200-win109k", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, downWindow: 109184, rtt: 200 * Millisecond, dur: 30 * Second, bidi: true}},
	{"claim-mp-bidi-rtt200", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 200 * Millisecond, dur: 20 * Second, bidi: true, multipath: true, claim: true}},
	{"claim-mp-bidi-rtt200-2MB", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, downRate: 2e6, rtt: 200 * Millisecond, dur: 30 * Second, bidi: true, multipath: true, claim: true}},
	{"claim-mp-bidi-rtt200-545k", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, downRate: 545e3, rtt: 200 * Millisecond, dur: 30 * Second, bidi: true, multipath: true, claim: true}},
	{"loss1-rtt50", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 50 * Millisecond, dur: 20 * Second, loss: 0.01}},
	{"loss1-rtt200", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 200 * Millisecond, dur: 30 * Second, loss: 0.01}},
	{"loss1-bidi-rtt50", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 50 * Millisecond, dur: 20 * Second, loss: 0.01, bidi: true, multipath: true, claim: true}},
	{"loss1-bidi-rtt200", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 200 * Millisecond, dur: 30 * Second, loss: 0.01, bidi: true, multipath: true, claim: true}},
	{"loss01-bidi-rtt200", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 200 * Millisecond, dur: 30 * Second, loss: 0.001, bidi: true, multipath: true, claim: true}},
	{"claim-mp-bidi-rtt200-win109k", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, downWindow: 109184, rtt: 200 * Millisecond, dur: 30 * Second, bidi: true, multipath: true, claim: true}},
	// Application-limited senders on a message carrier: a 60 KiB message
	// every 30 ms (a media stream), 4 KiB every 10 ms (interactive).
	{"app-60k/30ms", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 200e6, rtt: 2 * Millisecond, dur: 3 * Second,
		appBytes: 60 << 10, appEvery: 30 * Millisecond}},
	{"app-4k/10ms", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 200e6, rtt: 2 * Millisecond, dur: 3 * Second,
		appBytes: 4 << 10, appEvery: 10 * Millisecond}},
	{"app-4k/40ms", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 200e6, rtt: 2 * Millisecond, dur: 3 * Second,
		appBytes: 4 << 10, appEvery: 40 * Millisecond}},
	{"trace", simCfg{framing: FramingBytes, rate: 50e6, rtt: 20 * Millisecond, dur: 2 * Second}},
	// A byte stream paced by the limiter.
	{"bytes-paced", simCfg{framing: FramingBytes, rate: 200e6, rtt: 2 * Millisecond, dur: 3 * Second}},
	// A TCP-like byte stream bounding its own queue.
	{"bytes-queue-bound", simCfg{framing: FramingBytes, queueBound: true, rate: 200e6, rtt: 2 * Millisecond, dur: 3 * Second}},
}

// TestAckSimReport prints the scenarios' estimates (ZMUX_ACK_SIM=1).
func TestAckSimReport(t *testing.T) {
	if os.Getenv("ZMUX_ACK_SIM") == "" {
		t.Skip("set ZMUX_ACK_SIM=1")
	}
	for _, c := range simScenarios {
		if o := os.Getenv("ZMUX_ACK_ONLY"); o != "" && o != c.name {
			continue
		}
		t.Logf("%-22s %v", c.name, runSim(t, c.sc))
	}
}

// simModes are the traffic patterns of the matrix.
var simModes = []struct {
	set  func(*simCfg)
	name string
}{
	{name: "bulk", set: func(c *simCfg) { c.framing = FramingBytes }},
	{name: "app-4k/10ms", set: func(c *simCfg) { c.framing = FramingBytes; c.appBytes, c.appEvery = 4<<10, 10*Millisecond }},
	{name: "app-60k/30ms", set: func(c *simCfg) {
		c.framing, c.maxRecord = FramingRecords, 65525
		c.appBytes, c.appEvery = 60<<10, 30*Millisecond
	}},
	{name: "msg-64k", set: func(c *simCfg) { c.framing, c.maxRecord = FramingRecords, 65525 }},
}

// TestAckSimMatrix sweeps link rate x RTT x traffic x carrier kind over
// several seeds (ZMUX_ACK_SIM=1; ZMUX_ACK_SEEDS, default 3).
func TestAckSimMatrix(t *testing.T) {
	if os.Getenv("ZMUX_ACK_SIM") == "" {
		t.Skip("set ZMUX_ACK_SIM=1")
	}
	seeds := 3
	if v := os.Getenv("ZMUX_ACK_SEEDS"); v != "" {
		_, _ = fmt.Sscan(v, &seeds)
	}
	for _, qb := range []bool{false, true} {
		for _, m := range simModes {
			if o := os.Getenv("ZMUX_ACK_ONLY"); o != "" && o != m.name {
				continue
			}
			for _, rate := range []float64{5e6, 20e6, 50e6, 200e6} {
				for _, rtt := range []Duration{1, 10, 20, 80} {
					var line strings.Builder
					minG, maxG := 1e18, 0.0
					for seed := 1; seed <= seeds; seed++ {
						sc := simCfg{queueBound: qb, rate: rate, rtt: rtt * Millisecond, dur: 4 * Second,
							seed: uint64(seed), jitter: Duration(seed-1) * 150 * Microsecond,
							start: Duration(seed-1) * 7 * Millisecond}
						m.set(&sc)
						r := runSim(t, sc)
						minG, maxG = min(minG, r.goodput), max(maxG, r.goodput)
						_, _ = fmt.Fprintf(&line, " | srtt %5.1f min %5.1f R %6.1f G %6.1f ack %4.0f",
							float64(r.srtt)/1e6, float64(r.minRTT)/1e6, r.rate/1e6, r.goodput/1e6, r.acksPerSec)
					}
					t.Logf("qb=%-5v %-12s %3.0fMB/s %2dms G[%6.1f..%6.1f]%s", qb, m.name, rate/1e6, rtt, minG/1e6, maxG/1e6, line.String())
				}
			}
		}
	}
}

// TestAckSimOne runs one case (ZMUX_ACK_CASE="mode rateMB rttms seed").
func TestAckSimOne(t *testing.T) {
	v := os.Getenv("ZMUX_ACK_CASE")
	if v == "" {
		t.Skip("set ZMUX_ACK_CASE")
	}
	var mode string
	var rate float64
	var rtt, seed int
	var qb bool
	_, _ = fmt.Sscan(v, &mode, &rate, &rtt, &seed, &qb)
	sc := simCfg{queueBound: qb, rate: rate * 1e6, rtt: Duration(rtt) * Millisecond, dur: 4 * Second,
		seed: uint64(seed), jitter: Duration(seed-1) * 150 * Microsecond, start: Duration(seed-1) * 7 * Millisecond}
	for _, m := range simModes {
		if m.name == mode {
			m.set(&sc)
		}
	}
	t.Logf("%v", runSim(t, sc))
}

// A carrier paced by the limiter carries a bulk transfer at the link rate
// on a long path: the pacing deadline must not move with the events that
// read it (pacing then degenerates to bursts released by acknowledgements,
// 3 to 7 of 50 MB/s).
func TestAckSimPacedBulkFillsLink(t *testing.T) {
	t.Parallel()
	for _, rtt := range []Duration{10, 80} {
		sc := simCfg{framing: FramingBytes, rate: 20e6, rtt: rtt * Millisecond, dur: 3 * Second}
		if r := runSim(t, sc); r.goodput < 0.95*sc.rate {
			t.Fatalf("rtt %d ms: %v", rtt, r)
		}
	}
}

// A sparse record below the threshold is acknowledged at once (MULTIPATH.md
// Section 6.3 rule 2a): the smoothed and the minimum RTT are the path's, not
// the path's plus zmux_max_ack_delay.
func TestAckSimSparseRecordRTT(t *testing.T) {
	sc := simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 10 * Millisecond, dur: 2 * Second,
		appBytes: 4 << 10, appEvery: 40 * Millisecond}
	r := runSim(t, sc)
	if r.minRTT > 11*Millisecond || r.srtt > 12*Millisecond {
		t.Fatalf("%v", r)
	}
}

// A pipe loaded in both directions on a carrier that never refuses a write
// leaves its initial R_p when its writer is given turns as the driver gives
// them: arriving data wakes the writer while the limiter holds the pipe,
// and such an empty turn is no application-limited moment (marking one
// left every byte in flight in a bubble, so no bottleneck sample ever
// moved R_p off 1 MB/s and the transfer ran at in-flight cap over an RTT
// stretched by the reverse queue).
func TestAckSimHeldTurnsKeepSamples(t *testing.T) {
	t.Parallel()
	sc := simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 200 * Millisecond, dur: 20 * Second,
		bidi: true, multipath: true, claim: true}
	if r := runSim(t, sc); r.goodput < 0.85*sc.rate || r.revGoodput < 0.85*sc.rate {
		t.Fatalf("%v", r)
	}
}

// TestAckSimReverseDelayIsNotAQueue: acknowledgements that wait behind the
// peer's data (a slow reverse bottleneck, a small reverse TCP window) or
// behind loss repair on the reverse path stretch the RTT without any queue
// of the pipe's own. The limiter takes the forward delay from PIPE_ACK's ACK
// Time and widens its in-flight cap by the reverse excess; counting that
// delay as a forward queue held these pipes to 0.7 to 19 of 50 MB/s.
func TestAckSimReverseDelayIsNotAQueue(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name string
		sc   simCfg
		min  float64
	}{
		{"reverse 2 MB/s", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, downRate: 2e6, rtt: 200 * Millisecond, dur: 30 * Second, bidi: true}, 0.85},
		{"reverse window 109 KB", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, downWindow: 109184, rtt: 200 * Millisecond, dur: 30 * Second, bidi: true}, 0.85},
		{"multipath, reverse 545 kB/s", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, downRate: 545e3, rtt: 200 * Millisecond, dur: 30 * Second, bidi: true, multipath: true, claim: true}, 0.75},
		{"1 % loss both ways, 50 ms", simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 50 * Millisecond, dur: 20 * Second, loss: 0.01, bidi: true, multipath: true, claim: true}, 0.8},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			if r := runSim(t, c.sc); r.goodput < c.min*c.sc.rate {
				t.Fatalf("%v", r)
			}
		})
	}
}

// TestAckSimPeerWithoutAckTime: with a peer that does not send zmux_ack_time
// (an endpoint that predates it) neither endpoint uses ACK Time: PIPE_ACK
// keeps its earlier encoding both ways, which each side decodes, and the
// limiter runs without a forward delay, as it did before ACK timing.
func TestAckSimPeerWithoutAckTime(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		multipath bool
	}{{"plain", false}, {"multipath", true}} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			sc := simCfg{framing: FramingRecords, maxRecord: 65525, rate: 50e6, rtt: 200 * Millisecond, dur: 20 * Second,
				bidi: true, multipath: tc.multipath, claim: tc.multipath, oldPeer: true}
			r := runSim(t, sc)
			if r.ackTime {
				t.Fatal("ACK Time in use with a peer that did not send zmux_ack_time")
			}
			if r.goodput < 0.85*sc.rate || r.revGoodput < 0.85*sc.rate {
				t.Fatal(r)
			}
		})
	}
}

// TestAckSimRateDropIsBoundedWithinAProbe: a bottleneck that drops to a
// fifth builds a queue until the estimates follow; R_p is a maximum over 10
// round trips, so the cap and the variable-delay term of D_p must not let
// that queue grow past the latency bound of a probe.
func TestAckSimRateDropIsBoundedWithinAProbe(t *testing.T) {
	t.Parallel()
	sc := simCfg{framing: FramingRecords, maxRecord: 65525, rate: 12.5e6, rtt: 100 * Millisecond, dur: 15 * Second,
		dropAt: 5 * Second, dropTo: 2.5e6, queueFrom: 7500 * Millisecond}
	r := runSim(t, sc)
	if r.maxQueue > 300*Millisecond || r.goodput < 0.6*sc.dropTo {
		t.Fatalf("queue %v from 2.5 s after the drop: %v", r.maxQueue, r)
	}
	t.Logf("queue %v, %v", r.maxQueue, r)
}
