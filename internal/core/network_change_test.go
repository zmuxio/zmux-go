package core

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// ZMUX_NETWORK_CHANGE=1 runs the full report, "topology" just the
// extended cases. "strict" fails on every miss. The default rejects
// new failure modes in the selected cases, including known misses.
// Names encode pipe count (M is one multipath pipe), optional topology
// and policy, queue (hidden H, low water L, unsent counts U), ACK Time A
// or old peer O, workload, phase, RTT in ms and rate in Mbit/s.
// "=" marks the stable replay.
type netPath struct {
	mbps int
	rtt  Duration
}

type netCase struct {
	shape            netShape
	kind, phase      string
	before, after    netPath
	paths            int
	low, old, stable bool
	multi            bool
	long             bool // watched for 20 s, whatever the round trip
}

func (c netCase) name() string {
	prefix := ""
	if c.stable {
		prefix = "="
	}
	topology := strconv.Itoa(c.paths)
	if c.multi && c.paths == 1 {
		topology = "M"
	}
	queue := map[bool]string{true: "L", false: "H"}[c.low]
	if c.shape.counts {
		queue = "U"
	}
	return prefix + fmt.Sprintf("%s%s%s/%s/%s/%g-%g/%d-%d", topology+c.suffix(), queue, map[bool]string{true: "O", false: "A"}[c.old], c.kind, c.phase, float64(c.before.rtt)/1e6, float64(c.after.rtt)/1e6, c.before.mbps, c.after.mbps)
}

const netBin = 500 * Millisecond

type netResult struct {
	paths           [4][2]uint64
	stall           netStall
	takeover        uint64
	bins            [42]int64
	echo, complete  Duration
	share           float64
	buffer, queue   uint64
	slow, probes    int
	early, late     uint64
	changed         [4]bool
	closed, missing bool
	busy            bool // the path that should have been quiet
}

// Changes leave in-flight packets alone. The original FIFO schedules
// a whole write at once. Lane carriers serialize one packet per turn.
func (c netCase) configure(e *simEnd, sc *simCfg, j, dir int, final, impaired bool) {
	if c.stable {
		final, impaired = true, false
	}
	p := c.path(j, dir, final)
	impaired = impaired && c.changes(j)
	l := e.out
	l.rate, l.delay = float64(p.mbps)*125000, p.rtt/2
	l.loss, l.jitter = 0, 0
	sc.lowat = 0
	if c.low {
		sc.lowat = 32 << 10
	}
	if impaired {
		switch c.kind {
		case "jitter":
			l.jitter = 20 * Millisecond
		case "loss":
			l.loss = .005
		case "noise", "spike":
			l.loss, l.jitter = .005, 20*Millisecond
		case "buffer":
			if dir == 0 {
				l.window = 64 << 10
				if c.low {
					sc.lowat = 8 << 10
				}
			}
		case "degrade":
			l.rate = 2 * 125000
		case "rate-return":
			l.rate = 20 * 125000
		case "roundtrip":
			l.rate, l.delay = 10*125000, 75*Millisecond
		}
	} else if c.kind == "buffer" && dir == 0 {
		l.window = 2 << 20
	}
}

// Drive the same simEnd writer and simLink queues as runSim, with the
// bootstrap and join exchange from the multipath tests.
func (c netCase) measure(t *testing.T) (r netResult) {
	t.Helper()
	cfg := cwConfigs()
	if c.multi {
		cfg = cwMPConfigs()
	}
	if c.old {
		cfg[1].Local.Has &^= wire.HasAckTime
	}
	for i := range cfg {
		f := &cfg[i]
		if c.multi {
			f.Policy, f.Probation = PolicySpreadETA, -1
			f.TraceStreams = c.kind == "swap" || c.kind == "one"
		}
		if c.extended() {
			f.Policy = c.shape.policy
			if c.kind == "degrade" {
				f.OverflowDelay = 100 * Millisecond
			}
			f.SessionPolicy.Limits.SteadyAttachments = 4
			f.TraceStreams = c.paths > 1
		}
		if c.kind == "window" {
			f.Local.InitialMaxData, f.Local.MaxStreamDataUni = 1<<20, 64<<10
		}
		if err := f.ReserveReceive(); err != nil {
			t.Fatal(err)
		}
	}
	info := CarrierInfo{Framing: FramingRecords, LowWater: c.low, Lanes: c.shape.lanes}
	initial := c.before
	if c.stable {
		initial = c.after
		if c.asymmetric() {
			initial.rtt = (c.before.rtt + c.after.rtt) / 2
		}
	}
	if c.extended() {
		initial.rtt = (c.path(0, 0, c.stable).rtt + c.path(0, 1, c.stable).rtt) / 2
	}
	m := newCWSim(t, cfg, info, initial.rtt/2)
	m.seed([2]uint64{1, 2})
	// As in cutReplay, omit the random-width first-stream GREASE TLV.
	// Otherwise even the first byte's serialization time varies by run.
	for _, s := range m.end {
		s.greaseFirst = false
	}
	a, b := m.end[0], m.end[1]
	defer a.finishClose()
	defer b.finishClose()
	m.established()
	ids := make([]uint64, c.paths)
	f := netFabric{cwSim: m, ids: ids, lost: map[uint64]bool{}}
	ends := &f.ends
	var options [2][4]simCfg
	role := c.shape.role
	for j := range ids {
		absent := j == 2 && (role == "add" && !c.stable || role == "drop" && c.stable)
		if !absent {
			f.attach(c, j)
		}
		for i := range 2 {
			options[i][j].framing = info.Framing
		}
	}
	start := m.now
	change := start.Add(Second)
	if c.phase == "quiet" {
		change = start.Add(2 * Second)
	}
	resume := change
	switch c.phase {
	case "idle30", "idle300":
		idle := 30 * Second
		if c.phase == "idle300" {
			idle = 300 * Second
		}
		resume = change.Add(idle)
		change = change.Add(idle / 2)
	case "pulse":
		length := Second
		if c.kind == "spike" {
			length = 200 * Millisecond
		}
		resume = change.Add(length)
	}
	var cut, join Time
	slot := c.paths - 1
	if c.kind == "stall" && !c.stable {
		r.stall.from, r.stall.until = change, change.Add(5*c.before.rtt/2)
		ends[0][0].stall = &r.stall
	}
	if !c.stable {
		event := change
		if c.phase == "idle30" || c.phase == "idle300" || role == "failback" && c.phase == "pulse" {
			event = start.Add(500 * Millisecond)
		}
		switch role {
		case "add":
			join = event
		case "drop":
			cut = event
		case "back", "failback":
			cut, join = event, event.Add(400*Millisecond)
		}
	}
	deadline := c.deadline()
	end := resume.Add(deadline + Second)
	nextBin := resume.Add(netBin)
	nextEcho := start
	bulk := make([]*Stream, max(1, c.shape.streams))
	var dst []*Stream
	var echo, reply *Stream
	var probes []Time
	var placed uint64
	var sent, got, base, origin, echoed int
	var pathBase, delivered [4]uint64
	var generation [4][2]uint64
	var bin int
	data := make([]byte, 256<<10)
	buf := make([]byte, 64<<10)
	open := func(bidi bool) *Stream {
		st, err := a.TryOpen(bidi, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	echo = open(true)
	a.SetPriority(echo, 0, false)
	var nextCross, nextLoad Time
	// Let the first echo put an acknowledged position on lane zero
	// before the concurrent directions bind.
	if c.shape.lanes {
		nextLoad = start.Add(150 * Millisecond)
	}
	var standby, quietBase uint64
	if c.kind == "cross" && !c.stable {
		nextCross = change
	}
	// Jump to the next application, network or timer event. No polling
	// interval is imposed on the 100 us path or on long idle periods.
	for now := start; now <= end; {
		next := end
		for _, at := range []Time{change, resume, start.Add(Second), nextBin, nextEcho, nextCross, nextLoad, cut, join} {
			if at > now {
				next = min(next, at)
			}
		}
		m.now = now
		for _, s := range m.end {
			s.SetNow(now)
		}
		if c.extended() && now == change {
			for j, id := range ids {
				if f.live[j] {
					generation[j] = f.generations(id)
				}
			}
		}
		if now == cut {
			f.cut(slot)
		}
		if now == join {
			f.attach(c, slot)
		}
		for i, s := range m.end {
			for j := range ids {
				if !f.live[j] {
					continue
				}
				e := &ends[i][j]
				if now == start || now == change || now == resume || now == join {
					if c.extended() && now != start {
						e.advance(now)
					}
					c.configure(&e.simEnd, &options[i][j], j, i, now >= resume || now >= change && c.phase != "pulse", now >= change && now < resume && c.phase == "pulse")
				}
				f.deliver(i, j, now, options[i][j])
			}
			if s.NextTimeout() <= now {
				s.HandleTimeout(now)
			}
			if s.Err() != nil {
				r.closed = true
				return r
			}
		}
		if c.phase == "quiet" {
			if now < change.Add(-netBin) {
				next = min(next, change.Add(-netBin))
			}
			if now == change.Add(-netBin) {
				quietBase = ends[0][c.target()].delivered
			}
			if !c.stable && now == change && ends[0][c.target()].delivered != quietBase {
				t.Logf("%s: path was busy (%d)", c.name(), ends[0][c.target()].delivered-quietBase)
				r.busy = true
			}
		}
		if role == "failback" && !c.stable {
			if now == cut {
				standby = ends[0][0].delivered
			}
			if now == join {
				r.takeover = ends[0][0].delivered - standby
			}
		}
		if c.kind == "degrade" {
			if now == change {
				standby = ends[0][1].delivered
			}
			if now == resume {
				r.takeover = ends[0][1].delivered - standby
			}
		}
		if now == nextCross && now < resume {
			// Each 10 ms a competitor takes 8 ms of the upstream serializer.
			for j := range ids {
				if !f.live[j] || !c.changes(j) {
					continue
				}
				l := ends[0][j].out
				l.free = max(now, l.free).Add(8 * Millisecond)
			}
			nextCross = now.Add(10 * Millisecond)
			next = min(next, nextCross)
		}
		active := now >= resume || c.phase == "bulk" || c.phase == "quiet" || c.phase == "pulse" || now < start.Add(Second)
		if active && now >= nextEcho && now < end.Add(-netBin) {
			n, err := a.Write(echo, data[:1], false)
			if n != 1 || err != nil {
				t.Fatalf("probe write %d: %v", n, err)
			}
			probes = append(probes, now)
			nextEcho = now.Add(100 * Millisecond)
			next = min(next, nextEcho)
		}
		if reply == nil {
			reply, _ = b.TryAccept(true)
		}
		if reply != nil {
			n, _, err := b.Read(reply, buf)
			if err != nil {
				t.Fatal(err)
			}
			if n > 0 {
				if k, err := b.Write(reply, buf[:n], false); k != n || err != nil {
					t.Fatalf("reply %d/%d: %v", k, n, err)
				}
			}
		}
		n, _, err := a.Read(echo, buf)
		if err != nil {
			t.Fatal(err)
		}
		for range n {
			if at := probes[echoed]; at >= resume {
				r.echo = max(r.echo, now.Sub(at))
			}
			echoed++
		}
		if active && (now >= resume || c.phase != "echo") && now < end && now >= nextLoad {
			load := data
			if c.shape.lanes && now < start.Add(450*Millisecond) {
				// Short initial bursts allow bindings to drain while a lane opens.
				load = data[:1024]
				nextLoad = now.Add(100 * Millisecond)
				next = min(next, nextLoad)
			}
			if c.kind == "degrade" {
				nextLoad = now.Add(10 * Millisecond)
				next = min(next, nextLoad)
				load = data[:16<<10]
			}
			for i, st := range bulk {
				if st == nil {
					st = open(false)
					if c.shape.lanes {
						a.SetPriority(st, 3, true)
					}
					bulk[i] = st
				}
				n, err := a.Write(st, load, false)
				if err != nil {
					t.Fatal(err)
				}
				sent += n
				a.WaitWrite(st)
			}
		}
		for len(dst) < len(bulk) {
			st, _ := b.TryAccept(false)
			if st == nil {
				break
			}
			dst = append(dst, st)
		}
		if len(dst) > 0 && now >= end.Add(-Second) {
			r.buffer = max(r.buffer, b.RecvBufferedSum())
		}
		for _, st := range dst {
			for {
				n, _, err := b.Read(st, buf)
				if err != nil {
					t.Fatal(err)
				}
				got += n
				if n == 0 {
					break
				}
			}
		}
		if now == resume {
			base, origin = got, got
		}
		if now >= resume && r.complete == 0 && got-origin >= 1<<20 {
			r.complete = now.Sub(resume) // first MiB delivered after resumption
		}
		if now == nextBin {
			r.bins[bin] = int64(got - base)
			bin++
			base = got
			nextBin = nextBin.Add(netBin)
			next = min(next, nextBin)
		}
		for j, id := range ids {
			if !f.live[j] {
				continue
			}
			if now >= change && !c.changes(j) && f.generations(id) != generation[j] {
				r.changed[j] = true
			}
			if now == end.Add(-Second) {
				pathBase[j] = ends[0][j].out.bytes
			}
			if now == end.Add(-2*Second) {
				delivered[j] = ends[0][j].delivered
			}
			if now == end.Add(-Second) || now == end {
				k := 0
				if now == end {
					k = 1
				}
				r.paths[j][k] = ends[0][j].delivered - delivered[j]
				delivered[j] = ends[0][j].delivered
			}
		}
		fastest := Duration(Never)
		if c.extended() && now >= end.Add(-Second) {
			for j := range ids {
				if f.live[j] {
					fastest = min(fastest, ends[0][j].out.delay)
				}
			}
		}
		for i, s := range m.end {
			for {
				for j := range ids {
					if f.live[j] {
						ends[i][j].write(t, now, options[i][j])
					}
				}
				if !c.shape.lanes || !f.openLanes(i) {
					break
				}
			}
			for j := range ids {
				if !f.live[j] {
					continue
				}
				e := &ends[i][j]
				next = min(next, e.nextEvent(now))
				if i == 0 && c.kind == "cross" && now >= change && now < resume {
					q := e.queued(now)
					if now < change.Add(netBin) {
						r.early = max(r.early, q)
					} else {
						r.late = max(r.late, q)
					}
				}
				if i == 0 && now >= end.Add(-Second) {
					r.queue = max(r.queue, e.queued(now))
				}
			}
			for ev, ok := s.PollEvent(); ok; ev, ok = s.PollEvent() {
				if c.kind == "stall" && i == 0 && ev.Kind == EvPipeState && ev.OutState == OutSuspect {
					r.stall.suspect = true
				}
				if ev.Kind == EvPipeState && !f.lost[ev.Pipe] && (ev.InState >= InEnded || ev.OutState >= OutFailed) {
					r.closed = true
				}
				if i != 0 || ev.Kind != EvStreamPlaced || c.paths < 2 {
					continue
				}
				if id, _ := echo.ID(); ev.Stream != id || ev.Offset+ev.Count <= placed {
					continue
				}
				// Count the original placement once, ignoring redundant copies.
				placed = ev.Offset + ev.Count
				if now < end.Add(-Second) {
					continue
				}
				r.probes++
				if c.extended() {
					j := slices.Index(ids, ev.Pipe)
					if j >= 0 && ends[0][j].out.delay > fastest {
						r.slow++
					}
				} else if ev.Pipe == ids[0] && c.after.rtt > 30*Millisecond || ev.Pipe == ids[1] && c.after.rtt < 30*Millisecond {
					r.slow++
				}
			}
			next = min(next, s.NextTimeout())
		}
		if now == end {
			break
		}
		now = max(now+1, next)
	}
	if c.kind == "stall" && c.multi && nonNil(a.pipe(0)).mp.suspects > 0 {
		r.stall.suspect = true
	}
	if c.shape.lanes {
		used := 0
		for j, id := range ids {
			e := &ends[0][j]
			count := 0
			for lane := 1; lane < len(e.lanes); lane++ {
				q := &e.lanes[lane]
				if q.payload > 0 && a.pipe(id).out.lanes[lane].confirmed && q.acked {
					count++
				}
			}
			used += count
			if count == 0 && c.shape.policy != PolicySessionAffinity && c.shape.policy != PolicyAffinity {
				t.Errorf("%s: no payload on confirmed data lanes of pipe %d (%d bytes)", c.name(), j, e.delivered)
			}
		}
		if used == 0 || c.kind == "stall" && used < 2 {
			t.Fatalf("%s: insufficient confirmed data lanes (%d)", c.name(), used)
		}
	}
	if echoed < len(probes) {
		r.echo = max(r.echo, end.Sub(probes[echoed]))
		r.missing = true
	}
	if got > sent {
		t.Fatal("excess delivery")
	}
	if len(ids) > 1 {
		var total uint64
		for j := range ids {
			if f.live[j] {
				total += ends[0][j].out.bytes - pathBase[j]
			}
		}
		r.share = 100 * float64(ends[0][0].out.bytes-pathBase[0]) / float64(max(1, total))
	}
	return r
}

func (c netCase) control() netCase {
	c.stable = true
	if c.extended() {
		return c
	}
	switch c.kind {
	case "swap", "reverse", "up-delay", "down-delay":
		// The unchanged direction or second pipe still uses before.
	case "delay", "rate", "joint":
		c.kind = "flat"
		c.before = c.after
	default:
		c.before = c.after
	}
	return c
}

func networkCases(full bool) []netCase {
	var cases []netCase
	fast, slow := netPath{200, 5 * Millisecond}, netPath{10, 150 * Millisecond}
	normal := netPath{40, 10 * Millisecond}
	for _, topology := range []netCase{{paths: 1}, {paths: 1, multi: true}, {paths: 2, multi: true}} {
		for variant := range 4 {
			c := topology
			c.low, c.old = variant&2 != 0, variant&1 != 0
			add := func(kind, phase string, x, y netPath) {
				c.kind, c.phase, c.before, c.after = kind, phase, x, y
				if _, selected := selectedNetwork[c.name()]; full || selected {
					cases = append(cases, c)
				}
			}
			for _, phase := range []string{"bulk", "echo", "idle30", "idle300"} {
				for _, rate := range []int{10, 40, 200, 1000} {
					for _, x := range []Duration{100 * Microsecond, 5 * Millisecond, 10 * Millisecond, 50 * Millisecond} {
						for _, y := range []Duration{5 * Millisecond, 15 * Millisecond, 30 * Millisecond, 50 * Millisecond, 150 * Millisecond} {
							if x == y || x == 50*Millisecond && y == 5*Millisecond {
								continue
							}
							a, b := netPath{rate, x}, netPath{rate, y}
							add("delay", phase, a, b)
							add("delay", phase, b, a)
						}
					}
				}
				add("delay", phase, netPath{40, 2 * Millisecond}, netPath{40, 200 * Millisecond})
				add("delay", phase, netPath{40, 200 * Millisecond}, normal)
				for _, rate := range []int{50, 500} {
					x, y := netPath{10, 30 * Millisecond}, netPath{rate, 30 * Millisecond}
					add("rate", phase, x, y)
					add("rate", phase, y, x)
				}
				add("joint", phase, fast, slow)
				add("joint", phase, slow, fast)
			}
			for _, k := range []string{"noise", "jitter", "loss", "spike", "cross", "buffer", "roundtrip"} {
				add(k, "pulse", normal, normal)
			}
			add("reverse", "bulk", normal, slow)
			for _, kind := range []string{"up-delay", "down-delay"} {
				long := netPath{40, 150 * Millisecond}
				add(kind, "bulk", normal, long)
				add(kind, "bulk", long, normal)
			}
			hundred := netPath{100, 10 * Millisecond}
			add("rate-return", "pulse", hundred, hundred)
			add("window", "bulk", fast, netPath{200, 150 * Millisecond})
			add("window", "bulk", netPath{200, 150 * Millisecond}, fast)
			if c.paths == 2 {
				add("one", "bulk", fast, slow)
				add("one", "bulk", slow, fast)
				add("swap", "bulk", fast, slow)
				add("swap", "bulk", slow, fast)
			}
		}
	}
	return cases
}

// D disconnect, U unfinished echo (reported time is a lower bound), R deadline rate, T subsequent throughput, E echo,
// M minority share on the faster pipe, P urgent placement on the slower
// pipe, B retained receive backlog, Q growing or persistent queue,
// N path not quiet before the change.
// Remove individual letters as the corresponding targets are met.
// The Q of 2x4-eta-HA and the I and N of 4slow-aff-HA depend on when a trial
// within the tier happens to start: its copies queue on the pipe, or go out on
// the quiet one. Both sessions stay up, and every echo returns.
var knownNetworkMisses = map[string]string{
	"2HO/down-delay/bulk/150-10/40-40":      "E",
	"MLO/up-delay/bulk/10-150/40-40":        "R",
	"1LA/delay/bulk/200-10/40-40":           "E",
	"2HA/one/bulk/5-150/200-10":             "E",
	"1LO/delay/echo/50-0.1/10-10":           "E",
	"2HO/rate/idle300/30-30/500-10":         "E",
	"1HA/cross/pulse/10-10/40-40":           "E",
	"2HA/swap/bulk/5-150/200-10":            "E",
	"2LO/one/bulk/150-5/10-200":             "E",
	"1LA/window/bulk/5-150/200-200":         "E",
	"1HO/window/bulk/150-5/200-200":         "E",
	"1x4-eta-LA/stall/pulse/40-40/64-64":    "V",
	"Mx4-eta-HO/delay/bulk/10-80/32-32":     "R",
	"1x16-eta-UO/stall/pulse/40-40/64-64":   "V",
	"Mx16-eta-HA/stall/pulse/40-40/64-64":   "V",
	"2x4-eta-HA/swap/bulk/10-80/32-6":       "REBPQ",
	"2x4-rr-HA/up-delay/bulk/10-80/32-32":   "R",
	"2x16-sa-HO/swap/bulk/10-80/32-6":       "RTE",
	"3fast-sa-HO/rate/bulk/10-10/32-6":      "REI",
	"3slow-aff-UA/swap/bulk/40-8/12-36":     "RI",
	"3all-eta-UA/window/bulk/10-80/32-32":   "RT",
	"4fast-sa-UA/delay/quiet/80-10/32-32":   "RES",
	"4slow-aff-HA/rate/quiet/60-60/6-36":    "GSIN",
	"4slow-aff-LO/rate/idle300/60-60/6-36":  "TIS",
	"4all-eta-HO/swap/bulk/10-60/32-6":      "P",
	"3add-aff-LA/swap/bulk/10-80/32-6":      "E",
	"3drop-eta-HO/delay/bulk/10-80/32-32":   "RG",
	"3back-sa-HA/up-delay/bulk/10-80/32-32": "E",
}

// Pin the stable controls as well. A slowdown shared by both runs would
// otherwise lower the acceptance bar. The rate is the mean of 20 s, as measured,
// of which questioning the round trip may take 1 %: a single second loses more.
// v1.6.25 was at most 3 % faster, but for 1x16-eta-UO with 64.0 Mbit/s. The
// echo uses the report precision.
var selectedNetwork = map[string]struct{ mbps, echoMS float64 }{
	"1HA/rate/idle300/30-30/10-50":             {49.530, 76.43},
	"MHO/rate/idle30/30-30/50-10":              {9.947, 167.83},
	"MLA/rate-return/pulse/10-10/100-100":      {99.309, 25.56},
	"2HO/down-delay/bulk/150-10/40-40":         {78.924, 109.42},
	"MLO/up-delay/bulk/10-150/40-40":           {39.522, 114.91},
	"1LA/delay/bulk/200-10/40-40":              {39.813, 42.35},
	"MHA/delay/bulk/2-200/40-40":               {39.544, 437.86},
	"2HA/one/bulk/5-150/200-10":                {49.778, 66.41},
	"1HA/delay/bulk/5-150/40-40":               {39.647, 343.82},
	"1LO/delay/echo/50-0.1/10-10":              {9.992, 52.53},
	"2LA/rate/idle30/30-30/10-50":              {98.967, 55.79},
	"2HO/rate/idle300/30-30/500-10":            {19.874, 113.98},
	"1LA/joint/bulk/5-150/200-10":              {9.827, 293.29},
	"1HO/noise/pulse/10-10/40-40":              {39.793, 48.66},
	"1HA/cross/pulse/10-10/40-40":              {39.833, 47.14},
	"2LO/spike/pulse/10-10/40-40":              {79.667, 32.51},
	"2HA/swap/bulk/5-150/200-10":               {209.039, 14.45},
	"2LO/one/bulk/150-5/10-200":                {238.529, 11.45},
	"1LA/window/bulk/5-150/200-200":            {193.555, 176.90},
	"1HO/window/bulk/150-5/200-200":            {198.752, 14.87},
	"1x4-eta-LA/stall/pulse/40-40/64-64":       {63.812, 40.39},
	"Mx4-eta-HO/delay/bulk/10-80/32-32":        {31.090, 105.11},
	"1x16-eta-UO/stall/pulse/40-40/64-64":      {59.479, 57.67},
	"Mx16-eta-HA/stall/pulse/40-40/64-64":      {63.148, 43.34},
	"2x4-eta-HA/swap/bulk/10-80/32-6":          {37.417, 35.93},
	"2x4-rr-HA/up-delay/bulk/10-80/32-32":      {51.941, 55.18},
	"2x16-rw-LO/loss/pulse/10-10/32-32":        {51.739, 18.32},
	"2x16-sa-HO/swap/bulk/10-80/32-6":          {31.801, 33.42},
	"3fast-sa-HO/rate/bulk/10-10/32-6":         {17.641, 88.57},
	"3slow-aff-UA/swap/bulk/40-8/12-36":        {35.730, 40.01},
	"3all-eta-UA/window/bulk/10-80/32-32":      {62.729, 91.79},
	"4fast-sa-UA/delay/quiet/80-10/32-32":      {25.391, 18.55},
	"4slow-aff-HA/rate/quiet/60-60/6-36":       {35.768, 24.00},
	"4slow-aff-LO/rate/idle300/60-60/6-36":     {35.157, 40.06},
	"4all-eta-HO/swap/bulk/10-60/32-6":         {69.848, 58.79},
	"3add-aff-LA/swap/bulk/10-80/32-6":         {47.868, 20.82},
	"3drop-eta-HO/delay/bulk/10-80/32-32":      {51.554, 109.60},
	"3back-sa-HA/up-delay/bulk/10-80/32-32":    {47.815, 26.62},
	"2tier-eta-UA/degrade/pulse/10-10/32-32":   {13.107, 14.11},
	"2failback-eta-LO/window/bulk/10-80/32-32": {31.590, 120.72},
}

func (c netCase) asymmetric() bool {
	return c.kind == "reverse" || c.kind == "up-delay" || c.kind == "down-delay"
}

func (c netCase) deadline() Duration {
	// For a one-way change the other propagation delay stays fixed.
	rtt := c.after.rtt
	if c.asymmetric() {
		rtt = (c.before.rtt + c.after.rtt) / 2
	}
	if c.long {
		return 20 * Second
	}
	return max(2*Second, 20*rtt)
}

// A path whose round trip became longer, by up to 150 times here, is full
// again within 16 s: 10 s is the longest that a limit waits before it
// questions the round trip, and the rate then grows by a quarter a round.
func TestNetworkLongerRoundTrip(t *testing.T) {
	t.Parallel()
	want := map[string]bool{"1LO/delay/bulk/0.1-15/40-40": true, "1LO/delay/echo/0.1-5/40-40": true, "1LO/delay/idle30/5-30/10-10": true}
	for _, c := range networkCases(true) {
		if !want[c.name()] {
			continue
		}
		delete(want, c.name())
		c.long = true
		t.Run(c.name(), func(t *testing.T) {
			t.Parallel()
			if rate := c.measure(t).mean(32, 40); rate < 0.9*float64(c.after.mbps) {
				t.Errorf("%.1f of %v Mbit/s", rate, c.after.mbps)
			}
		})
	}
	if len(want) > 0 {
		t.Error("missing", want)
	}
}

// mean is the rate over the bins from i to j in Mbit/s.
func (r netResult) mean(i, j int) float64 {
	var n int64
	for _, b := range r.bins[i:j] {
		n += b
	}
	return float64(n) * 8e-6 / (float64(j-i) * float64(netBin) / 1e9)
}

// Compare adjacent one-second delivery windows ending at and starting
// on the deadline. Paused applications start the clock on resumption.
func (c netCase) rates(r netResult) (int64, int64) {
	i := int(c.deadline() / netBin)
	return r.bins[i-1] + r.bins[i-2], r.bins[i] + r.bins[i+1]
}

func (c netCase) report(r, b netResult) (string, string) {
	x, y := c.rates(r)
	u, v := c.rates(b)
	bad := ""
	if r.closed {
		bad += "D"
	}
	if x*10 < u*9 || x == 0 {
		bad += "R"
	}
	if y*20 < v*19 || y == 0 {
		bad += "T"
	}
	if r.missing {
		bad += "U"
	}
	if r.missing || r.echo > b.echo*3/2+5*Millisecond {
		bad += "E"
	}
	if !c.stable && !c.extended() && (c.kind == "one" || c.kind == "swap") {
		share := r.share
		if c.after.rtt > 30*Millisecond {
			share = 100 - share
		}
		if share < 50 {
			bad += "M"
		}
		if r.slow > 0 || r.probes == 0 {
			bad += "P"
		}
	}
	// Allow one 64 KiB application read above 1.5x the stable peak.
	if (c.kind == "window" || c.extended()) && r.buffer > b.buffer*3/2+(64<<10) {
		bad += "B"
	}
	if !c.stable && c.kind == "cross" && (r.late > r.early*3/2+(64<<10) || r.queue > b.queue*3/2+(64<<10)) {
		bad += "Q"
	}
	if r.busy {
		bad += "N"
	}
	if c.extended() && !c.stable {
		bad += c.topologyFlags(r, b)
	}
	// First trailing second at >=90% that holds through the deadline,
	// sampled every half second. -1 means no such window.
	recovery := -1
	for i := 1; i < int(c.deadline()/netBin); i++ {
		if (r.bins[i]+r.bins[i-1])*10 < 9*u || u == 0 {
			recovery = -1
		} else if recovery < 0 {
			recovery = (i + 1) * 500
		}
	}
	if bad == "" {
		bad = "-"
	}
	if r.complete == 0 {
		r.complete = -Millisecond // less than a MiB delivered
	}
	return fmt.Sprintf("%s %.3f %.3f %.2f %.2f %d %.1f %d/%d %d %d %d/%d %s", c.name(), float64(x)*8e-6, float64(y)*8e-6, float64(r.echo)/1e6, float64(r.complete)/1e6, recovery, r.share, r.slow, r.probes, r.buffer/1024, r.queue/1024, r.early/1024, r.late/1024, bad), bad
}

func TestNetworkChange(t *testing.T) {
	skipUnderRace(t)
	mode := os.Getenv("ZMUX_NETWORK_CHANGE")
	full := mode != ""
	var cases []netCase
	if mode != "topology" {
		cases = networkCases(full)
	}
	cases = append(cases, topologyCases(full)...)
	if !full && len(cases) != len(selectedNetwork) {
		t.Fatal("selected case missing from matrix")
	}
	index := map[netCase]int{}
	var all []netCase
	for _, c := range cases {
		for _, k := range []netCase{c.control(), c} {
			if _, ok := index[k]; !ok {
				index[k] = len(all)
				all = append(all, k)
			}
		}
	}
	results := make([]netResult, len(all))
	var controls []netCase
	for _, c := range all {
		if _, ok := selectedNetwork[c.name()]; ok && !slices.Contains(controls, c.control()) {
			controls = append(controls, c.control())
		}
	}
	rates := make([]float64, len(controls))
	t.Run("simulate", func(t *testing.T) {
		workers := min(4, len(all))
		for w := range workers {
			t.Run(strconv.Itoa(w), func(t *testing.T) {
				t.Parallel()
				for i := w; i < len(all); i += workers {
					results[i] = all[i].measure(t)
				}
				for i := w; i < len(controls); i += workers {
					c := controls[i]
					c.long = true
					rates[i] = c.measure(t).mean(0, 40)
				}
			})
		}
	})
	steady := map[netCase]float64{}
	for i, c := range controls {
		steady[c] = rates[i]
	}
	t.Log("case Mbps@deadline MbpsAfter maxEchoMs MiBms recoveryMs pipe0% slow/all bufferedKiB queueKiB crossKiB flags")
	misses := 0
	for i, c := range all {
		control := results[index[c.control()]]
		baseline, selected := selectedNetwork[c.name()]
		if selected {
			rate, echo := steady[c.control()], float64(control.echo)/1e6
			least := .99 * baseline.mbps
			if c.paths == 1 && !c.extended() {
				// One unchanged path has to be full, whatever filled it before.
				least = .95 * float64(min(c.control().before.mbps, c.after.mbps))
			}
			if rate < least || echo > baseline.echoMS+0.005 {
				t.Errorf("stable control regressed for %s: %.3f Mbit/s, echo %.2f ms, against %+v", c.name(), rate, echo, baseline)
			}
		}
		line, flags := c.report(results[i], control)
		t.Log(line)
		if flags == "-" {
			continue
		}
		misses++
		allowed := knownNetworkMisses[c.name()]
		if c.stable || selected || strings.ContainsAny(flags, "DN") {
			for _, flag := range flags {
				if !strings.ContainsRune(allowed, flag) {
					t.Errorf("new failure %c in %s", flag, c.name())
				}
			}
		}
	}
	t.Logf("%d missed targets in %d runs including controls", misses, len(all))
	if mode == "strict" && misses > 0 {
		t.Fail()
	}
}

// With just the split pair alive a long interruption is survivable under
// a 40 s dead timeout. Restore redundancy before cutting the same direction
// for good. The other carrier keeps the session live throughout the cut.
func TestNetworkSilence(t *testing.T) {
	for _, gap := range []Duration{0, 24 * Second} {
		for dir := range 2 {
			t.Run(fmt.Sprintf("%d/%d", dir, gap/Second), func(t *testing.T) {
				cfg := cwMPConfigs()
				for i := range cfg {
					f := &cfg[i]
					f.SessionPolicy.Limits.SteadyAttachments = 4
					f.DeadTimeout = 40 * Second
					f.Local.MaxIdleTimeout = 120000
					f.ProbeInterval = Second
					f.ProbeJitter = 0
				}
				m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords}, 5*Millisecond)
				m.seed([2]uint64{1, 2})
				defer m.end[0].finishClose()
				defer m.end[1].finishClose()
				m.established()
				ids := [2]uint64{m.joinDirection(0), m.joinDirection(1)}
				m.fail(0)
				id := ids[dir]
				peer := m.end[dir^1]
				link := m.link(dir, id, 0)
				ended := func() bool { _, in, ok := peer.PipeState(id); return !ok || in != InOpen }
				run := func(d Duration) {
					if m.run(d, ended) {
						t.Fatalf("premature loss at %d ms: %v %v", m.now/Time(Millisecond), m.end[0].Err(), m.end[1].Err())
					}
				}
				run(3 * Second)
				link.silent = true
				run(gap)
				if gap > 0 && len(link.q) == 0 {
					t.Fatal("no records delayed")
				}
				link.silent = false
				run(3 * Second)
				m.join()
				run(5 * Second)
				link.silent = true
				at := m.now
				if !m.run(45*Second, ended) || peer.Err() != nil || len(link.q) == 0 {
					t.Fatalf("cut not isolated: %v, queued %d", peer.Err(), len(link.q))
				}
				elapsed := m.now.Sub(at)
				t.Logf("gap=%ds detection=%dms", gap/Second, elapsed/Millisecond)
				// With a redundant return path, allow 20 seconds (including
				// probe scheduling).
				if elapsed > 20*Second {
					t.Error("detection exceeded 20 s")
				}
			})
		}
	}
}
