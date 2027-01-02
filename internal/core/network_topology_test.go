package core

import "fmt"

// The topology suffix gives the lane workload (xN bulk streams), affected
// path or membership event, then the policy. U reports unsent bytes without
// a carrier low-water mark. The numeric columns describe the target path.
type netShape struct {
	role          string
	streams       int
	policy        Policy
	lanes, counts bool
}

func (c netCase) extended() bool { return c.shape.streams != 0 }

func (c netCase) target() int {
	switch c.shape.role {
	case "slow":
		return c.paths - 1
	case "failback":
		return 1
	default:
		return 0
	}
}

func (c netCase) changes(j int) bool {
	return !c.extended() || c.shape.role == "all" || j == c.target() || c.kind == "swap" && j == c.partner()
}

func (c netCase) membership() bool {
	switch c.shape.role {
	case "add", "drop", "back":
		return true
	}
	return false
}

func (c netCase) partner() int {
	if c.membership() {
		return 1
	}
	if c.target() == 0 {
		return c.paths - 1
	}
	return 0
}

func (c netCase) path(j, dir int, final bool) netPath {
	if c.stable {
		final = true
	}
	if c.kind == "up-delay" && dir == 1 || (c.kind == "down-delay" || c.kind == "reverse") && dir == 0 {
		final = false
	}
	p := c.before
	if final {
		p = c.after
	}
	if !c.extended() {
		if c.kind == "one" && j == 1 {
			return netPath{40, 30 * Millisecond}
		}
	} else {
		if c.membership() && j == 2 {
			return netPath{48, 5 * Millisecond}
		}
		if !c.changes(j) {
			return topologyPaths[j]
		}
		if c.shape.role == "all" && j != 0 {
			if c.kind == "swap" {
				if final {
					return topologyPaths[j-1]
				}
				return topologyPaths[j]
			}
			p.mbps = max(1, p.mbps*topologyPaths[j].mbps/topologyPaths[0].mbps)
			p.rtt += (topologyPaths[j].rtt - topologyPaths[0].rtt) / 3
		}
	}
	if c.kind == "swap" && j == c.partner() {
		if final {
			return c.before
		}
		return c.after
	}
	return p
}

var topologyPaths = [4]netPath{{32, 10 * Millisecond}, {20, 24 * Millisecond}, {12, 40 * Millisecond}, {6, 60 * Millisecond}}

func topologyCases(full bool) []netCase {
	var cases []netCase
	policies := []Policy{PolicySpreadETA, PolicyAffinity, PolicySpreadRoundRobin, PolicySpreadRateWeighted, PolicySessionAffinity}
	row := 0
	add := func(paths int, multi, lanes bool, streams int, role string) {
		row++
		c := netCase{paths: paths, multi: multi, shape: netShape{role: role, streams: streams, lanes: lanes}}
		x := topologyPaths[0]
		if role == "slow" {
			x = topologyPaths[paths-1]
		}
		y := netPath{6, 80 * Millisecond}
		if role == "slow" {
			y = netPath{36, 8 * Millisecond}
		}
		delay, rate := netPath{x.mbps, y.rtt}, netPath{y.mbps, x.rtt}
		column := 0
		pair := func(kind, phase string, from, to netPath) {
			column++
			c.kind, c.phase, c.before, c.after = kind, phase, from, to
			c.shape.policy = PolicySpreadETA
			if paths > 1 && role != "tier" && role != "failback" {
				c.shape.policy = policies[(row+column)%len(policies)]
			}
			// Rotate the queue model against change and topology. Exercise
			// both ACK formats for each pair.
			mode := (row + column) % 3
			c.low, c.shape.counts = mode == 1, mode == 2
			if phase == "quiet" {
				if kind == "rate" {
					c.shape.policy = PolicyAffinity
				} else {
					c.shape.policy = PolicySessionAffinity
				}
			}
			if c.shape.lanes && paths == 2 && kind == "swap" && streams == 4 {
				c.shape.policy = PolicySpreadETA
			}
			if kind == "stall" && !multi && streams == 4 {
				c.low, c.shape.counts = true, false
			}
			for _, old := range []bool{false, true} {
				c.old = old
				if _, ok := selectedNetwork[c.name()]; full || ok {
					cases = append(cases, c)
				}
			}
		}
		pair("delay", "bulk", x, delay)
		pair("rate", "bulk", x, rate)
		if paths > 1 {
			other := y
			if role == "all" {
				other = topologyPaths[paths-1]
			}
			pair("swap", "bulk", x, other)
		} else {
			pair("joint", "bulk", x, y)
		}
		if role == "slow" {
			pair("delay", "idle30", x, delay)
			pair("rate", "idle300", x, rate)
		} else {
			pair("delay", "idle30", delay, x)
			pair("rate", "idle300", rate, x)
		}
		pair("spike", "pulse", x, x)
		pair("loss", "pulse", x, x)
		pair("cross", "pulse", x, x)
		pair("up-delay", "bulk", x, delay)
		pair("down-delay", "bulk", delay, x)
		pair("window", "bulk", x, delay)
		pair("joint", "echo", y, x)
		if paths == 4 && role == "fast" {
			pair("delay", "quiet", delay, x)
		}
		if paths == 4 && role == "slow" {
			pair("rate", "quiet", x, rate)
		}
		if c.membership() {
			pair("flat", "bulk", x, x)
		}
		if role == "tier" {
			pair("degrade", "pulse", x, x)
		}
		if lanes && paths == 1 {
			z := netPath{64, 40 * Millisecond}
			pair("stall", "pulse", z, z)
		}
	}
	for _, n := range []int{4, 16} {
		add(1, false, true, n, "")
		add(1, true, true, n, "")
		add(2, true, true, n, "")
	}
	for _, n := range []int{3, 4} {
		for _, role := range []string{"fast", "slow", "all"} {
			add(n, true, false, 1, role)
		}
	}
	for _, role := range []string{"add", "drop", "back"} {
		add(3, true, false, 1, role)
	}
	for _, role := range []string{"tier", "failback"} {
		add(2, true, false, 1, role)
	}
	return cases
}

func (c netCase) suffix() string {
	if !c.extended() {
		return ""
	}
	label := c.shape.role
	if c.shape.lanes {
		label = fmt.Sprintf("x%d", c.shape.streams)
	}
	return label + "-" + map[Policy]string{PolicySpreadETA: "eta", PolicyAffinity: "aff", PolicySpreadRoundRobin: "rr", PolicySpreadRateWeighted: "rw", PolicySessionAffinity: "sa"}[c.shape.policy] + "-"
}

type netFabric struct {
	*cwSim
	ends [2][4]netEnd
	ids  []uint64
	live [4]bool
	lost map[uint64]bool
}

func (f *netFabric) generations(id uint64) [2]uint64 {
	return [2]uint64{f.end[0].pipe(id).path().generation, f.end[1].pipe(id).path().generation}
}

func (f *netFabric) attach(c netCase, j int) {
	id := uint64(0)
	if j > 0 {
		id = f.join()
	}
	f.ids[j], f.live[j] = id, true
	for i, s := range f.end {
		seed := uint64(17+i*2+j) * 0x2545f4914f6cdd1d
		l := &simLink{rnd: seed, lrnd: ^seed}
		for _, pending := range f.link(i, id, 0).q {
			l.q = append(l.q, simMsg(pending))
			l.last = pending.at
		}
		e := &f.ends[i][j]
		*e = netEnd{s: s, pipe: id, out: l, info: f.info}
		if !c.extended() {
			continue
		}
		e.conn = f.conn[i]
		if j > 0 {
			e.conn = new(int)
			f.end[i^1].SetCarrierConn(id, e.conn)
		}
		e.report = c.low || c.shape.counts
		e.lanes = []netLane{{attached: true, arrivals: l.q, last: l.last}}
		l.q = nil
		l.free = f.now
		if c.paths > 1 {
			weight := uint64(c.paths - j)
			o := PipeSettings{}
			if c.shape.policy == PolicySpreadRoundRobin {
				o.Weight = &weight
			}
			if c.shape.role == "tier" && j == 1 {
				prio := uint64(10)
				o.SendPriority = &prio
			}
			if c.shape.role == "failback" && j == 0 {
				standby := true
				o.SendStandby = &standby
			}
			if err := s.SetPipe(id, o); err != nil {
				f.t.Fatal(err)
			}
		}
	}
}

func (f *netFabric) cut(j int) {
	id := f.ids[j]
	f.lost[id] = true
	f.live[j] = false
	for _, s := range f.end {
		s.PipeWriteFailed(id, 0, errCWDead, nil, f.now)
		s.PipeEnded(id, 0, false, false, errCWDead, nil, f.now)
	}
}

func (f *netFabric) openLanes(i int) bool {
	opened := false
	s := f.end[i]
	f.actions = s.TakeActions(f.actions[:0])
	for _, a := range f.actions {
		if a.Kind != ActOpenLane {
			continue
		}
		for j, id := range f.ids {
			if !f.live[j] || id != a.Pipe {
				continue
			}
			e := &f.ends[i][j]
			lane, ok := s.LaneOpened(id, f.info, nil)
			if !ok || lane != uint64(len(e.lanes)) {
				f.t.Fatalf("lane opening %d/%d: %v", id, lane, ok)
			}
			e.lanes = append(e.lanes, netLane{})
			if e.report {
				s.SetCarrierUnsent(id, lane, 0, f.now)
			}
			opened = true
		}
	}
	return opened
}

// One lost retransmission delays one data lane, without occupying the link.
type netStall struct {
	from, until              Time
	lane                     int
	jump, bypass, cum, acked uint64
	peak                     float64
	suspect                  bool
}

func (h *netStall) delay(i int, at Time) Time {
	if i > 0 && at >= h.from && h.lane == 0 {
		h.lane = i
		h.until = at.Add(h.until.Sub(h.from))
		h.from = at
	}
	if i == h.lane && i > 0 {
		return max(at, h.until)
	}
	return at
}

// Sample each returned record, including ACKs that share an arrival time.
func (h *netStall) observe(p *Pipe, now Time) {
	if h.lane == 0 {
		return
	}
	pos := p.out.lanes[h.lane].acked
	ps := &p.out.snd
	if now >= h.until {
		if now < h.until.Add(h.until.Sub(h.from)) && pos > h.acked {
			h.jump = max(h.jump, ps.cum-h.cum)
		}
		h.peak = max(h.peak, p.path().re.value())
	}
	h.acked, h.cum = pos, ps.cum
}

// I isolated delivery, G generation, S recovered share, F tier switch.
// J cumulative jump or bypass, V rate overshoot, X suspicion during recovery.
func (c netCase) topologyFlags(r, b netResult) string {
	bad := ""
	isolated, reset := false, false
	for j := range c.paths {
		if c.changes(j) || c.membership() && j == 2 {
			continue
		}
		reset = reset || r.changed[j]
		for k := range 2 {
			isolated = isolated || r.paths[j][k]*10 < b.paths[j][k]*9
		}
	}
	if isolated {
		bad += "I"
	}
	if reset {
		bad += "G"
	}
	if c.paths > 1 && (c.phase == "quiet" || c.phase == "idle30" || c.phase == "idle300" || c.shape.role == "add" || c.shape.role == "failback") {
		j := c.target()
		if c.shape.role == "add" {
			j = 2
		}
		var got, want uint64
		for k := range c.paths {
			got += r.paths[k][0]
			want += b.paths[k][0]
		}
		if r.paths[j][0]*10 < b.paths[j][0]*9 || r.paths[j][0]*10*want < b.paths[j][0]*9*got {
			bad += "S"
		}
	}
	if c.kind != "cross" && r.queue > b.queue*3/2+(64<<10) {
		bad += "Q"
	}
	if c.kind == "swap" && c.shape.policy == PolicySpreadETA {
		if r.slow > 0 || r.probes == 0 {
			bad += "P"
		}
		if c.paths == 2 && c.shape.lanes && r.share > 50 {
			bad += "M"
		}
	}
	if c.kind == "stall" {
		if r.stall.peak > 1.1*float64(c.after.mbps)*125000 {
			bad += "V"
		}
		if r.stall.suspect {
			bad += "X"
		}
		if r.stall.jump < 64<<10 || r.stall.bypass == 0 {
			bad += "J"
		}
	}
	if c.kind == "degrade" && (r.takeover == 0 || r.paths[1][1] > b.paths[1][1]) || c.shape.role == "failback" && (r.takeover == 0 || r.paths[0][1] != 0 || r.paths[1][1] == 0) {
		bad += "F"
	}
	return bad
}
