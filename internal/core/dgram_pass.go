package core

import (
	"cmp"
	"slices"
)

// A datagram that waits for its path does not hold up those behind it that
// another path takes: datagrams have no order among themselves. Passing ends
// with the wait. A shaper sees the members in queue order, so a session with
// one keeps to it.

// datagramPassLimit bounds the members looked at behind a held-up head.
const datagramPassLimit = 16

// passHead finds the first member behind f's head that can leave while the
// head waits for its path, and its route.
func (s *Session) passHead(f *datagramFlow) (int, datagramPath) {
	if s.shp != nil || len(f.queue) < 2 || !s.Established() || s.state >= StateClosing {
		return 0, datagramPath{}
	}
	head := &f.queue[0]
	if ready, _ := head.ready(); !ready || head.egress.Guarded() || head.deadline <= s.now {
		return 0, datagramPath{}
	}
	// The path of a member depends on its size. What lies between two sizes
	// that wait waits as well.
	low, high := s.datagramDataLen(head), s.datagramDataLen(head)
	for i := 1; i < min(len(f.queue), datagramPassLimit); i++ {
		o := &f.queue[i]
		n := s.datagramDataLen(o)
		same := o.opts.Carrier == head.opts.Carrier
		if same && low <= n && n <= high || o.egress.Guarded() || o.deadline <= s.now {
			continue
		}
		if path := s.datagramPathFor(o, true); path.pipe != nil {
			return i, path
		}
		if same {
			low, high = min(low, n), max(high, n)
		}
	}
	return 0, datagramPath{}
}

// mixed reports whether a member from first on, within reach of a pass,
// differs from the head in what its path depends on.
func (f *datagramFlow) mixed(first int) bool {
	head := &f.queue[0]
	for i := first; i < min(len(f.queue), datagramPassLimit); i++ {
		if o := &f.queue[i]; o.n != head.n || o.opts.Carrier != head.opts.Carrier {
			return true
		}
	}
	return false
}

// mayPass reports whether a member from first on, which has just arrived,
// could pass the head.
func (s *Session) mayPass(f *datagramFlow, first int) bool {
	return first < datagramPassLimit && f.pass == 0 && !f.route.channel &&
		(f.route.pipe == nil || !s.lane0Open(f.route.pipe)) && f.mixed(first)
}

// passHeldHeads lets others pass the heads that wait for p's lane 0, which
// has become busy.
func (s *Session) passHeldHeads(p *Pipe) {
	if s.shp != nil || !s.feat.CarrierDatagrams && len(s.pipes) < 2 {
		return
	}
	for _, f := range s.dg.active {
		if f.route.pipe == p && !f.route.channel && len(f.queue) > 1 && f.mixed(1) {
			s.routeDatagram(f)
		}
	}
}

// advancePass moves the passing member to the front, to leave.
func (f *datagramFlow) advancePass() {
	if i := f.pass; i != 0 {
		f.pass = 0
		o := f.queue[i]
		copy(f.queue[1:i+1], f.queue[:i])
		f.queue[0] = o
		f.resumWaits(i)
	}
}

// undoPass returns a member that could not leave after all to its place.
func (s *Session) undoPass(f *datagramFlow) {
	i := 0
	for i+1 < len(f.queue) && f.queue[i+1].admission < f.queue[0].admission {
		i++
	}
	if i != 0 {
		o := f.queue[0]
		copy(f.queue[:i], f.queue[1:i+1])
		f.queue[i] = o
		f.resumWaits(i)
		s.routeDatagram(f)
	}
}

// resumWaits follows a move among the members up to last.
func (f *datagramFlow) resumWaits(last int) {
	f.sampled = 0
	if last >= f.front {
		f.sumWaits()
		return
	}
	rest := emptyWaits()
	if last+1 < f.front {
		rest = f.queue[last+1].wait.rest
	}
	for i := last; i >= 0; i-- {
		rest = rest.join(f.queue[i].waitSummary())
		f.queue[i].wait.rest = rest
	}
}

// requeueAsRecord returns an original that the channel refused for its size
// to its place in the queue, to leave in a record under the Sequence it has.
// The receipt's handoff and storage pass to it.
func (s *Session) requeueAsRecord(x *ChannelOut) bool {
	r, f := x.channelReceipt, x.flow
	if !r.records || x.Deadline <= s.now || s.err != nil || s.state >= StateClosing || r.stream != nil && r.stream.flowEnded() {
		return false
	}
	buf := r.backing
	if buf == nil {
		buf = reservedBacking(s.datagramMemory, 0)
		buf.B = x.Frame // its capacity is the receipt's charge
	}
	head := int(r.head)
	data := x.Frame[len(x.Frame)-head-r.payload:]
	o := outDgram{st: r.stream, handoff: r.handoff, data: dgramView{storage: buf, head: data[:head:head], payload: data[head:]},
		opts: DatagramOptions{Carrier: datagramRecordOnly, Copy: DatagramSingle}, deadline: x.Deadline, admission: r.admission, n: r.payload, at: r.at}
	if s.shp != nil {
		s.settleFlowDelay(f)
	}
	i, _ := slices.BinarySearchFunc(f.queue, o.admission, func(o outDgram, admission uint64) int { return cmp.Compare(o.admission, admission) })
	f.queue = slices.Insert(f.queue, i, o)
	f.sampled = 0
	f.sumWaits()
	f.bytes += o.n
	d := s.dg
	d.sendBytes += o.n
	d.sendCount++
	d.armDatagramExpiry(&f.expiry, datagramExpiry{flow: f}, o.deadline)
	if f.active == 0 {
		d.activate(f)
	} else if i == 0 {
		d.oldest.Set(&f.oldest, Time(o.admission))
	}
	s.routeDatagram(f)
	return true
}
