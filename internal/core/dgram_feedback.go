package core

import (
	"math"
	"slices"
	"sort"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

const (
	// A short history keeps recent dispatches after their confirmation so
	// that a quiet path still has evidence to show.
	datagramHistory           = 1024
	datagramObservationWindow = 10 * Second
	datagramReportSpacing     = 25 * Millisecond
	// One report encodes at most this many ranges of at least two bytes.
	datagramReportRoom   = wire.DatagramAckMaxSize - 64
	datagramReportRanges = datagramReportRoom/2 + 2
)

type datagramFeedback struct {
	received [2]datagramArrivals
	sent     [2]datagramDispatches
	pairs    map[datagramPairKey]datagramPair
}

// datagramRange is a run of arrived sequences. The time is the arrival of
// its highest one.
type datagramRange struct {
	lo, hi uint64
	at     Time
}

// datagramArrivals keeps what a report can carry: runs in sequence order,
// at most twice the number that fits, each for one observation window.
type datagramArrivals struct {
	ranges []datagramRange
	timer  Deadline[datagramReport]
	sentAt Time
	sent   bool
}

type datagramReport struct {
	pipe    *Pipe
	channel uint8
}

const datagramNoEarlyAck = math.MaxUint32

type datagramDispatch struct {
	seq              uint64
	at               Time
	earlyAfter       uint32 // microseconds to an ACK that overtook the receipt
	earlyDelay       uint32 // delays beyond the observation window cannot yield timing
	generation       uint32
	acknowledged     bool
	pending, refused bool
	earlyLargest     bool
}

// datagramDispatches holds the dispatches of one path and channel in
// sequence order. The history covers everything a report can still
// confirm. Older entries remain as counts.
type datagramDispatches struct {
	entries            fifo[datagramDispatch]
	space              ackSpace[datagramDispatch]
	retired            [2]datagramRetired
	gap                Time // entries dispatched before this instant were lost to the budget
	rtt, variation     Duration
	samples            uint64
	timingGeneration   uint64
	sampledAt          Time
	acknowledged       uint64
	covered            uint64 // one past the highest sequence reported on
	recent             [3]Time
	loss               datagramLoss
	source             datagramSource
	lossRun, timingRun uint64
}

// datagramRetired counts the entries that left the history, by the half
// observation window of their dispatch.
type datagramRetired struct {
	half                 Time
	arrived, unconfirmed uint64
}

const datagramHalfWindow = datagramObservationWindow / 2

type datagramLoss struct {
	at        Time
	finalized uint64
	lost      uint64
	set       bool
}

func (p *Pipe) feedback() *datagramFeedback {
	if p.datagramFeedback == nil {
		p.datagramFeedback = &datagramFeedback{}
	}
	return p.datagramFeedback
}

func (s *Session) datagramArrival(p *Pipe, channel bool, seq uint64) {
	if p == nil || p.in == nil || p.in.ended || !s.feat.Family || s.gates.MaxDatagram == 0 {
		return
	}
	s.dgState()
	c := uint8(b2i(channel))
	h := &p.feedback().received[c]
	s.recordDatagramArrival(h, seq)
	if h.timer.index == 0 {
		s.armDatagramReport(p, c, h)
		s.datagramReportTimeout(s.now)
	}
}

func (s *Session) recordDatagramArrival(h *datagramArrivals, seq uint64) {
	r := h.ranges
	n := len(r)
	i := n // the first run that ends at or above seq
	if n > 0 && r[n-1].hi >= seq {
		i = sort.Search(n, func(i int) bool { return r[i].hi >= seq })
		if r[i].hi == seq {
			r[i].at = s.now
			return
		}
		if r[i].lo <= seq {
			return
		}
	}
	below, above := i > 0 && r[i-1].hi == seq-1, i < n && r[i].lo == seq+1
	switch {
	case below && above:
		r[i].lo = r[i-1].lo
		h.ranges = slices.Delete(r, i-1, i)
		return
	case below:
		r[i-1].hi, r[i-1].at = seq, s.now
		return
	case above:
		r[i].lo = seq
		return
	}
	if n == cap(r) {
		drop := 0
		if n >= 2*datagramReportRanges {
			drop = datagramReportRanges
		} else if !observationRoom(s, &h.ranges, max(32, 2*n)) {
			if n == 0 {
				return
			}
			drop = (n + 1) / 2
		}
		// The next report would not reach the oldest runs.
		if drop != 0 {
			h.ranges = slices.Delete(r, 0, drop)
			i = max(0, i-drop)
		}
	}
	h.ranges = slices.Insert(h.ranges, i, datagramRange{lo: seq, hi: seq, at: s.now})
}

func (s *Session) datagramDispatch(p *Pipe, channel bool, seq uint64) {
	s.datagramDispatchAt(p, channel, seq, s.now)
}

func (s *Session) datagramDispatchAt(p *Pipe, channel bool, seq uint64, at Time) {
	if !s.feat.Family || !s.gates.DatagramAck {
		return
	}
	s.trackDatagram(p, &p.feedback().sent[b2i(channel)], datagramDispatch{seq: seq, at: at})
}

func (s *Session) datagramDispatchPending(p *Pipe, seq uint64) {
	if s.feat.Family && s.gates.DatagramAck {
		s.trackDatagram(p, &p.feedback().sent[1], datagramDispatch{seq: seq, at: s.now, pending: true, earlyAfter: datagramNoEarlyAck})
	}
}

func (s *Session) datagramDispatchDone(p *Pipe, seq uint64, failed bool) {
	if p.datagramFeedback == nil {
		return
	}
	h := &p.datagramFeedback.sent[1]
	i := h.find(seq)
	if i == h.entries.n {
		return
	}
	e := h.entries.at(i)
	if e.seq != seq || !e.pending {
		return
	}
	e.pending, e.refused = false, failed
	if !failed && e.earlyAfter != datagramNoEarlyAck && p.out != nil {
		h.observe(e, e.at.Add(Duration(e.earlyAfter)*Microsecond), s.now, e.earlyLargest, uint64(e.earlyDelay), p.path().generation)
	}
}

// find returns the index of the first entry at or above seq.
func (h *datagramDispatches) find(seq uint64) int {
	return sort.Search(h.entries.n, func(i int) bool { return h.entries.at(i).seq >= seq })
}

// trackDatagram adds a dispatch. Originals append in sequence order.
// Replicas can follow a newer original, so their place is searched.
func (s *Session) trackDatagram(p *Pipe, h *datagramDispatches, d datagramDispatch) {
	d.generation = uint32(p.path().generation)
	q := &h.entries
	if q.n > datagramHistory {
		s.retireDispatches(p, h, datagramHistory)
	}
	i := q.n
	if i > 0 && q.at(i-1).seq >= d.seq {
		if i = h.find(d.seq); q.at(i).seq == d.seq {
			return
		}
	}
	if !h.space.push(s, q, d) {
		// Without memory the oldest page makes room. What it held can
		// no longer be told from a loss.
		h.gap = s.now
		if q.n == 0 {
			return
		}
		drop := min(q.n, fifoPage-q.head%fifoPage)
		q.drop(drop)
		h.space.settle(s, q)
		if !h.space.push(s, q, d) {
			return
		}
		i = max(0, i-drop)
	}
	if s.conn.rx.pressure && s.dg != nil && s.dg.trim.index == 0 {
		s.dg.expiry.Set(&s.dg.trim, s.now.Add(s.datagramConfirmation(p, h)))
	}
	for j := q.n - 1; j > i; j-- {
		*q.at(j) = *q.at(j - 1)
	}
	*q.at(i) = d
}

// retireDispatches moves the oldest entries to the counts once a report
// cannot change them: they are settled, or older than a round trip and the
// longest wait for a report. The newest keep entries stay.
func (s *Session) retireDispatches(p *Pipe, h *datagramDispatches, keep int) {
	q := &h.entries
	drop := 0
	for cutoff, known := Time(0), false; q.n-drop > keep; drop++ {
		e := q.at(drop)
		if !e.acknowledged && !e.refused {
			if !known {
				cutoff, known = s.now.Add(-s.datagramConfirmation(p, h)), true
			}
			if e.pending || e.at > cutoff {
				break
			}
		}
		if e.refused {
			continue
		}
		half := e.at / Time(datagramHalfWindow)
		r := &h.retired[half%2]
		if r.half != half {
			if r.half > half {
				continue
			}
			*r = datagramRetired{half: half}
		}
		if e.acknowledged {
			r.arrived++
		} else {
			r.unconfirmed++
		}
	}
	if drop != 0 {
		q.drop(drop)
		h.space.settle(s, q)
	}
}

// trimDatagramState gives up under pressure what reports can no longer
// change and the width that recent arrivals no longer justify. What is
// undecided stays until its time has passed, so nothing turns into a gap:
// while the pressure lasts, a timer comes back for it.
func (s *Session) trimDatagramState() {
	if s.dg == nil {
		return
	}
	next := s.trimDatagramWindow()
	for _, p := range s.pipes {
		if f := p.datagramFeedback; f != nil && p.out != nil {
			for c := range f.sent {
				next = min(next, s.trimDispatches(p, &f.sent[c]))
			}
		}
	}
	s.dg.expiry.Set(&s.dg.trim, next)
}

// trimDispatches returns when the rest of the history is decided.
func (s *Session) trimDispatches(p *Pipe, h *datagramDispatches) Time {
	s.retireDispatches(p, h, 0)
	h.space.reclaim(s, &h.entries)
	if h.entries.n == 0 {
		return Never
	}
	wait := s.datagramConfirmation(p, h)
	if at := h.entries.at(h.entries.n - 1).at.Add(wait); at > s.now {
		return at
	}
	return s.now.Add(wait) // for the carrier's outcome
}

// datagramConfirmation is how long a report may take: one round trip, the
// wait for a turn under the limit of reports per second, and the spacing.
func (s *Session) datagramConfirmation(p *Pipe, h *datagramDispatches) Duration {
	rtt, _ := p.srtt()
	if h.samples != 0 && s.now.Sub(h.sampledAt) < datagramObservationWindow {
		rtt = max(rtt, h.rtt+4*h.variation)
	}
	return min(datagramObservationWindow, rtt+Second+s.datagramAckSpacing(p))
}

func (s *Session) onDatagramAck(a *wire.DatagramAck) {
	p := s.pipe(a.PipeID)
	if p == nil || p.out == nil || p.datagramFeedback == nil {
		return
	}
	h := &p.datagramFeedback.sent[a.Channel]
	q := &h.entries
	pos := q.n - 1
	floor := a.Largest
	it := a.Iter()
	for lo, hi, ok := it.Next(); ok; lo, hi, ok = it.Next() {
		floor = lo
		for pos >= 0 && q.at(pos).seq > hi {
			pos--
		}
		for pos >= 0 && q.at(pos).seq >= lo {
			e := q.at(pos)
			pos--
			if e.pending {
				if e.earlyAfter == datagramNoEarlyAck {
					e.earlyAfter = uint32(min(s.now.Sub(e.at)/Microsecond, datagramNoEarlyAck-1))
					e.earlyLargest = e.seq == a.Largest
					e.earlyDelay = uint32(min(a.Delay, uint64(datagramObservationWindow/Microsecond)))
				}
			} else if !e.refused {
				h.observe(e, s.now, s.now, e.seq == a.Largest, a.Delay, p.path().generation)
			}
		}
	}
	// A full report may omit older arrivals. Only the dispatches above
	// every earlier report then remain without any.
	if len(a.Ranges) > datagramReportRoom && floor > h.covered {
		if i := h.find(h.covered); i < q.n && q.at(i).seq < floor {
			h.gap = s.now
		}
	}
	h.covered = max(h.covered, a.Largest+1)
}

func (h *datagramDispatches) observe(e *datagramDispatch, at, now Time, largest bool, delay, generation uint64) {
	elapsed := at.Sub(e.at)
	if e.acknowledged || elapsed >= datagramObservationWindow {
		return
	}
	e.acknowledged = true
	h.acknowledged++
	if !largest || generation&math.MaxUint32 != uint64(e.generation) || elapsed < 0 || delay > uint64(elapsed/Microsecond) {
		return
	}
	if h.timingGeneration != generation {
		h.timingGeneration, h.samples = generation, 0
		h.timingRun++
	}
	if now.Sub(at) >= datagramObservationWindow || h.samples != 0 && at < h.sampledAt {
		return
	}
	sample := elapsed/Microsecond - Duration(delay)
	gap := at.Sub(h.sampledAt)
	if h.samples >= 3 && !h.timingFresh(now, generation) {
		h.timingRun++
	}
	if h.samples == 0 || gap >= datagramObservationWindow {
		h.rtt, h.variation, h.samples = sample*Microsecond, sample/2*Microsecond, 0
	} else {
		rtt, variation := h.rtt/Microsecond, h.variation/Microsecond
		diff := rtt - sample
		if diff < 0 {
			diff = -diff
		}
		// Scale the update by elapsed report intervals, up to full replacement.
		span := max(gap, datagramReportSpacing) / Microsecond
		const meanWindow, deviationWindow = 8 * datagramReportSpacing / Microsecond, 4 * datagramReportSpacing / Microsecond
		h.variation = (variation + (diff-variation)*min(span, deviationWindow)/deviationWindow) * Microsecond
		h.rtt = (rtt + (sample-rtt)*min(span, meanWindow)/meanWindow) * Microsecond
	}
	h.recent[h.samples%3] = at
	h.samples++
	h.sampledAt = at
}

// DatagramPathQuality reports positive arrival evidence for a path and
// channel. Unconfirmed dispatches carry no loss conclusion. Incomplete
// reports that part of the observation window went untracked, so Awaiting
// and Arrived understate the traffic.
type DatagramPathQuality struct {
	Tracking, Awaiting, Arrived, Expired uint64
	RoundTrip, Variation                 Duration
	SampledAt                            Time
	Samples                              uint64
	Incomplete                           bool
}

func (s *Session) DatagramQuality(id uint64, channel bool) (q DatagramPathQuality, ok bool) {
	p := s.pipe(id)
	if p == nil || p.out == nil || p.datagramFeedback == nil {
		return q, false
	}
	h := &p.datagramFeedback.sent[b2i(channel)]
	q.Incomplete = h.gap != 0 && s.now.Sub(h.gap) < datagramObservationWindow
	for _, r := range h.retired {
		if r.half+1 >= s.now/Time(datagramHalfWindow) {
			q.Tracking += r.arrived + r.unconfirmed
			q.Arrived += r.arrived
			q.Awaiting += r.unconfirmed
		}
	}
	for i := range h.entries.n {
		entry := h.entries.at(i)
		if entry.refused || entry.pending {
			continue
		}
		q.Tracking++
		switch {
		case s.now.Sub(entry.at) >= datagramObservationWindow:
			q.Expired++
		case entry.acknowledged:
			q.Arrived++
		default:
			q.Awaiting++
		}
	}
	if h.timingGeneration == p.path().generation && h.samples > 0 && s.now.Sub(h.sampledAt) < datagramObservationWindow {
		q.RoundTrip, q.Variation, q.SampledAt, q.Samples = h.rtt, h.variation, h.sampledAt, h.samples
	}
	return q, q.Tracking != 0 || q.Incomplete
}

// timingFresh requires three recent samples from this path generation.
func (h *datagramDispatches) timingFresh(now Time, generation uint64) bool {
	return h.timingGeneration == generation && h.samples >= 3 && now.Sub(min(h.recent[0], h.recent[1], h.recent[2])) < datagramObservationWindow
}

func (s *Session) datagramAckSpacing(p *Pipe) Duration {
	if p.mp != nil && p.out != nil && p.mp.rtt.has {
		return maxD(datagramReportSpacing, p.mp.rtt.smoothed/4)
	}
	return datagramReportSpacing
}

func (s *Session) updateDatagramReportLimit() {
	if s.dg == nil {
		return
	}
	n := 0
	for _, p := range s.pipes {
		if p.in != nil && !p.in.ended && !p.retired() {
			n += 2
		}
	}
	s.dg.reportLimit = n
	s.resetReportWake()
}

func (s *Session) armDatagramReport(p *Pipe, channel uint8, h *datagramArrivals) {
	at := s.now
	if h.sent {
		at = h.sentAt.Add(s.datagramAckSpacing(p))
	}
	d := &h.timer
	d.Value = datagramReport{p, channel}
	d.Order = int(p.id*2 + uint64(channel))
	s.dg.reportTimers.Set(d, at)
}

func (s *Session) refreshDatagramReports(p *Pipe) {
	if s.dg == nil || p.datagramFeedback == nil {
		return
	}
	for c := range p.datagramFeedback.received {
		h := &p.datagramFeedback.received[c]
		if h.timer.index != 0 && h.sent {
			s.armDatagramReport(p, uint8(c), h)
		}
	}
	s.resetReportWake()
}

func (s *Session) cancelDatagramReports(p *Pipe) {
	if s.dg != nil && p.datagramFeedback != nil {
		for c := range p.datagramFeedback.received {
			s.dg.reportTimers.Cancel(&p.datagramFeedback.received[c].timer)
		}
	}
	s.updateDatagramReportLimit()
}

func (s *Session) resetReportWake() {
	if s.dg.reportWoken && s.nextDatagramReport() > s.now {
		s.dg.reportWoken = false
	}
}

func (s *Session) nextDatagramReport() Time {
	d := s.dg
	if d == nil || s.state >= StateClosing || !s.feat.Family {
		return Never
	}
	next := d.reportTimers.Next()
	if next == Never || d.reportLimit == 0 {
		return Never
	}
	if i := len(d.reportTimes) - d.reportLimit; i >= 0 {
		next = max(next, d.reportTimes[i].Add(Second))
	}
	return next
}

func (s *Session) datagramReportWake() Time {
	if s.dg == nil || s.dg.reportWoken {
		return Never
	}
	return s.nextDatagramReport()
}

func (s *Session) datagramReportTimeout(now Time) {
	if s.datagramReportWake() <= now {
		s.dg.reportWoken = true
		s.wakeAllWriters()
	}
}

func (s *Session) writeDatagramReports(w *recWriter) {
	if s.nextDatagramReport() > s.now {
		return
	}
	d := s.dg
	d.reportWoken = false
	times := d.reportTimes
	for len(times) > 0 && times[0].Add(Second) <= s.now {
		times = times[1:]
	}
	d.reportTimes = times
	for len(d.reportTimes) < d.reportLimit {
		entry := d.reportTimers.Peek()
		if entry == nil || entry.at > s.now {
			break
		}
		item := entry.Value
		h := &item.pipe.datagramFeedback.received[item.channel]
		report := s.makeDatagramReport(item.pipe.id, item.channel, h)
		if len(report) != 0 {
			if !w.frame(len(report), false, func(b []byte) []byte { return append(b, report...) }) {
				d.reportWoken = true // batch room or shaping releases the pending report
				return
			}
			h.sent, h.sentAt = true, s.now
			d.reportTimes = append(d.reportTimes, s.now)
		}
		d.reportTimers.Cancel(entry)
	}
}

func (s *Session) makeDatagramReport(id uint64, channel uint8, h *datagramArrivals) []byte {
	d := s.dg
	keep := h.ranges[:0]
	for _, r := range h.ranges {
		if s.now.Sub(r.at) < datagramObservationWindow {
			keep = append(keep, r)
		}
	}
	h.ranges = keep
	n := len(keep)
	if size := shrinkCap(cap(keep), n, 32); size < cap(keep) {
		var packed []datagramRange
		if observationRoom(s, &packed, size) {
			packed = append(packed, keep...)
			releaseObservations(s, &h.ranges)
			h.ranges, keep = packed, packed
		}
	}
	if n == 0 {
		return nil
	}
	last := keep[n-1]
	ack := wire.DatagramAck{PipeID: id, Channel: channel, Largest: last.hi,
		Delay: uint64(s.now.Sub(last.at) / Microsecond), FirstRange: last.hi - last.lo, Ranges: d.reportRanges[:0]}
	// Stop once the header might not fit beside the ranges at every
	// varint width.
	for i := n - 2; i >= 0 && len(ack.Ranges) <= datagramReportRoom; i-- {
		r := keep[i]
		ack.Ranges = varint.AppendVarint(ack.Ranges, keep[i+1].lo-r.hi-2)
		ack.Ranges = varint.AppendVarint(ack.Ranges, r.hi-r.lo)
		ack.RangeCount++
	}
	d.reportRanges = ack.Ranges
	d.reportFrame = wire.AppendDatagramAck(d.reportFrame[:0], ack)
	return d.reportFrame
}

// releaseDatagramEvidence returns the histories of an ended path.
func (s *Session) releaseDatagramEvidence(p *Pipe) {
	f := p.datagramFeedback
	if f == nil {
		return
	}
	for c := range f.sent {
		releaseObservations(s, &f.received[c].ranges)
		h := &f.sent[c]
		h.space.release(s, &h.entries)
		h.retired = [2]datagramRetired{}
	}
}
