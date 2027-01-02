package core

import "io"

// DrainOutcome is fixed before teardown releases stream and lane state.
type DrainOutcome uint8

const (
	DrainPending DrainOutcome = iota
	DrainHandedOff
	DrainIncomplete
	DrainUnknown
)

func (s *Session) DrainOutcome() DrainOutcome { return s.drain.outcome }

// DrainCause preserves the original carrier failure alongside the session error.
func (s *Session) DrainCause() error { return s.drain.writeErr }

// A shaped suffix may outlive the last stream that contributed to it.
// Observe it before cancelShaping releases its records and reservations.
func (s *Session) hasFrozenWrites() bool {
	if s.shp == nil {
		return false
	}
	for _, p := range s.pipes {
		if p.out == nil {
			continue
		}
		for _, l := range p.out.lanes {
			if f := l.frozen; f != nil {
				first := 0
				if f.next != 0 {
					first = f.writer.b.writes[f.next-1].first
				}
				for _, rec := range f.writer.b.recs[first:] {
					if rec.flags&flagStream != 0 {
						return true
					}
				}
			}
		}
	}
	return false
}

// Capture send obligations before close cancels shaping and releases streams.
// Neither a receive half nor the terminal control frame is a local send.
func (s *Session) prepareDrain() {
	d := &s.drain
	owed := false
	d.unsent, d.discards = 0, false
	note := func(st *Stream) {
		if !st.sendOwed() {
			return
		}
		owed = true
		d.unsent += st.owedPayload()
		sp := &st.snd
		d.discards = d.discards || !sp.reset && sp.finWr
	}
	for _, st := range s.streams {
		note(st)
	}
	for _, st := range s.provisionalStreams() {
		note(st)
	}
	if s.hasFrozenWrites() {
		owed, d.discards = true, true
	}
	d.discards = d.discards || d.unsent != 0
	if owed {
		d.outcome = DrainIncomplete
		return
	}
	if d.writeErr != nil {
		d.outcome = DrainUnknown
		return
	}
	for _, p := range s.pipes {
		if p.out == nil {
			continue
		}
		for _, l := range p.out.lanes {
			if l.streamWrite {
				d.outstanding++
			}
		}
	}
	if d.outstanding == 0 {
		d.outcome = DrainHandedOff
	}
}

// Discarded reports what the end of the session left unsent: the payload no
// carrier took, and whether any output was lost at all. That includes a
// stream's end and payload that a carrier may have taken only in part.
func (s *Session) Discarded() (payload uint64, lost bool) {
	d := &s.drain
	return d.unsent, d.discards || d.outcome == DrainUnknown
}

// owedPayload is the written payload that waits to be sent, for the first
// time or again after its pipe failed.
func (st *Stream) owedPayload() uint64 {
	n := st.unsentPayload()
	sp := &st.snd
	m := sp.mps
	if m == nil {
		return n
	}
	q := &m.resend.q
	for i := q.begin(); q.valid(i); i = q.next(i) {
		r := *q.at(i)
		for lo, end := max(r.lo, sp.q.base, sp.preLen), min(r.hi, sp.sendEnd()); lo < end; {
			gap := m.acked.firstGap(lo, end)
			n += gap.hi - gap.lo
			lo = max(gap.hi, lo+1)
		}
	}
	return n
}

func (st *Stream) sendOwed() bool {
	if !st.hasS || st.cancelled {
		return false
	}
	sp := &st.snd
	// A reset releases only the suffix. Lost records below the reliable
	// boundary still need the ordinary resend check below.
	if sp.reset && sp.sent < sp.resetRel || !sp.reset && !sp.finSent {
		return true
	}
	if m := sp.mps; m != nil && (m.resend.len() != 0 || m.finResend) {
		_, pending := st.sess.planResend(st)
		return pending
	}
	return false
}

// Only the writes already underway at close can complete the drain.
// An earlier single-path failure may still be followed by a peer close.
func (s *Session) settleDrainWrite(b *Batch, n int, err error) {
	d := &s.drain
	if s.state == StateClosed {
		return
	}
	if n < b.Len() && (s.state == StateClosing || !s.feat.Multipath) && d.writeErr == nil && b.missingStreamRecord(n) {
		if err == nil {
			err = io.ErrShortWrite
		}
		d.writeErr = err
	}
	if s.state != StateClosing || d.outstanding == 0 {
		return
	}
	d.outstanding--
	if d.outstanding == 0 {
		if d.writeErr != nil {
			d.outcome = DrainUnknown
		} else {
			d.outcome = DrainHandedOff
		}
	}
}

// A short batch may have lost only a trailing control record or datagram.
func (b *Batch) missingStreamRecord(n int) bool {
	_, records, _ := b.Tally(n, b.owner.info.Framing == FramingRecords, 0)
	for _, r := range b.recs[records:] {
		if r.flags&flagStream != 0 {
			return true
		}
	}
	return false
}
