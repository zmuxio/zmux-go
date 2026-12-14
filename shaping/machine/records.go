package machine

import "github.com/zmuxio/zmux-go/shaping"

// Two private checkpoints suffice: rejection retains the first sample and
// acceptance retains the last. The compiled program and value tables are immutable.
type recordCursor struct {
	owner       *shaper
	work, first shaper
	count       int
}

func (s *shaper) BeginRecords() shaping.RecordCursor {
	if s.records == nil {
		s.records = &recordCursor{owner: s}
	}
	c := s.records
	copyRecordState(&c.work, s)
	c.count = 0
	return c
}

func (c *recordCursor) Sample(v shaping.RecordView) (p shaping.RecordPlan) {
	if c.count == 1 {
		copyRecordState(&c.first, &c.work)
	}
	c.work.drawRecord(&v, &p)
	c.count++
	return p
}

func (c *recordCursor) Finish(accepted int) {
	switch {
	case accepted == 0:
	case accepted == c.count:
		copyRecordState(c.owner, &c.work)
	case accepted == 1 && c.count > 1:
		copyRecordState(c.owner, &c.first)
	default:
		panic("invalid accepted record prefix")
	}
	c.count = 0
}

func copyRecordState(d, s *shaper) {
	next := *s
	next.records = d.records
	if d.src == nil {
		next.src = s.src.Clone()
	} else {
		d.src.CopyFrom(s.src)
		next.src = d.src
	}
	ms := d.ms
	if len(ms) != len(s.ms) {
		ms = make([]mstate, len(s.ms))
	}
	for i, m := range s.ms {
		m.ctr = append(ms[i].ctr[:0], m.ctr...)
		m.tm = append(ms[i].tm[:0], m.tm...)
		ms[i] = m
	}
	next.ms = ms
	next.pk = copySlice(d.pk, s.pk)
	next.pset = copySlice(d.pset, s.pset)
	next.resets = copySlice(d.resets, s.resets)
	next.transfers = copySlice(d.transfers, s.transfers)
	next.q = copySlice(d.q, s.q)
	next.dues = copySlice(d.dues, s.dues)
	*d = next
}

func copySlice[T any](dst, src []T) []T { return append(dst[:0], src...) }
