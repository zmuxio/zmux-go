package wire

import "github.com/zmuxio/zmux-go/varint"

const (
	MaxPipeQualitySize   = 8192
	MaxQualityIntervalUS = 1_000_000
	qualityEntryMinSize  = 6
	qualityLossPresent   = 1
)

// QualityEntry is one PIPE_QUALITY entry. Interval and Delay are in microseconds.
type QualityEntry struct {
	PipeID, Interval, Delay, Delivered, Load uint64
	Sent, Lost                               uint64
	HasLoss                                  bool
}

func readQualityEntry(r *reader) (e QualityEntry, flags uint64) {
	e.PipeID, e.Interval, e.Delay = r.varint(), r.varint(), r.varint()
	e.Delivered, e.Load, flags = r.varint(), r.varint(), r.varint()
	if flags&qualityLossPresent != 0 {
		e.HasLoss = true
		e.Sent, e.Lost = r.varint(), r.varint()
	}
	return e, flags
}

func decodePipeQuality(r *reader, f *Frame) *Error {
	// Limit the reader to the maximum frame size before visiting entries.
	bounded := *r
	if bounded.len() > MaxPipeQualitySize {
		bounded.data = bounded.data.Slice(0, MaxPipeQualitySize)
	}
	f.Seq = bounded.varint()
	count := bounded.varint()
	if bounded.bad || f.Seq == 0 || count == 0 || count > uint64((bounded.len()-bounded.i)/qualityEntryMinSize) {
		return ErrFrame("PIPE_QUALITY sequence or entry count")
	}
	start := bounded.i
	var prev uint64
	for i := range count {
		e, flags := readQualityEntry(&bounded)
		if bounded.bad || e.Interval == 0 || e.Interval > MaxQualityIntervalUS ||
			flags > qualityLossPresent || (i != 0 && e.PipeID <= prev) {
			return ErrFrame("invalid PIPE_QUALITY entry")
		}
		prev = e.PipeID
	}
	r.i = bounded.i
	f.Count = int(count)
	f.Entries = r.rangeOf(start, r.i).Contiguous()
	return nil
}

// QualityIter iterates validated PIPE_QUALITY entries.
type QualityIter struct{ r reader }

func (f *Frame) QualityEntries() QualityIter {
	return QualityIter{reader{data: Parts{Head: f.Entries}}}
}

func (it *QualityIter) Next() (QualityEntry, bool) {
	if it.r.i == it.r.len() {
		return QualityEntry{}, false
	}
	e, _ := readQualityEntry(&it.r)
	return e, true
}

func AppendPipeQualityHeader(b []byte, sequence uint64, count int) []byte {
	b = varint.AppendVarint(b, TypePipeQuality)
	b = varint.AppendVarint(b, sequence)
	return varint.AppendVarint(b, uint64(count))
}

func AppendQualityEntry(b []byte, e QualityEntry) []byte {
	b = varint.AppendVarint(b, e.PipeID)
	b = varint.AppendVarint(b, e.Interval)
	b = varint.AppendVarint(b, e.Delay)
	b = varint.AppendVarint(b, e.Delivered)
	b = varint.AppendVarint(b, e.Load)
	if e.HasLoss {
		b = varint.AppendVarint(b, qualityLossPresent)
		b = varint.AppendVarint(b, e.Sent)
		return varint.AppendVarint(b, e.Lost)
	}
	return varint.AppendVarint(b, 0)
}
