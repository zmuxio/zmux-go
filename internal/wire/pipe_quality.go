package wire

import "github.com/zmuxio/zmux-go/varint"

const (
	MaxPipeQualitySize = 8192
	// MinPipeQualitySize is a frame with one entry of one-byte fields.
	MinPipeQualitySize  = 4 + 1 + 2 + qualityEntryMinSize
	qualityEntryMinSize = 5 // five fields in either table
)

// QualityEntry is one delivery entry of PIPE_QUALITY, times in microseconds.
type QualityEntry struct {
	PipeID, Interval, Delay, Delivered, Load uint64
}

// QualityLoss is one loss entry of PIPE_QUALITY: what the counters of the
// physical carrier under PipeID gained over Interval, which ended Delay
// before the report was committed, times in microseconds.
type QualityLoss struct {
	PipeID, Interval, Delay, Sent, Lost uint64
}

func readQualityEntry(r *reader) QualityEntry {
	return QualityEntry{PipeID: r.varint(), Interval: r.varint(), Delay: r.varint(), Delivered: r.varint(), Load: r.varint()}
}

func readQualityLoss(r *reader) QualityLoss {
	return QualityLoss{PipeID: r.varint(), Interval: r.varint(), Delay: r.varint(), Sent: r.varint(), Lost: r.varint()}
}

// readQualityTable validates a table, its count first: both kinds of entry
// begin with a Pipe ID, strictly increasing, and a positive interval.
func readQualityTable(r *reader) (count uint64, ok bool) {
	count = r.varint()
	if r.bad || count > uint64((r.len()-r.i)/qualityEntryMinSize) {
		return 0, false
	}
	var prev uint64
	for i := range count {
		e := readQualityEntry(r)
		if r.bad || e.Interval == 0 || i != 0 && e.PipeID <= prev {
			return 0, false
		}
		prev = e.PipeID
	}
	return count, true
}

func decodePipeQuality(r *reader, f *Frame) *Error {
	// Limit the reader to the maximum frame size before visiting entries.
	bounded := *r
	if bounded.len() > MaxPipeQualitySize {
		bounded.data = bounded.data.Slice(0, MaxPipeQualitySize)
	}
	f.Seq = bounded.varint()
	if bounded.bad || f.Seq == 0 {
		return ErrFrame("PIPE_QUALITY sequence")
	}
	start := bounded.i
	entries, ok := readQualityTable(&bounded)
	if !ok {
		return ErrFrame("invalid PIPE_QUALITY delivery entries")
	}
	losses, ok := readQualityTable(&bounded)
	if !ok {
		return ErrFrame("invalid PIPE_QUALITY loss entries")
	}
	if entries == 0 && losses == 0 {
		return ErrFrame("PIPE_QUALITY without entries")
	}
	r.i = bounded.i
	f.Entries = r.rangeOf(start, r.i).Contiguous()
	return nil
}

// QualityIter iterates the two tables of a validated PIPE_QUALITY: the
// delivery entries with Next until it returns false, then the loss entries
// with NextLoss.
type QualityIter struct {
	r    reader
	left uint64 // entries of the current table
	loss bool
}

func (f *Frame) QualityEntries() QualityIter {
	it := QualityIter{r: reader{data: Parts{Head: f.Entries}}}
	it.left = it.r.varint()
	return it
}

func (it *QualityIter) Next() (QualityEntry, bool) {
	if it.loss || it.left == 0 {
		return QualityEntry{}, false
	}
	it.left--
	return readQualityEntry(&it.r), true
}

// NextLoss returns the next loss entry, passing over delivery entries not
// read yet.
func (it *QualityIter) NextLoss() (QualityLoss, bool) {
	if !it.loss {
		for it.left > 0 {
			it.Next()
		}
		it.loss, it.left = true, it.r.varint()
	}
	if it.left == 0 {
		return QualityLoss{}, false
	}
	it.left--
	return readQualityLoss(&it.r), true
}

// AppendPipeQuality appends a PIPE_QUALITY whose tables are entries and
// losses, the encoded entries of each behind their counts.
func AppendPipeQuality(b []byte, sequence uint64, count int, entries []byte, lossCount int, losses []byte) []byte {
	b = varint.AppendVarint(b, TypePipeQuality)
	b = varint.AppendVarint(b, sequence)
	b = append(varint.AppendVarint(b, uint64(count)), entries...)
	return append(varint.AppendVarint(b, uint64(lossCount)), losses...)
}

// PipeQualitySize is the size of AppendPipeQuality with tables of the given
// counts and encoded sizes.
func PipeQualitySize(sequence uint64, count, entries, lossCount, losses int) int {
	return varint.SizeVarint(TypePipeQuality) + varint.SizeVarint(sequence) +
		varint.SizeVarint(uint64(count)) + entries + varint.SizeVarint(uint64(lossCount)) + losses
}

// QualityEntrySize returns the length of e in the delivery table.
func QualityEntrySize(e QualityEntry) int {
	return varint.SizeVarint(e.PipeID) + varint.SizeVarint(e.Interval) + varint.SizeVarint(e.Delay) +
		varint.SizeVarint(e.Delivered) + varint.SizeVarint(e.Load)
}

// QualityLossSize returns the length of l in the loss table.
func QualityLossSize(l QualityLoss) int {
	return varint.SizeVarint(l.PipeID) + varint.SizeVarint(l.Interval) + varint.SizeVarint(l.Delay) +
		varint.SizeVarint(l.Sent) + varint.SizeVarint(l.Lost)
}

func AppendQualityEntry(b []byte, e QualityEntry) []byte {
	b = varint.AppendVarint(b, e.PipeID)
	b = varint.AppendVarint(b, e.Interval)
	b = varint.AppendVarint(b, e.Delay)
	b = varint.AppendVarint(b, e.Delivered)
	return varint.AppendVarint(b, e.Load)
}

func AppendQualityLoss(b []byte, l QualityLoss) []byte {
	b = varint.AppendVarint(b, l.PipeID)
	b = varint.AppendVarint(b, l.Interval)
	b = varint.AppendVarint(b, l.Delay)
	b = varint.AppendVarint(b, l.Sent)
	return varint.AppendVarint(b, l.Lost)
}
