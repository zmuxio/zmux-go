package wire

import (
	"bytes"

	"github.com/zmuxio/zmux-go/varint"
)

// The classes of ClassifyFirstBytes.
const (
	FirstNeedMore = iota // more bytes are needed to tell
	FirstRecord          // the bytes can begin a first record
	FirstOther           // the bytes cannot begin a first record
)

// MaxFirstBytes is the most bytes ClassifyFirstBytes needs: an 8-byte
// Size and the first byte of the frame type.
const MaxFirstBytes = 9

// firstLeads are the first bytes of the encodings of the frame types that
// may begin a first record.
var firstLeads = func() (l [len(FirstFrameTypes)]byte) {
	for i, t := range FirstFrameTypes {
		l[i] = varint.AppendVarint(nil, t)[0]
	}
	return l
}()

func firstLead(b byte) bool {
	for _, l := range firstLeads {
		if b == l {
			return true
		}
	}
	return false
}

// ClassifyFirstBytes tells whether b, the first bytes of a carrier (with
// messages set, the start of its first message), can begin a first record:
// on a byte stream a Size of at least 9 and at most MaxRecordSize, as a
// variable-length integer in any of its encodings (1, 2, 4 or 8 bytes,
// shortest or not), then a first frame type; in
// a message, the first frame type at once. need is the total number of
// bytes needed (at most MaxFirstBytes) for FirstNeedMore, else 0.
func ClassifyFirstBytes(b []byte, messages bool) (class, need int) {
	if len(b) == 0 {
		return FirstNeedMore, 1
	}
	if messages {
		if firstLead(b[0]) {
			return FirstRecord, 0
		}
		return FirstOther, 0
	}
	l := 1 << (b[0] >> 6)
	if l == 1 && b[0] < 9 {
		return FirstOther, 0
	}
	// A Size of at most MaxRecordSize keeps all but its last two bytes
	// zero in the 4- and 8-byte encodings.
	for i := 1; i < min(len(b), l-2); i++ {
		if b[i] != 0 {
			return FirstOther, 0
		}
	}
	if len(b) < l {
		return FirstNeedMore, l + 1
	}
	_, _, fits := FirstRecordSize(b, MaxRecordSize)
	if !fits {
		return FirstOther, 0
	}
	if len(b) == l {
		return FirstNeedMore, l + 1
	}
	if firstLead(b[l]) {
		return FirstRecord, 0
	}
	return FirstOther, 0
}

// laneLead is the first byte of the PIPE_LANE frame type, as firstLeads
// are derived from their types.
var laneLead = varint.AppendVarint(nil, TypePipeLane)[0]

// FirstRecordIsLane tells whether b, the first bytes of a carrier (with
// messages set, of its first message), begin a lane's first record. need
// is the total number of bytes needed when more are wanted, else 0.
func FirstRecordIsLane(b []byte, messages bool) (lane bool, need int) {
	lead := laneLead
	if messages {
		return len(b) > 0 && b[0] == lead, 0
	}
	if len(b) == 0 {
		return false, 1
	}
	_, n, fits := FirstRecordSize(b, MaxRecordSize)
	if n == 0 {
		return false, 1 << (b[0] >> 6)
	}
	if len(b) <= n {
		return false, n + 1
	}
	return fits && b[n] == lead, 0
}

// FirstRecordSize reads a Size field and validates the bootstrap bounds.
// An incomplete Size has width zero.
func FirstRecordSize(b []byte, limit uint64) (size uint64, width int, fits bool) {
	size, width = varint.ConsumeVarint(b)
	return size, width, width != 0 && size >= 9 && size <= limit
}

// The decisions of FirstRecordKind.
const (
	FirstUndecided = iota // more bytes are needed
	FirstSession          // a session's first record (QX_TRANSPORT_PARAMETERS)
	FirstLane             // a lane's first record (PIPE_LANE)
	FirstReject           // not a first record this receiver takes
)

var (
	sessionTypeBytes = varint.AppendVarint(nil, TypeTransportParams)
	laneTypeBytes    = varint.AppendVarint(nil, TypePipeLane)
)

// FirstRecordKind is the full test of the start of a first record on a
// byte stream (SPEC.md Section 6.2): a Size in any of its encodings of at
// least 9 and at most limit, then the whole frame type of
// QX_TRANSPORT_PARAMETERS, or of PIPE_LANE when acceptLane is set. It
// decides as soon as b allows.
func FirstRecordKind(b []byte, limit uint64, acceptLane bool) int {
	_, n, fits := FirstRecordSize(b, limit)
	if n == 0 {
		return FirstUndecided
	}
	if !fits {
		return FirstReject
	}
	rest := b[n:]
	open := false
	for _, c := range []struct {
		typ  []byte
		kind int
		ok   bool
	}{{sessionTypeBytes, FirstSession, true}, {laneTypeBytes, FirstLane, acceptLane}} {
		k := min(len(rest), len(c.typ))
		if !c.ok || !bytes.Equal(rest[:k], c.typ[:k]) {
			continue
		}
		if k == len(c.typ) {
			return c.kind
		}
		open = true
	}
	if open {
		return FirstUndecided
	}
	return FirstReject
}
