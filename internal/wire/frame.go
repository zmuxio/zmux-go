// Package wire encodes and decodes the zmux wire format: QMux records,
// frames, transport parameters and stream preambles, with the QUIC
// variable-length integers of package varint. It allocates nothing on the
// decode path: decoded byte fields alias the input.
package wire

import "github.com/zmuxio/zmux-go/varint"

// Frame type codepoints.
const (
	TypePadding           uint64 = 0x00
	TypeResetStream       uint64 = 0x04
	TypeStopSending       uint64 = 0x05
	TypeStream            uint64 = 0x08 // 0x08-0x0f
	TypeMaxData           uint64 = 0x10
	TypeMaxStreamData     uint64 = 0x11
	TypeMaxStreamsBidi    uint64 = 0x12
	TypeMaxStreamsUni     uint64 = 0x13
	TypeDataBlocked       uint64 = 0x14
	TypeStreamDataBlocked uint64 = 0x15
	TypeStreamsBlockedBi  uint64 = 0x16
	TypeStreamsBlockedUni uint64 = 0x17
	TypeCloseTransport    uint64 = 0x1c
	TypeCloseApp          uint64 = 0x1d
	TypeResetStreamAt     uint64 = 0x24
	TypeDatagram          uint64 = 0x30
	TypeDatagramLen       uint64 = 0x31
	TypeDatagramAck       uint64 = 0x28bbd99f
	TypeTransportParams   uint64 = 0x3f5153300d0a0d0a
	TypePingRequest       uint64 = 0x348c67529ef8c7bd
	TypePingResponse      uint64 = 0x348c67529ef8c7be
	TypeGoAway            uint64 = 0x1911f43e
	TypePriorityUpdate    uint64 = 0x073d08cf
	TypePipeAck           uint64 = 0x0b2b3eeb
	TypePipeQuality       uint64 = 0x0d869ed8
	TypePipeLane          uint64 = 0x3a05a1c9
	TypePipePing          uint64 = 0x269b43e6
	TypePipeAbandon       uint64 = 0x23b35b74
	TypePipeStatus        uint64 = 0x227b2811
	TypeSessionEpoch      uint64 = 0x024e93eb
)

// SESSION_EPOCH phases.
const (
	EpochOffer  = 0
	EpochAnswer = 1
)

// FirstFrameTypes are the frame types that may begin a carrier's first
// record: their encodings begin with ff, 9a
// and ba, never 03.
var FirstFrameTypes = [...]uint64{TypeTransportParams, TypePipeLane}

// STREAM frame type bits.
const (
	StreamBitFin = 0x01
	StreamBitLen = 0x02
	StreamBitOff = 0x04
)

// Kind classifies a decoded frame.
type Kind uint8

const (
	KindPadding Kind = iota
	KindStream
	KindResetStream
	KindResetStreamAt
	KindStopSending
	KindMaxData
	KindMaxStreamData
	KindMaxStreams
	KindDataBlocked
	KindStreamDataBlocked
	KindStreamsBlocked
	KindClose
	KindDatagram
	KindTransportParams
	KindPing
	KindGoAway
	KindPriorityUpdate
	KindPipeAck
	KindPipeLane
	KindPipePing
	KindPipeAbandon
	KindPipeStatus
	KindSessionEpoch
	KindDatagramAck
	KindPipeQuality
)

var kindNames = [...]string{"PADDING", "STREAM", "RESET_STREAM", "RESET_STREAM_AT", "STOP_SENDING",
	"MAX_DATA", "MAX_STREAM_DATA", "MAX_STREAMS", "DATA_BLOCKED", "STREAM_DATA_BLOCKED",
	"STREAMS_BLOCKED", "CONNECTION_CLOSE", "DATAGRAM", "QX_TRANSPORT_PARAMETERS", "QX_PING",
	"GOAWAY", "PRIORITY_UPDATE", "PIPE_ACK", "PIPE_LANE", "PIPE_PING",
	"PIPE_ABANDON", "PIPE_STATUS", "SESSION_EPOCH", "DATAGRAM_ACK", "PIPE_QUALITY"}

func (k Kind) String() string { return kindNames[k] }

// AckEliciting reports whether a frame of this kind elicits a PIPE_ACK.
func (k Kind) AckEliciting() bool {
	return k != KindPadding && k != KindPipeAck && k != KindPipeQuality && k != KindDatagramAck && k != KindClose
}

// Frame is one decoded frame. Byte fields borrow contiguous input when available.
type Frame struct {
	Data        []byte // STREAM, DATAGRAM data; CONNECTION_CLOSE reason; QX_TP block
	LaneKey     []byte
	Share       []byte // SESSION_EPOCH offer or answer; Status is the phase, Seq the epoch
	Locator     []byte // SESSION_EPOCH offer or answer, empty to keep the sender's
	Body        []byte // SESSION_EPOCH: the bytes from Phase through Locator
	Entries     []byte // PIPE_ACK or PIPE_QUALITY entries, validated
	dataParts   Parts  // split STREAM payload
	DatagramAck DatagramAck
	Type        uint64 // wire frame type
	TypeLen     int    // bytes of the type field
	StreamID    uint64
	Offset      uint64
	Code        uint64
	FinalSize   uint64
	Reliable    uint64
	Value       uint64 // MAX_*, *_BLOCKED limit, QX_PING seq, PRIORITY_UPDATE seq
	ErrFrame    uint64 // CONNECTION_CLOSE frame type
	MaxBidi     uint64
	MaxUni      uint64
	PipeID      uint64
	Lane        uint64
	Seq         uint64
	Status      uint64
	Priority    uint64
	AckTime     uint64 // PIPE_ACK: the sender's clock when written, in microseconds (HasAckTime)
	Count       int    // PADDING run length, PIPE_ACK entry count
	Kind        Kind
	Fin         bool
	HasOff      bool
	HasLen      bool
	Bidi        bool
	App         bool
	Response    bool
	Urgency     uint8
	Incr        bool
	HasAckTime  bool // PIPE_ACK: AckTime was on the wire
}

// DataLen returns the payload length across both STREAM ranges.
func (f *Frame) DataLen() int {
	if f.dataParts.source != nil || len(f.dataParts.Tail) != 0 {
		return f.dataParts.Len()
	}
	return len(f.Data)
}

func (f *Frame) appendData(b []byte) []byte {
	if f.DataLen() == len(f.Data) {
		return append(b, f.Data...)
	}
	return f.dataParts.AppendTo(b)
}

// AckEntry is one PIPE_ACK entry.
type AckEntry struct{ PipeID, Lane, Position, Delay uint64 }

// AckIter iterates validated PIPE_ACK entries without allocating.
type AckIter struct{ b []byte }

// Iter returns an iterator over the frame's PIPE_ACK entries.
func (f *Frame) Iter() AckIter { return AckIter{f.Entries} }

// Next returns the next entry.
func (it *AckIter) Next() (AckEntry, bool) {
	var e AckEntry
	if len(it.b) == 0 {
		return e, false
	}
	var n int
	e.PipeID, n = varint.ConsumeVarint(it.b)
	it.b = it.b[n:]
	e.Lane, n = varint.ConsumeVarint(it.b)
	it.b = it.b[n:]
	e.Position, n = varint.ConsumeVarint(it.b)
	it.b = it.b[n:]
	e.Delay, n = varint.ConsumeVarint(it.b)
	it.b = it.b[n:]
	return e, true
}

type reader struct {
	data Parts
	i    int
	bad  bool
}

func (r *reader) len() int { return r.data.Len() }

func (r *reader) rangeOf(lo, hi int) Parts { return r.data.Slice(lo, hi) }

func (r *reader) varint() uint64 {
	if r.bad {
		return 0
	}
	head := r.data.contiguousAt(r.i)
	v, n := varint.ConsumeVarint(head)
	if n == 0 && len(head) != r.len()-r.i {
		v, n = r.rangeOf(r.i, r.len()).splitVarint()
	}
	if n == 0 {
		r.bad = true
		return 0
	}
	r.i += n
	return v
}

func (r *reader) byte() byte {
	if r.bad || r.i >= r.len() {
		r.bad = true
		return 0
	}
	c := r.data.Byte(r.i)
	r.i++
	return c
}

func (r *reader) parts(n uint64) Parts {
	if r.bad || n > uint64(r.len()-r.i) {
		r.bad = true
		return Parts{}
	}
	s := r.rangeOf(r.i, r.i+int(n))
	r.i += int(n)
	return s
}

func (r *reader) bytes(n uint64) []byte { return r.parts(n).Contiguous() }

const max60 = 1 << 60

// DecodeFrame decodes the frame at the start of b, which holds the rest of
// the record. It returns the frame length. A non-minimal frame type is
// reported as PROTOCOL_VIOLATION only after the frame decoded completely
// (errors of a complete frame take precedence over feature gating).
func DecodeFrame(b []byte, f *Frame) (int, *Error) {
	return DecodeFrameParts(Parts{Head: b}, f)
}

// DecodeFrameParts uses the same syntax with a bounded two-block view.
// A split STREAM keeps both parts; other byte fields remain contiguous.
func DecodeFrameParts(p Parts, f *Frame) (int, *Error) {
	return DecodeFrameWith(p, f, Syntax{})
}

// Syntax is the part of the frame syntax a session negotiates.
type Syntax struct {
	// AckTime: PIPE_ACK carries ACK Time (zmux_ack_time in use,
	// MULTIPATH.md Section 6.2).
	AckTime bool
}

// DecodeFrameWith decodes one frame in the syntax s.
func DecodeFrameWith(p Parts, f *Frame, s Syntax) (int, *Error) {
	*f = Frame{}
	t, tn := p.Varint()
	if tn == 0 {
		return 0, ErrFrame("truncated frame type")
	}
	f.Type, f.TypeLen = t, tn
	r := reader{data: p, i: tn}
	switch {
	case t == TypePadding:
		f.Kind = KindPadding
		n := 1
		for n < p.Len() {
			b := p.contiguousAt(n)
			i := 0
			for i < len(b) && b[i] == 0 {
				i++
			}
			n += i
			if i < len(b) {
				break
			}
		}
		f.Count = n
		r.i = n
	case t >= 0x08 && t <= 0x0f:
		f.Kind = KindStream
		f.StreamID = r.varint()
		if t&StreamBitOff != 0 {
			f.HasOff = true
			f.Offset = r.varint()
		}
		f.Fin = t&StreamBitFin != 0
		length := uint64(r.len() - r.i)
		if t&StreamBitLen != 0 {
			f.HasLen = true
			length = r.varint()
		}
		data := r.parts(length)
		f.Data = data.Head
		if data.source != nil || len(data.Tail) != 0 {
			f.dataParts = data
		}
		if !r.bad && f.Offset+length > varint.MaxVarint {
			return 0, ErrFrame("stream offset plus length above 2^62-1")
		}
	case t == TypeResetStream:
		f.Kind = KindResetStream
		f.StreamID, f.Code, f.FinalSize = r.varint(), r.varint(), r.varint()
	case t == TypeResetStreamAt:
		f.Kind = KindResetStreamAt
		f.StreamID, f.Code, f.FinalSize, f.Reliable = r.varint(), r.varint(), r.varint(), r.varint()
		if !r.bad && f.Reliable > f.FinalSize {
			return 0, ErrFrame("reliable size above final size")
		}
	case t == TypeStopSending:
		f.Kind = KindStopSending
		f.StreamID, f.Code = r.varint(), r.varint()
	case t == TypeMaxData:
		f.Kind = KindMaxData
		f.Value = r.varint()
	case t == TypeMaxStreamData:
		f.Kind = KindMaxStreamData
		f.StreamID, f.Value = r.varint(), r.varint()
	case t == TypeMaxStreamsBidi || t == TypeMaxStreamsUni:
		f.Kind = KindMaxStreams
		f.Bidi = t == TypeMaxStreamsBidi
		f.Value = r.varint()
		if !r.bad && f.Value > max60 {
			return 0, ErrFrame("MAX_STREAMS above 2^60")
		}
	case t == TypeDataBlocked:
		f.Kind = KindDataBlocked
		f.Value = r.varint()
	case t == TypeStreamDataBlocked:
		f.Kind = KindStreamDataBlocked
		f.StreamID, f.Value = r.varint(), r.varint()
	case t == TypeStreamsBlockedBi || t == TypeStreamsBlockedUni:
		f.Kind = KindStreamsBlocked
		f.Bidi = t == TypeStreamsBlockedBi
		f.Value = r.varint()
		if !r.bad && f.Value > max60 {
			return 0, ErrFrame("STREAMS_BLOCKED above 2^60")
		}
	case t == TypeCloseTransport || t == TypeCloseApp:
		f.Kind = KindClose
		f.App = t == TypeCloseApp
		f.Code = r.varint()
		if !f.App {
			f.ErrFrame = r.varint()
		}
		f.Data = r.bytes(r.varint())
	case t == TypeDatagram || t == TypeDatagramLen:
		f.Kind = KindDatagram
		if t == TypeDatagramLen {
			f.HasLen = true
			f.Data = r.bytes(r.varint())
		} else {
			f.Data = r.bytes(uint64(r.len() - r.i))
		}
	case t == TypeDatagramAck:
		f.Kind = KindDatagramAck
		var err *Error
		f.DatagramAck, err = decodeDatagramAck(&r)
		if err != nil {
			return 0, err
		}
	case t == TypeTransportParams:
		f.Kind = KindTransportParams
		f.Data = r.bytes(r.varint())
	case t == TypePingRequest || t == TypePingResponse:
		f.Kind = KindPing
		f.Response = t == TypePingResponse
		f.Value = r.varint()
	case t == TypeGoAway:
		f.Kind = KindGoAway
		f.MaxBidi, f.MaxUni, f.Code = r.varint(), r.varint(), r.varint()
		if !r.bad && (f.MaxBidi > max60 || f.MaxUni > max60) {
			return 0, ErrFrame("GOAWAY watermark above 2^60")
		}
	case t == TypePriorityUpdate:
		f.Kind = KindPriorityUpdate
		f.StreamID, f.Seq = r.varint(), r.varint()
		p := r.byte()
		if !r.bad {
			if p&0x0f != 0 {
				return 0, ErrFrame("PRIORITY_UPDATE reserved bits")
			}
			f.Urgency, f.Incr = p>>5, p&0x10 != 0
		}
	case t == TypePipeAck:
		f.Kind = KindPipeAck
		if s.AckTime {
			f.AckTime, f.HasAckTime = r.varint(), true
		}
		cnt := r.varint()
		if !r.bad && cnt == 0 {
			return 0, ErrFrame("PIPE_ACK without entries")
		}
		start := r.i
		var pp, pl uint64
		for i := uint64(0); i < cnt && !r.bad; i++ {
			p, l := r.varint(), r.varint()
			r.varint()
			r.varint()
			if !r.bad && i > 0 && (p < pp || p == pp && l <= pl) {
				return 0, ErrFrame("PIPE_ACK entries not increasing")
			}
			pp, pl = p, l
		}
		if !r.bad {
			f.Count = int(cnt)
			f.Entries = r.rangeOf(start, r.i).Contiguous()
		}
	case t == TypePipeQuality:
		f.Kind = KindPipeQuality
		if err := decodePipeQuality(&r, f); err != nil {
			return 0, err
		}
	case t == TypePipeLane:
		f.Kind = KindPipeLane
		f.LaneKey = r.bytes(16)
		f.PipeID, f.Lane = r.varint(), r.varint()
	case t == TypePipePing:
		f.Kind = KindPipePing
	case t == TypePipeAbandon:
		f.Kind = KindPipeAbandon
		f.PipeID, f.Code = r.varint(), r.varint()
	case t == TypePipeStatus:
		f.Kind = KindPipeStatus
		f.PipeID, f.Seq, f.Status, f.Priority = r.varint(), r.varint(), r.varint(), r.varint()
		if !r.bad && f.Status > PipeStatusHeld {
			return 0, ErrFrame("PIPE_STATUS status")
		}
	case t == TypeSessionEpoch:
		f.Kind = KindSessionEpoch
		start := r.i
		f.Status = uint64(r.byte())
		if !r.bad && f.Status > EpochAnswer {
			return 0, &Error{Code: ProtocolViolation, FrameType: t, Reason: "SESSION_EPOCH phase"}
		}
		f.Seq = r.varint()
		f.Share = r.bytes(r.varint())
		f.Locator = r.bytes(uint64(r.byte()))
		if !r.bad {
			f.Body = r.rangeOf(start, r.i).Contiguous()
		}
	default:
		return 0, &Error{Code: FrameEncodingError, FrameType: t, Reason: "unknown or prohibited frame type"}
	}
	if r.bad {
		return 0, &Error{Code: FrameEncodingError, FrameType: t, Reason: "truncated " + f.Kind.String()}
	}
	if tn != varint.SizeVarint(t) {
		return r.i, &Error{Code: ProtocolViolation, FrameType: t, Reason: "frame type not minimally encoded"}
	}
	return r.i, nil
}

// PIPE_STATUS Status values (MULTIPATH.md Section 9).
const (
	PipeStatusAvailable uint64 = 0
	PipeStatusStandby   uint64 = 1
	PipeStatusHeld      uint64 = 2 // only once zmux_pipe_hold is negotiated
)
