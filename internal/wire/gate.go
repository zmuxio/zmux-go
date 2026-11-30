package wire

import "github.com/zmuxio/zmux-go/varint"

// Gates says which frames the receiver accepts in a session:
// features in use, and unilateral announcements the receiver made.
type Gates struct {
	MaxDatagram   uint64 // the receiver's max_datagram_frame_size; 0 = none
	ResetStreamAt bool   // the receiver advertised reset_stream_at
	GoAway        bool
	Priority      bool
	Multipath     bool
	PipeAck       bool
	PeerQuality   bool
	Hold          bool // zmux_pipe_hold negotiated: PIPE_STATUS may carry Status 2
	Lanes         bool // lanes available toward the receiver
	DatagramAck   bool // the peer can report this endpoint's datagrams
}

// CheckGate returns the error for a decoded frame whose feature is not in use:
// a frame of a feature the session did not negotiate is a connection error
// (for DATAGRAM, as RFC 9221 Section 3).
func CheckGate(f *Frame, g *Gates) *Error {
	ok := true
	switch f.Kind {
	case KindPadding, KindStream, KindResetStream, KindStopSending, KindMaxData,
		KindMaxStreamData, KindMaxStreams, KindDataBlocked, KindStreamDataBlocked,
		KindStreamsBlocked, KindClose, KindTransportParams, KindPing:
		// Core frames: always in use.
	case KindResetStreamAt:
		ok = g.ResetStreamAt
	case KindDatagram:
		if g.MaxDatagram == 0 {
			return &Error{Code: ProtocolViolation, FrameType: f.Type, Reason: "DATAGRAM not advertised"}
		}
		// The frame size counts the whole frame (RFC 9221 Section 3).
		size := uint64(1 + len(f.Data))
		if f.HasLen {
			size += uint64(varint.SizeVarint(uint64(len(f.Data))))
		}
		if size > g.MaxDatagram {
			return &Error{Code: ProtocolViolation, FrameType: f.Type, Reason: "DATAGRAM larger than advertised"}
		}
	case KindGoAway:
		ok = g.GoAway
	case KindPriorityUpdate:
		ok = g.Priority
	case KindPipeStatus:
		ok = g.Multipath && (f.Status != PipeStatusHeld || g.Hold)
	case KindPipePing, KindPipeAbandon, KindSessionEpoch:
		ok = g.Multipath
	case KindPipeAck:
		ok = g.Multipath || g.PipeAck
	case KindPipeQuality:
		ok = g.PeerQuality
	case KindPipeLane:
		ok = g.Lanes
	case KindDatagramAck:
		ok = g.DatagramAck
	}
	if !ok {
		return &Error{Code: FrameEncodingError, FrameType: f.Type, Reason: f.Kind.String() + " not in use"}
	}
	return nil
}
