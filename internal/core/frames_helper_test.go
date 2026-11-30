package core

import "github.com/zmuxio/zmux-go/internal/wire"

// decodeTestFrame decodes a frame a test session wrote. Test sessions run
// the default configuration, whose peers also send zmux_ack_time, so a
// PIPE_ACK carries ACK Time whenever PIPE_ACK is in use.
func decodeTestFrame(b []byte, f *wire.Frame) (int, *wire.Error) {
	return wire.DecodeFrameWith(wire.Parts{Head: b}, f, wire.Syntax{AckTime: true})
}
