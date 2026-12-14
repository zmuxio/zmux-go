package wire

import (
	"testing"
)

// V-H1..V-H3: Status 2 decodes and passes the gate whenever multipath is
// in use; Status 3 never decodes.
func TestPipeStatusHeld(t *testing.T) {
	b := AppendPipeStatus(nil, 3, 4, PipeStatusHeld, 0)
	var f Frame
	if _, err := DecodeFrame(b, &f); err != nil || f.Status != PipeStatusHeld {
		t.Fatalf("decode: %v %d", err, f.Status)
	}
	if err := CheckGate(&f, &Gates{Multipath: true}); err != nil {
		t.Fatal(err)
	}
	b = AppendPipeStatus(nil, 3, 4, 3, 0)
	if _, err := DecodeFrame(b, &f); err == nil || err.Code != FrameEncodingError {
		t.Fatalf("status 3: %v", err)
	}
}
