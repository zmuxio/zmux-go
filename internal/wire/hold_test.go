package wire

import (
	"testing"
)

// V-H4: zmux_pipe_hold is empty, sent only with zmux_multipath, and
// ignored without it.
func TestPipeHoldParameter(t *testing.T) {
	base := Params{Has: HasDatagramFamily | HasMultipath | HasSessionCrypto | HasPipeHold}
	base.SessionCrypto.Suites, base.SessionCrypto.Groups = []uint64{RequiredSuite}, []uint64{RequiredGroup}
	b, err := AppendParams(nil, &base)
	if err != nil {
		t.Fatal(err)
	}
	var p Params
	if err := DecodeParams(b, &p); err != nil || p.Has&HasPipeHold == 0 {
		t.Fatalf("round trip: %v, has %v", err, p.Has&HasPipeHold != 0)
	}
	bad := appendParam(append([]byte(nil), b...), ParamPipeHold, []byte{0})
	if err := DecodeParams(bad, new(Params)); err == nil || err.Code != TransportParameterError {
		t.Fatalf("non-empty value: %v", err)
	}
	only := appendParam(nil, ParamDatagramFamily, nil)
	only = appendParam(only, ParamPipeHold, nil)
	p = Params{}
	if err := DecodeParams(only, &p); err != nil || p.Has&HasPipeHold != 0 {
		t.Fatalf("without zmux_multipath: %v, kept %v", err, p.Has&HasPipeHold != 0)
	}
	noMP := Params{Has: HasDatagramFamily | HasPipeHold}
	if b, _ := AppendParams(nil, &noMP); len(b) != len(appendParam(nil, ParamDatagramFamily, nil)) {
		t.Fatal("zmux_pipe_hold sent without zmux_multipath")
	}
}

// V-H1..V-H3: Status 2 decodes and passes the gate only once holding is
// negotiated; Status 3 never decodes.
func TestPipeStatusHeld(t *testing.T) {
	b := AppendPipeStatus(nil, 3, 4, PipeStatusHeld, 0)
	var f Frame
	if _, err := DecodeFrame(b, &f); err != nil || f.Status != PipeStatusHeld {
		t.Fatalf("decode: %v %d", err, f.Status)
	}
	if err := CheckGate(&f, &Gates{Multipath: true, Hold: true}); err != nil {
		t.Fatal(err)
	}
	if err := CheckGate(&f, &Gates{Multipath: true}); err == nil || err.Code != FrameEncodingError {
		t.Fatalf("not negotiated: %v", err)
	}
	b = AppendPipeStatus(nil, 3, 4, 3, 0)
	if _, err := DecodeFrame(b, &f); err == nil || err.Code != FrameEncodingError {
		t.Fatalf("status 3: %v", err)
	}
}
