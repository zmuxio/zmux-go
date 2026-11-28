package wire

import "testing"

// A peer of the retired datagram encoding is the same family without
// datagrams: neither end uses them.
func TestDecodeParamsLegacyFlows(t *testing.T) {
	var b []byte
	b = appendParam(b, ParamGoAway, nil)
	b = appendParam(b, ParamRetiredDatagramFlows, nil)
	b = appendParam(b, ParamMaxDatagramFrameSize, []byte{0x44, 0xb0})
	var p Params
	if err := DecodeParams(b, &p); err != nil {
		t.Fatal(err)
	}
	if !p.LegacyFlows || p.Has&HasDatagramFamily == 0 || p.Has&HasDatagram != 0 || p.MaxDatagramFrameSize != 0 {
		t.Fatalf("legacy peer %+v", p)
	}
	twice := appendParam(b, ParamRetiredDatagramFlows, nil)
	if err := DecodeParams(twice, &p); err == nil {
		t.Fatal("duplicate legacy parameter accepted")
	}
}
