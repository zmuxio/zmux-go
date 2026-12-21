package wire

import "testing"

// Only zmux_family identifies the family: a block with other zmux
// parameters but without it is a plain QMux peer's, validated and kept as
// sent, its max_datagram_frame_size included.
func TestDecodeParamsFamilyMarker(t *testing.T) {
	var b []byte
	b = appendParam(b, ParamGoAway, nil)
	b = appendParam(b, ParamMaxDatagramFrameSize, []byte{0x44, 0xb0})
	b = appendParam(b, ParamCarrierDatagrams, nil)
	b = appendParam(b, ParamCarrierDatagramPadding, nil)
	var p Params
	if err := DecodeParams(b, &p); err != nil {
		t.Fatal(err)
	}
	if p.IsZmux() || p.Has&HasGoAway == 0 || p.MaxDatagramFrameSize != 0x4b0 {
		t.Fatalf("block without zmux_family %+v", p)
	}
	if err := DecodeParams(appendParam(b, ParamFamily, nil), &p); err != nil {
		t.Fatal(err)
	}
	if !p.IsZmux() || p.MaxDatagramFrameSize != 0x4b0 {
		t.Fatalf("block with zmux_family %+v", p)
	}
}

// The retired IDs 0x0af391ed (once zmux_datagram_flows), 0x023f6bbd (once
// zmux_pipe_hold) and 0x0e078660 (another peer quality layout) are unknown
// parameters: ignored whatever their value, and not zmux evidence.
func TestDecodeParamsRetiredIgnored(t *testing.T) {
	for _, retired := range []uint64{0x0af391ed, 0x023f6bbd, 0x0e078660} {
		var b []byte
		b = appendParam(b, ParamFamily, nil)
		b = appendParam(b, retired, []byte{1})
		b = appendParam(b, ParamMaxDatagramFrameSize, []byte{0x44, 0xb0})
		var p Params
		if err := DecodeParams(b, &p); err != nil {
			t.Fatal(err)
		}
		if p.Has != HasFamily|HasDatagram || p.MaxDatagramFrameSize != 0x4b0 {
			t.Fatalf("%#x: family peer with the retired ID %+v", retired, p)
		}
		if err := DecodeParams(appendParam(nil, retired, nil), &p); err != nil {
			t.Fatal(err)
		}
		if p.IsZmux() || p.Has != 0 {
			t.Fatalf("%#x: the retired ID alone is kept: %+v", retired, p)
		}
	}
}
