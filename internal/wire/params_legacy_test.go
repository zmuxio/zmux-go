package wire

import "testing"

// An earlier endpoint of the family, with the retired datagram parameter
// or with zmux evidence alone, is the same family without datagrams:
// neither end uses them.
func TestDecodeParamsLegacyDatagrams(t *testing.T) {
	for _, tc := range []struct {
		name    string
		retired bool
	}{{"retired flows", true}, {"no family", false}} {
		var b []byte
		b = appendParam(b, ParamGoAway, nil)
		if tc.retired {
			b = appendParam(b, ParamRetiredDatagramFlows, nil)
		}
		b = appendParam(b, ParamMaxDatagramFrameSize, []byte{0x44, 0xb0})
		var p Params
		if err := DecodeParams(b, &p); err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !p.LegacyDatagrams || p.Has&HasDatagramFamily == 0 || p.Has&HasDatagram != 0 || p.MaxDatagramFrameSize != 0 {
			t.Fatalf("%s: legacy peer %+v", tc.name, p)
		}
		if !tc.retired {
			continue
		}
		twice := appendParam(b, ParamRetiredDatagramFlows, nil)
		if err := DecodeParams(twice, &p); err == nil {
			t.Fatal("duplicate legacy parameter accepted")
		}
	}
	// A plain QMux block is not a legacy zmux peer.
	var p Params
	if err := DecodeParams(appendParam(nil, ParamMaxDatagramFrameSize, []byte{0x44, 0xb0}), &p); err != nil {
		t.Fatal(err)
	}
	if p.LegacyDatagrams || p.IsZmux() || p.MaxDatagramFrameSize == 0 {
		t.Fatalf("plain QMux peer %+v", p)
	}
}
