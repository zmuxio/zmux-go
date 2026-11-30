package zmux

import "testing"

func TestEnumStrings(t *testing.T) {
	for got, want := range map[string]string{
		HoldLocal.String():              "local",
		(HoldLocal | HoldPeer).String(): "local|peer",
		HoldSource(0).String():          "HoldSource(0)",
		PipeHealthUsable.String():       "usable",
		PipeHealthAckStall.String():     "ack_stalled",
		SwitchOff.String():              "off",
		CacheShortDrop.String():         "short_drop",
	} {
		if got != want {
			t.Errorf("%q, want %q", got, want)
		}
	}
}
