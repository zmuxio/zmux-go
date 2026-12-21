package zmuxws

import (
	"testing"

	"github.com/zmuxio/zmux-go"
)

func TestCandidateKind(t *testing.T) {
	if c := Candidate("ws://127.0.0.1:1/", nil); c.Kind != zmux.CarrierWebSocket || !c.CanStart || c.Opener == nil {
		t.Fatalf("candidate %+v", c)
	}
}
