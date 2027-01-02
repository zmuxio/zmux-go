package zmuxquic

import (
	"testing"

	"github.com/zmuxio/zmux-go"
)

func TestCandidateKind(t *testing.T) {
	if c := Candidate("127.0.0.1:1", nil, nil, nil); c.Kind != zmux.CarrierQUIC || !c.CanStart || c.Opener == nil {
		t.Fatalf("candidate %+v", c)
	}
}
