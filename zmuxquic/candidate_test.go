package zmuxquic

import (
	"testing"

	zmux "github.com/zmuxio/zmux-go"
)

func TestCandidateKind(t *testing.T) {
	if c := Candidate("127.0.0.1:1", nil, nil); c.Kind != zmux.CarrierQUIC || !c.CanStart || c.Open == nil {
		t.Fatalf("candidate %+v", c)
	}
}
