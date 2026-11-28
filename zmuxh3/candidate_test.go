package zmuxh3

import (
	"net/http"
	"testing"

	zmux "github.com/zmuxio/zmux-go"
)

func TestCandidateKinds(t *testing.T) {
	for _, c := range []struct {
		c    zmux.Candidate
		kind zmux.CarrierKind
	}{
		{WebTransportCandidate(nil, "https://example.test/wt", nil), zmux.CarrierWebTransport},
		{HTTP3Candidate(&http.Client{}, "https://example.test/h3", nil), zmux.CarrierHTTP3},
	} {
		if c.c.Kind != c.kind || !c.c.CanStart || c.c.Open == nil {
			t.Fatalf("candidate %v: %+v", c.kind, c.c)
		}
	}
}
