package zmuxhttp

import (
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/zmuxio/zmux-go"
)

type testHeaderCredential struct{}

func (testHeaderCredential) Prefix(_ *zmux.CarrierInfo) ([]byte, error) { return nil, nil }
func (testHeaderCredential) Header(_ *zmux.CarrierInfo) (string, string, error) {
	return "x-carrier-test", "value", nil
}

func TestNextBatchTransportCredentialConflict(t *testing.T) {
	var credential testHeaderCredential
	info := &zmux.CarrierInfo{Stage: zmux.StageHead}
	if _, _, err := CredentialHeader(credential, info, http.Header{"X-CARRIER-TEST": {"existing"}}); !errors.Is(err, zmux.ErrInvalidConfig) {
		t.Fatalf("case-insensitive conflict: %v", err)
	}
	if name, value, err := CredentialHeader(credential, info, nil); err != nil || name != "X-Carrier-Test" || value != "value" {
		t.Fatalf("credential header = %q %q, %v", name, value, err)
	}
}

type prefixProbe struct {
	testHeaderCredential
	calls int
}

func (p *prefixProbe) Prefix(*zmux.CarrierInfo) ([]byte, error) { p.calls++; return nil, io.EOF }

func TestCandidateCredential(t *testing.T) {
	for _, explicit := range []bool{true, false} {
		for _, split := range []bool{true, false} {
			def, own := new(prefixProbe), new(prefixProbe)
			var cred zmux.CarrierCredential
			if explicit {
				cred = own
			}
			c := Streaming{URL: "/", Credential: cred}.Candidate()
			if split {
				c = Split{URL: "/", Credential: cred}.Candidate()
			}
			_, err := c.Opener(t.Context(), zmux.OpenRequest{Credential: def})
			if !errors.Is(err, io.EOF) || own.calls+def.calls != 1 || (own.calls == 1) != explicit {
				t.Fatalf("explicit=%v split=%v default=%d own=%d err=%v", explicit, split, def.calls, own.calls, err)
			}
		}
	}
}
