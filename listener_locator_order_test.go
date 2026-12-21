package zmux

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// A session Locator is minted and registered only after the carrier layer
// (seal's WrapPipe) has returned, which for seal is after message 3 verified
// (secure-carrier Section 5 rule 4): while the layer is still waiting, no
// session exists for a Join, resumption or epoch change to find, and Accept
// delivers nothing. A failed layer leaves nothing registered.
func TestLocatorUnregisteredBeforeCarrierLayerReturns(t *testing.T) {
	for _, outcome := range []string{"verified", "failed"} {
		t.Run(outcome, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gate := make(chan error)
				wrap := func(ctx context.Context, p PipeIO, _ PipeHint) (PipeIO, error) {
					select {
					case err := <-gate:
						return p, err
					case <-ctx.Done():
						return PipeIO{}, ctx.Err()
					}
				}
				lcfg := &ListenerConfig{Config: mpConfig(), InstanceID: []byte("instance"), WrapPipe: WrapPipeFunc(wrap)}
				lcfg.Config.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
				lst := mustNewListener(lcfg)
				defer func() { _ = lst.Close() }()
				a, b := net.Pipe()
				defer func() { _ = a.Close() }()
				go func() { _ = lst.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
				ccfg := mpConfig()
				ccfg.Runtime.ClockDomain = lcfg.Config.Runtime.ClockDomain
				type result struct {
					c   *Conn
					err error
				}
				dialed := make(chan result, 1)
				go func() {
					c, err := Start(t.Context(), NetPipe(a), RoleClient, ccfg)
					dialed <- result{c, err}
				}()

				// The layer is still waiting for the client's last message.
				synctest.Wait()
				if n := len(lst.registry.snapshot(false)); n != 0 {
					t.Fatalf("%d sessions registered before the layer returned", n)
				}
				if st := lst.Stats(); st.Sessions != 0 {
					t.Fatalf("stats %+v before the layer returned", st)
				}
				wait, cancel := context.WithTimeout(t.Context(), time.Second)
				if c, err := lst.Accept(wait); c != nil || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("Accept delivered %v, %v before the layer returned", c, err)
				}
				cancel()

				if outcome == "failed" {
					gate <- errors.New("message 3 failed")
					synctest.Wait()
					if n := len(lst.registry.snapshot(false)); n != 0 {
						t.Fatalf("%d sessions registered after the layer failed", n)
					}
					if st := lst.Stats(); st.Sessions != 0 || st.SetupFailures != 1 {
						t.Fatalf("stats %+v after the layer failed", st)
					}
					return
				}
				gate <- nil
				s, err := lst.Accept(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = s.Close() }()
				r := <-dialed
				if r.err != nil {
					t.Fatal(r.err)
				}
				defer func() { _ = r.c.Close() }()
				loc := string(s.s.Config().Local.Locator)
				if loc == "" || lst.registry.lookup(loc) != s {
					t.Fatal("the Locator is not usable once the layer returned")
				}
			})
		})
	}
}
