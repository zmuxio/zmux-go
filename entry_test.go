package zmux

import (
	"errors"
	"net"
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go/internal/core"
)

type dialProbe struct {
	net.Conn
	CarrierCredential
	fail          error
	calls, closes int
}

func (p *dialProbe) Prefix(*CarrierInfo) ([]byte, error) { p.calls++; return nil, p.fail }
func (p *dialProbe) Close() error                        { p.closes++; return p.Conn.Close() }

func TestDialOwnership(t *testing.T) {
	for _, failure := range []error{nil, net.ErrClosed} {
		raw, peer := net.Pipe()
		probe := &dialProbe{Conn: raw, fail: failure}
		p, err := finishDial(t.Context(), probe, DialOptions{Credential: probe})
		if !errors.Is(err, failure) {
			t.Fatalf("presentation: %v, want %v", err, failure)
		}
		if err == nil {
			if probe.closes != 0 {
				t.Fatal("closed before transfer")
			}
			if _, err := Start(t.Context(), p, Role(255), nil); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("invalid role: %v", err)
			}
		}
		_ = peer.Close()
		if probe.calls != 1 || probe.closes != 1 {
			t.Fatalf("prefix calls %d, closes %d", probe.calls, probe.closes)
		}
	}
}

func TestCarrierReservationRollback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := mpConfig()
		cfg.Multipath.LocalCarriers = 2
		c := newMemMPEnv(t, cfg, mpConfig()).client
		var refused, retry error
		var before, after int
		c.locked(func() {
			before = c.s.CarrierCount()
			refused = c.reserveCarriersLocked([]core.CarrierKeys{{"shared"}, {"shared"}, {"extra"}})
			after = c.s.CarrierCount()
			retry = c.reserveCarriersLocked([]core.CarrierKeys{{"extra"}})
			if retry == nil {
				c.s.ReleaseCarriers(core.CarrierKeys{"extra"})
			}
		})
		if before != 1 || after != before || !errors.Is(refused, ErrCarrierCapacity) || retry != nil {
			t.Fatalf("carrier count %d to %d, admission %v, retry %v", before, after, refused, retry)
		}
	})
}
