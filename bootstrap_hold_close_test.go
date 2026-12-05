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

// A session closed while its bootstrap pipe is held for BeforeActive still
// sends its CONNECTION_CLOSE: the client sees the remote close, not a lost
// carrier.
func TestBootstrapHoldDeliversClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		// The bubble's clock: Windows sessions otherwise read QueryPerformanceCounter.
		domain := NewClockDomain(timeshim.Real)
		scfg := mpConfig()
		scfg.ClockDomain = domain
		scfg.BeforeActive = func(ctx context.Context, _ ActivePoint) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		}
		lst := mustNewListener(&ListenerConfig{Config: scfg})
		defer func() { _ = lst.Close() }()
		a, b := net.Pipe()
		go func() { _ = lst.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
		peer := make(chan error, 1)
		go func() {
			ccfg := mpConfig()
			ccfg.ClockDomain = domain
			c, err := Client(t.Context(), a, ccfg)
			if err == nil {
				err = c.Wait()
			}
			peer <- err
		}()
		<-entered
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		_ = lst.Shutdown(ctx, 7, "DRAIN")
		err := <-peer
		var te *TransportError
		var ae *ApplicationError
		remote := errors.As(err, &te) && te.Remote || errors.As(err, &ae) && ae.Remote
		if !remote {
			t.Fatalf("client ended with %v (%T), want a remote CONNECTION_CLOSE", err, err)
		}
	})
}
