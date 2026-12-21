package zmux

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// bootstrapHoldClose shuts a listener down while its bootstrap pipe is held
// for BeforeActive and returns the client's end. The hook sees its context
// end, waits for proceed, and returns result.
func bootstrapHoldClose(t *testing.T, result error) error {
	t.Helper()
	var end error
	synctest.Test(t, func(t *testing.T) {
		entered, cancelled, proceed := make(chan struct{}), make(chan struct{}), make(chan struct{})
		// The bubble's clock: Windows sessions otherwise read QueryPerformanceCounter.
		domain := NewClockDomain(timeshim.Real)
		scfg := mpConfig()
		scfg.Runtime.ClockDomain = domain
		scfg.Hooks.BeforeActive = func(ctx context.Context, _ ActivePoint) error {
			close(entered)
			<-ctx.Done()
			close(cancelled)
			<-proceed
			return result
		}
		lst := mustNewListener(&ListenerConfig{Config: scfg})
		defer func() { _ = lst.Close() }()
		a, b := net.Pipe()
		go func() { _ = lst.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
		peer := make(chan error, 1)
		go func() {
			ccfg := mpConfig()
			ccfg.Runtime.ClockDomain = domain
			c, err := Start(t.Context(), NetPipe(a), RoleClient, ccfg)
			if err == nil {
				err = c.Wait()
			}
			peer <- err
		}()
		<-entered
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = lst.Shutdown(ctx, 7, "DRAIN")
		}()
		<-cancelled
		synctest.Wait()
		// The close is pending while the hook runs: nothing reached the client.
		select {
		case err := <-peer:
			t.Fatalf("client ended with %v while the hook ran", err)
		default:
		}
		close(proceed)
		end = <-peer
	})
	return end
}

func remoteClose(err error) bool {
	var te *TransportError
	var ae *ApplicationError
	return errors.As(err, &te) && te.Remote || errors.As(err, &ae) && ae.Remote
}

// A close during Activating waits for the hook; once it succeeds
// (Released) the CONNECTION_CLOSE goes out through the ordinary path.
func TestBootstrapHoldCloseAfterRelease(t *testing.T) {
	if err := bootstrapHoldClose(t, nil); !remoteClose(err) {
		t.Fatalf("client ended with %v (%T), want a remote CONNECTION_CLOSE", err, err)
	}
}

// A hook that fails (Failed) writes no record: CONNECTION_CLOSE included.
func TestBootstrapHoldFailedWritesNoClose(t *testing.T) {
	if err := bootstrapHoldClose(t, errors.New("refused by host")); err == nil || remoteClose(err) {
		t.Fatalf("client ended with %v (%T), want a lost carrier", err, err)
	}
}

// gatedWriter holds every write until gate closes.
type gatedWriter struct {
	io.WriteCloser
	gate chan struct{}
}

func (w gatedWriter) Write(p []byte) (int, error) {
	<-w.gate
	return w.WriteCloser.Write(p)
}

// A session closed while its hold is Presenting (provisional, its parameters
// not yet written, so the hook is not yet due) never calls the hook. Its
// reader, waiting at the activation point since the peer's parameters,
// must still go on: the close lingers until it reads the peer's end, and
// the hold goroutine and the reader otherwise wait for the session's
// context, which ends only after that linger.
func TestBootstrapHoldPresentingCloseEnds(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(*testing.T, *Listener)
	}{
		{"Shutdown", func(_ *testing.T, l *Listener) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = l.Shutdown(ctx, 7, "DRAIN")
		}},
		{"Close", func(t *testing.T, l *Listener) {
			t.Helper()
			c := l.registry.snapshot(false)[0]
			_ = c.Close()
		}},
		{"Abort", func(t *testing.T, l *Listener) {
			t.Helper()
			c := l.registry.snapshot(false)[0]
			c.Abort(0, "")
		}},
		{"ListenerClose", func(_ *testing.T, l *Listener) { _ = l.Close() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				domain := NewClockDomain(timeshim.Real)
				scfg := mpConfig()
				scfg.Runtime.ClockDomain = domain
				scfg.Hooks.BeforeActive = func(context.Context, ActivePoint) error {
					t.Error("BeforeActive called after the close")
					return nil
				}
				lst := mustNewListener(&ListenerConfig{Config: scfg})
				defer func() { _ = lst.Close() }()
				a, b := net.Pipe()
				gate := make(chan struct{})
				p := NetPipe(b)
				p.W = gatedWriter{b, gate}
				setup := make(chan error, 1)
				go func() { setup <- lst.HandlePipe(t.Context(), p, PipeHint{}) }()
				peer := make(chan error, 1)
				go func() {
					ccfg := mpConfig()
					ccfg.Runtime.ClockDomain = domain
					c, err := Start(t.Context(), NetPipe(a), RoleClient, ccfg)
					if err == nil {
						err = c.Wait()
					}
					peer <- err
				}()
				// The provisional session has processed the peer parameters.
				// No published handle is available while the writer is held.
				synctest.Wait()
				if len(setup) != 0 || len(lst.accept) != 0 || len(lst.registry.snapshot(false)) != 1 {
					t.Error("expected a single provisional session")
				}
				go tc.end(t, lst)
				synctest.Wait()
				close(gate)
				if err := <-setup; err == nil {
					t.Error("closed bootstrap was published")
				}
				if err := <-peer; !remoteClose(err) {
					t.Fatalf("client ended with %v (%T), want a remote CONNECTION_CLOSE", err, err)
				}
			})
		})
	}
}
