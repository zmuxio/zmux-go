package zmux

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx"
	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/core"
)

type pipeLaneOpener struct{ w io.WriteCloser }

func (o *pipeLaneOpener) OpenLane(context.Context) (io.WriteCloser, error) {
	w := o.w
	o.w = nil
	if w == nil {
		return nil, net.ErrClosed
	}
	return w, nil
}

type keyedReader struct {
	net.Conn
	key any
}

func (r keyedReader) CarrierConn() any { return r.key }

// Attach a server data lane to the client's bootstrap pipe.
func (e *mpEnv) openServerLane(t *testing.T, ctx context.Context, r net.Conn, w io.WriteCloser) <-chan error {
	t.Helper()
	key := new(int)
	e.client.locked(func() { e.client.s.SetCarrierConn(0, key) })
	handled := make(chan error, 1)
	go func() { handled <- carrierio.RouteLane(ctx, PipeIO{R: keyedReader{r, key}}) }()
	var open pendingAct
	e.server.locked(func() {
		pd := e.server.pipes.get(0)
		pd.opener = &pipeLaneOpener{w: w}
		open = e.server.resolveActionLocked(core.Action{Kind: core.ActOpenLane, Pipe: pd.id})
	})
	e.server.doActionContained(open)
	synctest.Wait()
	var lanes int
	e.client.peek(func() { lanes = len(e.client.pipes.get(0).inLanes) })
	if lanes != 1 {
		t.Fatalf("client inbound lanes = %d", lanes)
	}
	return handled
}

// A standalone HandleLane whose lane the retiring driver holds for a
// graceful close's abort bound returns once its own context ends: the
// cancellation settles the pending abort instead of waiting for its timer.
func TestHandleLaneCancelSettlesGraceAbort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cc, sc := mpConfig(), mpConfig()
		cc.Multipath.MaxLanes, sc.Multipath.MaxLanes = 4, 4
		cc.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		sc.Runtime.ClockDomain = cc.Runtime.ClockDomain
		// The client's carrier has no half-close: reading the peer's
		// CONNECTION_CLOSE retires it gracefully at once.
		ln := netx.NewChanListener(nil, 0)
		e := startMPEnv(t, cc, &ListenerConfig{Config: sc, InstanceID: []byte("instance")}, ln,
			func(ctx context.Context) (net.Conn, error) {
				nc, err := ln.Dial(ctx, nil)
				return struct{ net.Conn }{nc}, err
			})
		x, w := net.Pipe()
		laneCtx, cancelLane := context.WithCancel(t.Context())
		defer cancelLane()
		handled := e.openServerLane(t, laneCtx, x, w)
		var pd *pipeDrv
		e.client.peek(func() { pd = e.client.pipes.get(0) })

		// The server closes: the client reads its CONNECTION_CLOSE and
		// retires pipe 0 gracefully, its abort due after the linger.
		go func() { _ = e.server.Close() }()
		armed := false
		for i := 0; i < 200 && !armed; i++ {
			time.Sleep(time.Millisecond) // well inside the linger (>= 250ms)
			e.client.peek(func() { armed = pd.retiring && pd.graceT != nil })
		}
		if !armed {
			t.Fatal("pipe 0 not retired gracefully")
		}

		cancelLane()
		synctest.Wait()
		var err error
		select {
		case err = <-handled:
		default:
			t.Error("HandleLane still waits for the grace abort timer after its context ended")
			time.Sleep(2 * time.Hour) // let the timer release the bubble
			err = <-handled
		}
		if err != nil {
			t.Errorf("HandleLane after its pipe retired: %v", err)
		}
	})
}
