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

// slowEnd returns the error that ends a Read only once the gate opens.
type slowEnd struct {
	net.Conn
	gate chan struct{}
}

func (r slowEnd) Read(b []byte) (int, error) {
	n, err := r.Conn.Read(b)
	if err != nil {
		<-r.gate
	}
	return n, err
}

// A standalone HandleLane whose pipe retires gracefully returns as soon as its
// lane has ended, not at the abort bound, whether its context ends before the
// retirement, after it or not at all.
func TestHandleLaneEndsWithinGrace(t *testing.T) {
	for _, when := range []string{"before", "after", "never"} {
		t.Run(when, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { testLaneWithinGrace(t, when) })
		})
	}
}

func testLaneWithinGrace(t *testing.T, when string) {
	t.Helper()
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
	gate := make(chan struct{})
	laneCtx, cancelLane := context.WithCancel(t.Context())
	defer cancelLane()
	handled := e.openServerLane(t, laneCtx, slowEnd{x, gate}, w)
	var pd *pipeDrv
	e.client.peek(func() { pd = e.client.pipes.get(0) })
	if when == "before" {
		cancelLane()
		synctest.Wait()
	}

	// The server closes: the client reads its CONNECTION_CLOSE and
	// retires pipe 0 gracefully, its abort due after the linger.
	go func() { _ = e.server.Close() }()
	armed := func() (ok bool) {
		e.client.peek(func() { ok = pd.retiring && pd.graceT != nil })
		return ok
	}
	for i := 0; i < 200 && !armed(); i++ {
		time.Sleep(time.Millisecond) // well inside the linger (>= 250ms)
	}
	if !armed() {
		t.Fatal("pipe 0 not retired gracefully")
	}
	if when == "after" {
		cancelLane()
	}
	synctest.Wait()
	select {
	case err := <-handled:
		t.Error("HandleLane returned before its reader:", err)
		return
	default:
	}
	close(gate)
	synctest.Wait()
	if !armed() {
		t.Fatal("the abort bound passed")
	}
	var err error
	select {
	case err = <-handled:
	default:
		t.Error("HandleLane waits for the abort bound although its lane has ended")
		time.Sleep(2 * time.Hour) // let the timer release the bubble
		err = <-handled
	}
	if err != nil {
		t.Errorf("HandleLane after its pipe retired: %v", err)
	}
}
