package zmux

import (
	"context"
	"io"
	"net"
	"reflect"
	"sync"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/labels"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// The lane keys of the process's sessions: inbound
// lanes are routed by key over every session, whatever accepted them. The
// registry's lock is a leaf.
var laneKeys = struct {
	m  map[[16]byte]*Conn
	mu sync.Mutex
}{m: map[[16]byte]*Conn{}}

func registerLaneKey(c *Conn) {
	k, ok := c.s.LaneKey()
	if !ok {
		return
	}
	laneKeys.mu.Lock()
	laneKeys.m[k] = c
	laneKeys.mu.Unlock()
}

func unregisterLaneKey(c *Conn) {
	k, ok := c.s.LaneKey()
	if !ok {
		return
	}
	laneKeys.mu.Lock()
	if laneKeys.m[k] == c {
		delete(laneKeys.m, k)
	}
	laneKeys.mu.Unlock()
}

// HandleLane routes a stream that the peer opened on a lane-capable
// carrier connection, on an endpoint without a listener: its
// first record names the session by Lane Key. A stream that names no pipe
// is closed, and so is one whose first record, the lane header, does not
// arrive within DefaultFirstRecordTimeout (the session is not known before
// the header is read, so a listener's FirstRecordTimeout cannot apply). It
// blocks until the lane ends.
func HandleLane(ctx context.Context, p PipeIO) error {
	return handleLaneOn(ctx, timeshim.Or(nil), p)
}

// handleLaneOn is HandleLane on clk.
func handleLaneOn(ctx context.Context, clk timeshim.Clock, p PipeIO) error {
	p = owned(p)
	// No listener: a setup that can only close the carrier.
	bp := &bootstrap{owner: newAttachment(nil, false)}
	first, cls, err := readFirstWithin(ctx, context.Background(), clk, clk.Now().Add(DefaultFirstRecordTimeout), errTimedOut, p, dispatchShared, bp)
	if err != nil {
		return err
	}
	defer first.release()
	if cls != core.ClassLane {
		closePipe(p)
		return errRejected
	}
	return handleLane(ctx, nil, first.replay(p), first.laneBody, nil)
}

// handleLane attaches an inbound lane whose first record is first; l
// counts the outcome (nil without a listener).
func handleLane(ctx context.Context, l *Listener, p PipeIO, first wire.Parts, wait *attachment) error {
	var f wire.Frame
	if _, err := wire.DecodeFrameParts(first, &f); err != nil || f.Kind != wire.KindPipeLane {
		closePipe(p)
		l.rejectedBy(errRejected)
		return errRejected
	}
	var k [16]byte
	copy(k[:], f.LaneKey)
	laneKeys.mu.Lock()
	c := laneKeys.m[k]
	laneKeys.mu.Unlock()
	if c == nil || l != nil && c.lst != l {
		closePipe(p)
		l.rejectedBy(errRejected)
		return errRejected
	}
	if l == nil {
		wait = newAttachment(c.lst, true)
	}
	endLane, err := func() (func(), error) {
		if l == nil && c.lst != nil {
			setup, unlink := c.lst.stopContext(ctx)
			defer unlink()
			stop := wait.watch(setup, p)
			defer stop()
		}
		var conn any
		if !safeLog(c.cfg.Logger, "CarrierConn", func() {
			if cc, ok := p.R.(CarrierConner); ok {
				conn = cc.CarrierConn()
			} else if cc, ok := p.W.(CarrierConner); ok {
				conn = cc.CarrierConn()
			}
		}) {
			closePipe(p)
			return nil, errRejected
		}
		if conn != nil && !reflect.ValueOf(conn).Comparable() {
			closePipe(p)
			return nil, errRejected
		}
		return c.acceptLane(ctx, p, conn, f.PipeID, f.Lane, wait)
	}()
	if l == nil {
		wait.release()
	}
	if err != nil {
		l.rejectedBy(err)
		return err
	}
	if l != nil {
		l.st.joins.Add(1)
		return nil
	}
	select {
	case <-wait.done:
	case <-ctx.Done():
		endLane()
		<-wait.done
	}
	return nil
}

// An inbound lane owns its individual lifetime even when its parent
// retires. Only live lanes can be acquired by a retiring driver.
//
// The owner's references: one per worker (reader, unused half), released
// when it ends; a retiring driver's close pass, released when the pass
// returns; and a graceful close's deferred abort (graceHeld), settled
// exactly once by whichever comes first of the abort bound, an escalation
// to abort, and the cancellation of the lane's own caller (endLane).
type inboundLane struct {
	owner     *attachment
	close     func()
	half      io.Closer
	unused    io.Closer
	workers   int  // reader and optional unused half, under the session lock
	graceHeld bool // a graceful retirement's abort is pending, under the session lock
	abortOnce sync.Once
}

// settleGrace takes the pending graceful abort of l, if any, aborts the
// lane and releases the reference held for it. Exactly one caller wins.
func (c *Conn) settleGrace(l *inboundLane) {
	held := false
	c.peek(func() { held, l.graceHeld = l.graceHeld, false })
	if held {
		l.abort()
		l.owner.release()
	}
}

func (l *inboundLane) abort() {
	l.abortOnce.Do(func() {
		for _, half := range []io.Closer{l.half, l.unused} {
			if a, ok := half.(Aborter); ok {
				safeLog(nil, "lane Abort", func() { a.Abort(net.ErrClosed) })
			}
		}
	})
}

// acceptLane attaches an inbound lane and starts its reader. The returned
// function ends the lane for a caller that waits on wait (HandleLane).
func (c *Conn) acceptLane(ctx context.Context, p PipeIO, conn any, pipe, lane uint64, wait *attachment) (func(), error) {
	if err := wait.acceptHead(ctx); err != nil {
		closePipe(p)
		return nil, err
	}
	if err := hostCall(c.cfg.Logger, "CarrierTaken", func() error { markTaken(p); return nil }); err != nil {
		closePipe(p)
		return nil, err
	}
	if err := c.waitPublication(ctx); err != nil {
		closePipe(p)
		return nil, err
	}
	flight, err := c.takeReceiveFlight(wait, p.R)
	if err != nil {
		closePipe(p)
		return nil, err
	}
	defer flight.Release()
	var endLane func()
	var startRead func()
	err = lockedError(c, func() error {
		pd := c.pipes.get(pipe)
		var account *accountHalf
		source := p.ReceiveSource
		if pd != nil && source == (CarrierHalfSource{}) && pd.hc.io.LanesShareSource {
			source = pd.hc.io.receiveSource()
		}
		if pd != nil && pd.end.accounting != nil {
			if err := pd.end.accounting.checkSources(source, CarrierHalfSource{}, true, false); err != nil {
				return err
			}
		}
		info := core.CarrierInfo{Framing: core.Framing(p.Framing), Lanes: true, ReceiveCarrier: source.CarrierID}
		if pd != nil && info.ReceiveCarrier == (CarrierID{}) && pd.hc.io.LanesShareSource {
			info.ReceiveCarrier = pd.recvCarrier
		}
		if pd == nil || pd.retiring || c.closing || c.s.Err() != nil || !wait.commitCarrier(ctx, func() bool { return c.s.AcceptLane(conn, pipe, lane, info) }) {
			if err := ctx.Err(); err != nil {
				return err
			}
			return errRejected
		}
		releasePipe(p, nil)
		if pd.accountSegment != nil {
			account = pd.accountSegment.startHalf(source, false, lane)
		}
		// The reverse half of a bidirectional stream used as a lane is
		// unused: it ends at once.
		r := p.R
		var unused io.Closer
		var half io.Closer = r
		if carrierio.SameHalf(unprefixed(r), unprefixed(p.W)) {
			half = p.W
		} else if p.W != nil {
			unused = p.W
		}
		// The reader, the pipe and a standalone HandleLane share this close.
		closeLane := sync.OnceFunc(func() {
			carrierio.CloseHalf(half)
		})
		child := &inboundLane{owner: wait, half: half, unused: unused, close: closeLane, workers: 1}
		if pd.inLanes == nil {
			pd.inLanes = make(map[*inboundLane]struct{})
		}
		pd.inLanes[child] = struct{}{}
		finished := func() {
			c.peek(func() {
				child.workers--
				if child.workers == 0 {
					delete(pd.inLanes, child)
				}
			})
			wait.release()
		}
		if unused != nil {
			child.workers++
			wait.reserve()
			pd.worker("lane-unused", func() { defer finished(); carrierio.CloseHalf(unused) })
		}
		c.side.add()
		pd.gs.add()
		wait.reserve()
		held := flight.Take()
		startRead = func() {
			labels.GoLabeled(pd.c.pipeTaskLabels(pd.id, "lane-read"), func() {
				defer c.side.done()
				defer pd.gs.done()
				defer finished()
				defer held.Release()
				c.readLoop(pd, lane, r, closeLane, account)
			})
		}
		// The caller's cancellation closes the lane and brings forward
		// the abort a graceful retirement still holds for it.
		endLane = func() {
			closeLane()
			c.settleGrace(child)
		}
		return nil
	})
	if startRead != nil {
		startRead()
	}
	if err != nil {
		closePipe(p)
		return nil, err
	}
	return endLane, nil
}

// waitJoinKeys waits until the join keys exist (Conn.SetJoinSecret) or
// ctx ends.
func (c *Conn) waitJoinKeys(ctx context.Context) error {
	sig := core.NewSignal()
	for {
		var ready bool
		c.locked(func() { ready = c.s.WaitJoinKeys(sig) })
		if ready {
			return nil
		}
		select {
		case <-sig.C:
			continue
		case <-ctx.Done():
		case <-c.done:
		}
		c.locked(func() {
			c.s.UnwaitJoinKeys(sig)
		})
		return errRejected
	}
}
