package zmux

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/labels"
	"github.com/zmuxio/zmux-go/shaping"
)

// pipeDrivers stores pipe zero directly. Additional attachment IDs are
// sparse and may be retired independently of the bootstrap. All accesses
// are under the session lock or before the connection is published.
type pipeDrivers struct {
	bootstrap *pipeDrv
	second    *pipeDrv
	extra     map[uint64]*pipeDrv
}

func (t *pipeDrivers) get(id uint64) *pipeDrv {
	if id == 0 {
		return t.bootstrap
	}
	if t.second != nil && t.second.id == id {
		return t.second
	}
	return t.extra[id]
}

func (t *pipeDrivers) set(id uint64, pd *pipeDrv) {
	if id == 0 {
		t.bootstrap = pd
		return
	}
	if t.second != nil && t.second.id == id || t.second == nil && t.extra[id] == nil {
		t.second = pd
		return
	}
	if t.extra == nil {
		t.extra = make(map[uint64]*pipeDrv)
	}
	t.extra[id] = pd
}

func (t *pipeDrivers) remove(id uint64) {
	if id == 0 {
		t.bootstrap = nil
		return
	}
	if t.second != nil && t.second.id == id {
		t.second = nil
		return
	}
	delete(t.extra, id)
	if len(t.extra) == 0 {
		t.extra = nil
	}
}

func (t *pipeDrivers) all(yield func(uint64, *pipeDrv) bool) {
	if t.bootstrap != nil && !yield(0, t.bootstrap) {
		return
	}
	if t.second != nil && !yield(t.second.id, t.second) {
		return
	}
	for id, pd := range t.extra {
		if !yield(id, pd) {
			return
		}
	}
}

// pipeDrv owns the goroutines and carrier halves of one attachment.
// Ownership: a reader goroutine owns its half and its read buffer; a writer
// goroutine owns its half (the write token) and its batch; halves are
// closed through hc (lane 0) or their laneOut exactly once each.
type pipeDrv struct {
	// Only the active lane-zero read may join a deadline's input cut.
	wire       *carrierio.Input
	wireEnd    uint64
	wireRaced  bool
	reading    atomic.Bool
	fault      func(*core.PhysicalFault) // awaits the fault of a pipe the peer failed (awaitFaultLocked)
	faultTimer timeshim.Timer
	closing    atomic.Bool // this endpoint closes the carrier: its errors tell nothing
	readHeld   bool
	physical   core.CarrierKeys
	tcp        tcpInfo            // the TCP socket under the carrier, if any
	opener     adapter.LaneOpener // nil: the carrier offers no lanes

	admitted any // the admission value of the carrier that joined it (set once, under the session lock)
	// Guarded by the session lock.
	opening *laneOpening
	lanes   map[uint64]*laneOut       // outbound lanes above 0
	inLanes map[*inboundLane]struct{} // inbound lanes above 0
	// The carrier's datagram channel (nil: none) and its sender.
	channel *pipeChannel
	sampler *carrierstats.Sampler
	// receiveSampler: of a receiving half on a connection of its own that can
	// move to another network path, else nil.
	receiveSampler          *carrierstats.Sampler
	sendWatch, receiveWatch carrierWatch
	turn                    sampleTurn
	c                       *Conn
	hc                      *halfCloser
	nest                    *nestEdge // the nesting edge of a stream-backed carrier (nil: none)
	// graceT is the abort bound of a graceful close (closeGraceful), with
	// the abort action for its halves and lanes, under the session lock.
	graceT  *time.Timer
	graceAb func()
	wdone   chan struct{} // closed when a stopped lane-0 writer releases its half
	// The end of the attachment (Pipe.Wait, Pipe.Done); a handle keeps it
	// after the session has forgotten the attachment.
	end                       *pipeEnd
	accountSegment            *accountSegment
	accountRead, accountWrite *accountHalf
	gs                        pipeGoroutines // the attachment's goroutines (Pipe.Done waits for them)
	writer                    laneWriter     // lane zero
	sendCarrier, recvCarrier  CarrierID
	sendEvidence              sharedBinding
	receiveEvidence           sharedBinding
	lossCursor                *time.Time // shared by this session's pipes on one sampler
	id                        uint64
	tuneLowWater              bool      // socket supports low-water updates
	lowAt                     core.Time // last tuning attempt
	maxRec                    int       // the pipe's local record limit (carrierRecordLimit), applied to every lane
	hasCarrierSlot            bool
	physicalReserved          bool
	retiring                  bool // under the session lock: the carrier close has claimed the lanes.
	shutReq                   bool // under the session lock: lane 0's shutdown was requested (sticky)
	framing                   Framing
	// sharedSocket: the socket carries other traffic (an HTTP/2
	// connection), so its low-water mark and unsent count are not the
	// pipe's; its minimum RTT still is the path's.
	sharedSocket bool
	dead         bool // guarded by the session lock: replaced (early-data restart), its goroutines report nothing
	// wstop (session lock): the lane-0 writer stops before writing again
	// (an early-data restart on the same halves).
	wstop bool
}

// pipeEnd records the first terminal result under the session lock. Pipe.Done also
// waits for the attachment's goroutines to finish.
type pipeEnd struct {
	accounting *pipeAccounting // published under the session lock at carrier handoff
	join       *joinOutcome    // on additional pipes, persists through retirement
	err        error
	final      *pipeFinal // set as the session gives the pipe up, guarded by its lock
	// waited is Pipe.Done's channel, made on demand; ended is set once
	// the pipe has a terminal result and all carrier work has ended.
	waited chan struct{}
	// opts are the pipe's options as the application set them, every
	// update applied (guarded by the session lock, like err); a pipe the
	// application added has its Direction, RecordMode and FateGroup resolved.
	// Pipe.Options reads them, also once the pipe is gone.
	opts     *PipeOptions
	mu       sync.Mutex
	ended    bool
	terminal bool // err is final and published by end
}

func (e *pipeEnd) options() PipeOptions {
	if e.opts == nil {
		return PipeOptions{}
	}
	return *e.opts
}
func (e *pipeEnd) mutableOptions() *PipeOptions {
	if e.opts == nil {
		e.opts = new(PipeOptions)
	}
	return e.opts
}

// done returns Pipe.Done's channel, without a goroutine to close it.
func (e *pipeEnd) done() <-chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ended {
		return closedChan
	}
	if e.waited == nil {
		e.waited = make(chan struct{})
	}
	return e.waited
}

// end closes Pipe.Done's channel.
func (e *pipeEnd) end() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ended {
		return
	}
	e.ended = true
	if e.waited != nil {
		close(e.waited)
	}
}

// goneEnd is the end of an attachment the session no longer knows.
var goneEnd = &pipeEnd{terminal: true, waited: closedChan, ended: true}

// laneOut is the writer side of one outbound lane above 0.
type laneOut struct {
	w         io.WriteCloser
	account   *accountHalf
	writer    laneWriter
	lane      uint64
	once      sync.Once
	abortOnce sync.Once
}

func (l *laneOut) abort() {
	l.abortOnce.Do(func() {
		if a, ok := l.w.(adapter.Aborter); ok {
			safeLog(nil, "lane Abort", func() { a.Abort(net.ErrClosed) })
		}
	})
}

func (l *laneOut) close(abort bool) {
	l.account.retire()
	if abort {
		l.abort()
	}
	l.once.Do(func() { carrierio.CloseHalf(l.w) })
}

// pipeGoroutines counts an attachment's goroutines without a goroutine of
// its own to wait for them (lock level L3).
type pipeGoroutines struct {
	// fin is closed once finish was called and the count is zero, by
	// whichever of the two comes last; made on demand (finished).
	fin chan struct{}
	// onFin, when set before finish, runs (under mu) when fin would close.
	afterIO      func() // Runs outside mu once the carrier closed and no worker remains.
	onFin        func()
	onAccounting func()
	n            int
	mu           sync.Mutex
	closed       bool // the owner finished, including physical carrier close
	sealed       bool // seal: no goroutine joins any more
	fired        bool // closed and all workers have returned
}

func (g *pipeGoroutines) add() {
	g.mu.Lock()
	g.n++
	g.mu.Unlock()
}

// tryAdd counts one more goroutine unless the count was sealed.
func (g *pipeGoroutines) tryAdd() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.sealed {
		return false
	}
	g.n++
	return true
}

// seal refuses every later tryAdd: a wait that starts after it covers
// every goroutine the count will ever have.
func (g *pipeGoroutines) seal() {
	g.mu.Lock()
	g.sealed = true
	g.mu.Unlock()
}

func (g *pipeGoroutines) done() {
	g.mu.Lock()
	g.n--
	after := g.closeFinLocked()
	g.mu.Unlock()
	if after != nil {
		after()
	}
}

// whenFinished links the terminal result to the physical owner's
// completion. Either can arrive first.
func (g *pipeGoroutines) whenFinished(f func()) {
	g.mu.Lock()
	if g.fired {
		g.mu.Unlock()
		f()
		return
	}
	g.onFin = f
	g.mu.Unlock()
}

// finish marks the owner ended: finished's channel closes once no
// goroutine runs, at once when none does.
func (g *pipeGoroutines) finish() {
	g.mu.Lock()
	g.closed = true
	after := g.closeFinLocked()
	g.mu.Unlock()
	if after != nil {
		after()
	}
}

// The caller runs the lifetime releases outside mu. They may acquire
// the session or listener locks.
func (g *pipeGoroutines) closeFinLocked() func() {
	if !g.closed || g.n != 0 || g.fired {
		return nil
	}
	g.fired = true
	if g.onAccounting != nil {
		g.onAccounting()
		g.onAccounting = nil
	}
	if g.fin != nil {
		close(g.fin)
	}
	if g.onFin != nil {
		g.onFin()
		g.onFin = nil
	}
	after := g.afterIO
	g.afterIO = nil
	return after
}

// finished returns a channel closed once finish was called and no
// goroutine runs; no goroutine waits for it.
func (g *pipeGoroutines) finished() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.fired {
		return closedChan
	}
	if g.fin == nil {
		g.fin = make(chan struct{})
	}
	return g.fin
}

var closedChan = func() chan struct{} { c := make(chan struct{}); close(c); return c }()

// carrierInfo describes a carrier half to the core.
func carrierInfo(p PipeIO, tcp tcpInfo, lowWater bool) core.CarrierInfo {
	// Records aligned to TLS records only on a TLS byte stream;
	// a QUIC stream reports a TLS state for its exporter only.
	isTLS := tlsRecords(p.W)
	_, lanes := p.W.(adapter.LaneOpener)
	if !lanes {
		_, lanes = p.R.(adapter.LaneOpener)
	}
	// Only adapter.CloseWriter, or a missing half, ends the peer's read early: a
	// separate sending half stays open until the whole close
	// (halfCloser.shutdownWrite).
	_, half := p.W.(adapter.CloseWriter)
	half = half || p.R == nil || p.W == nil
	info := core.CarrierInfo{HalfClose: half, Framing: core.Framing(p.Framing), TLS: isTLS, MinRTT: tcp.hasMinRTT(),
		Lanes: lanes, LowWater: lowWater, WriteOverhead: p.WriteOverhead, MaxRecord: carrierRecordLimit(p)}
	if sealed, ok := unprefixed(p.W).(*sealedWriter); ok {
		info.SealSuffix = sealTag
		if !sealed.msgs {
			info.SealPrefix = sealedLen
		}
	}
	info.Channel = channelOf(p) != nil
	info.OwnFailure = reportsFailure(p)
	return info
}

// reportsFailure reports whether p's carrier reports its own failure
// (adapter.FailureReporter): every half p has must report it, since a half that
// does not (a raw connection) can stall silently beside one that does.
// One value as both halves counts once.
func reportsFailure(p PipeIO) bool {
	switch {
	case p.R == nil:
		return halfReportsFailure(p.W)
	case p.W == nil:
		return halfReportsFailure(p.R)
	}
	return halfReportsFailure(p.W) && halfReportsFailure(p.R)
}

// preparedPipe holds the host properties sampled before committing an attachment.
type preparedPipe struct {
	writes  shaping.HandshakeWrites
	pd      *pipeDrv
	carrier any
	outer   outerRef
	info    core.CarrierInfo
}

// Queue ownership follows the physical writer through record and prefix views.
func queueOwner(w any) any {
	for {
		w = unprefixed(w)
		sealed, ok := w.(*sealedWriter)
		if !ok {
			return w
		}
		w = sealed.lower.W
	}
}

func (c *Conn) preparePipe(id uint64, p, raw PipeIO, lowWater int) (a preparedPipe, err error) {
	err = hostCall(c.cfg.Logger, "carrier properties", func() error {
		a.pd = c.newPipeDrv(id, p)
		a.writes = p.HandshakeWrites
		a.pd.physical = physicalCarrierKeys(raw)
		if err := c.cfg.Accounting.checkPipe(p); err != nil {
			return err
		}
		a.pd.tcp = tcpOf(raw.W)
		a.pd.sampler = primeCarrierSample(p.W)
		if a.pd.sampler != nil && c.clk.ext != nil {
			a.pd.sampler = a.pd.sampler.InClock(c.clk.domain, c.clk.ext.Now)
		}
		a.pd.sendWatch.start(a.pd.sampler)
		a.carrier, a.outer = carrierIdentity(p)
		a.pd.sharedSocket = socketShared(raw.W)
		low := a.pd.initLowWater(lowWater)
		if a.pd.tuneLowWater {
			a.pd.lowAt = c.clk.now()
		}
		owner := queueOwner(p.W)
		bounded, ok := owner.(adapter.BoundedSender)
		slotted := ok && bounded.BoundsUnsent()
		a.info = carrierInfo(p, a.pd.tcp, low || slotted)
		a.info.BatchBound = slotted
		liveness, err := p.Liveness.core()
		if err != nil {
			return err
		}
		a.info.Liveness = liveness
		a.info.FateDomain = p.SendSource.FateDomain
		a.pd.sendCarrier, a.pd.recvCarrier = p.SendSource.CarrierID, p.ReceiveSource.CarrierID
		if a.pd.sampler != nil {
			a.info.CounterSampler, a.info.CounterStart = a.pd.sampler, carrierstats.Cached(a.pd.sampler)
			if a.pd.sendCarrier == (CarrierID{}) {
				a.pd.sendCarrier = CarrierID(a.info.CounterStart.ID)
			}
		}
		if a.pd.sendCarrier != (CarrierID{}) {
			a.info.CarrierIdentity = a.pd.sendCarrier
		}
		if p.R != nil && a.pd.recvCarrier == (CarrierID{}) {
			if carrierio.SameHalf(p.R, p.W) {
				a.pd.recvCarrier = a.pd.sendCarrier
			} else if receiver := samplerOf(p.R); receiver != nil {
				o := carrierstats.Cached(receiver)
				a.pd.recvCarrier = CarrierID(o.ID)
				if o.Source == carrierstats.SourceQUICGo {
					a.pd.receiveSampler = receiver
					a.pd.receiveWatch.start(receiver)
				}
			}
		}
		a.info.ReceiveCarrier = carrierstats.CarrierID(a.pd.recvCarrier)
		a.pd.maxRec = a.info.MaxRecord
		a.pd.checkPath() // where the pipe starts
		a.pd.skipMoves()
		return nil
	})
	return a, err
}

// newPipeDrv samples the carrier before the session lock is taken.
func (c *Conn) newPipeDrv(id uint64, p PipeIO) *pipeDrv {
	pd := &pipeDrv{c: c, id: id, hc: newHalfCloser(p), framing: p.Framing}
	pd.end = new(pipeEnd)
	if o, ok := p.W.(adapter.LaneOpener); ok {
		pd.opener = o
	} else if o, ok := p.R.(adapter.LaneOpener); ok {
		pd.opener = o
	}
	if ch := channelOf(p); ch != nil && c.cfg.EnableDatagrams {
		pd.channel = &pipeChannel{ch: ch}
	}
	return pd
}

var errHandshakePayment = fmt.Errorf("%w: carrier handshake exceeds shaping profile", ErrInvalidConfig)

// A bootstrap pays at its first writer, including a provisional writer.
// Adopting the reader later does not repeat this operation.
func (c *Conn) admitBootstrapLocked(a preparedPipe) error {
	c.pipes.set(0, a.pd)
	c.s.SetNow(c.clk.now())
	if !c.s.AdmitBootstrap(a.writes, time.Now()) {
		return errHandshakePayment
	}
	return nil
}

func (c *Conn) startBootstrapLocked(a preparedPipe, held *core.ReaderFlight) error {
	if err := c.admitBootstrapLocked(a); err != nil {
		return err
	}
	c.startPipeLocked(a.pd, true, true, a.carrier, held)
	return nil
}

// Publish both accounts before any worker can access them. A presenting
// bootstrap already receives channel datagrams while setup owns lane zero.
func (c *Conn) startAccountingLocked(pd *pipeDrv, read, write bool) {
	if c.cfg.Accounting.Enabled {
		p := pd.hc.io
		a := pd.end.accounting
		if a == nil {
			a = newPipeAccounting(pd.id, c.cfg.Accounting)
			pd.end.accounting = a
		}
		pd.accountSegment = a.startSegment()
		if read && p.R != nil {
			pd.accountRead = pd.accountSegment.startHalf(p.receiveSource(), false, 0)
		}
		if write && p.W != nil {
			pd.accountWrite = pd.accountSegment.startHalf(p.sendSource(), true, 0)
		}
		pd.gs.onAccounting = pd.accountSegment.finish
		if out := pd.end.join; out != nil && out.attempt != nil {
			out.attempt.view.Attachments[out.index].Ticket = a
		}
	}
}

// startPipeLocked takes ownership only after admission has succeeded.
func (c *Conn) startPipeLocked(pd *pipeDrv, read, write bool, carrier any, held *core.ReaderFlight) {
	c.bindCarrierLocked(pd)
	if pd.id != 0 && read {
		if d, ok := pd.tcp.minRTT(); ok {
			c.s.SetPipeCarrierMinRTT(pd.id, core.Duration(d))
		}
	}

	pd.hc.take(pd.closeAll)
	c.startAccountingLocked(pd, read, write)
	c.s.SetCarrierConn(pd.id, carrier)
	if !read || !write {
		pd.worker("pipe-unused", func() {
			if !read {
				pd.hc.closeRead()
			} else {
				pd.hc.shutdownWrite()
			}
		})
	}
	c.startChannel(pd) // its receiver before the first record
	if read {
		c.startReaderLocked(pd, held)
	}
	if write && pd.hc.io.W != nil {
		c.startWriterLocked(pd)
	}
}

// startWriterLocked enables lane zero once its carrier is ready.
func (c *Conn) startWriterLocked(pd *pipeDrv) {
	pd.writer.enabled = true
	c.queuePipeWriterLocked(pd)
}

// startReaderLocked starts the reader of lane zero, which takes held.
func (c *Conn) startReaderLocked(pd *pipeDrv, held *core.ReaderFlight) {
	if pd.hc.io.R == nil {
		return
	}
	r := unprefixed(pd.hc.io.R)
	if tcp, ok := r.(*net.TCPConn); ok {
		pd.wire = &carrierio.Input{TCP: tcp}
	} else {
		pd.wire = carrierio.InputOf(r)
	}
	flight := held.Take()
	c.side.add()
	pd.gs.add()
	labels.GoLabeled(pd.c.pipeTaskLabels(pd.id, "read"), func() {
		// The session ends (Done) only after the flight's bytes are back.
		defer c.side.done()
		defer pd.gs.done()
		defer flight.Release()
		c.readLoop(pd, 0, pd.hc.io.R, pd.hc.closeRead, pd.accountRead)
	})
}

// presentBootLocked starts the bootstrap writer after session selection.
// The listener owns the reader until adoptBootLocked. A standalone write
// may still be pending when the peer sends its first record.
func (c *Conn) presentBootLocked(a preparedPipe, offer *parameterOffer, bp *bootstrap) error {
	var shared *parameterWrite
	pd := a.pd
	pd.nest, _ = nestPipe(c, a.outer) // a new session cannot form a loop
	c.s.HoldBootstrap()
	if offer != nil {
		shared = offer.write
		offer.attachRecord(c.s, a.info, &pd.writer.poll)
	} else {
		c.s.AttachBootstrap(a.info, a.info, &pd.writer.poll)
	}
	if p := pd.hc.io.Liveness; p != (PipeLiveness{}) {
		pd.end.mutableOptions().Liveness = Set(p)
	}
	c.s.SetPipeKind(0, uint8(pd.hc.io.Carrier)) // before its first record
	if d, ok := pd.tcp.minRTT(); ok {
		c.s.SetPipeCarrierMinRTT(pd.id, core.Duration(d))
	}

	if err := c.admitBootstrapLocked(a); err != nil {
		if offer != nil {
			shared.withdraw()
			c.resumeBootstrapLocked(pd, shared) // held for the refusal
		}
		return err
	}
	c.startAccountingLocked(pd, true, true)
	bp.transferChannel(pd)
	c.s.SetCarrierConn(pd.id, a.carrier)
	c.startChannel(pd)
	c.resumeBootstrapLocked(pd, shared)
	if c.s.State() >= core.StateClosing {
		return c.errLocked()
	}
	return nil
}

// resumeBootstrapLocked serializes the ordinary writer behind the
// standalone parameters write, leaving the reader free to establish.
func (c *Conn) resumeBootstrapLocked(pd *pipeDrv, w *parameterWrite) {
	if w == nil {
		c.startWriterLocked(pd)
		return
	}
	c.setupLocked().write = w
	finish := func() {
		c.setup.write = nil
		if pd.accountWrite != nil {
			pd.accountWrite.add(w.totals, w.err != nil)
		}
		now := c.clk.now()
		c.s.SetNow(now)
		c.s.CompleteParameters(core.ParameterResult{
			Bytes: w.totals.Bytes, PartialBytes: w.totals.PartialBytes, Err: w.err,
		})
		if pd.wstop || pd.retiring || c.closing {
			return
		}
		if w.err != nil {
			c.s.PipeWriteFailed(0, 0, w.err, nil, now)
			return
		}
		c.startWriterLocked(pd)
	}
	select {
	case <-w.done:
		finish()
	default:
		pd.worker("parameters", func() {
			<-w.done
			c.locked(finish)
		})
	}
}

// adoptBootLocked makes the carrier of a presented bootstrap pipe the
// session's, with r (its first record replayed) as its receiving half,
// and starts its reader.
func (c *Conn) adoptBootLocked(pd *pipeDrv, r io.ReadCloser, held *core.ReaderFlight) {
	pd.hc.io.R = r
	c.bindCarrierLocked(pd)
	pd.hc.take(pd.closeAll)
	c.startReaderLocked(pd, held)
}

// bindCarrierLocked transfers a real carrier slot to a driver after admission.
func (c *Conn) bindCarrierLocked(pd *pipeDrv) {
	if pd.hasCarrierSlot {
		return
	}
	pd.hasCarrierSlot = true
	if c.directionLog != nil {
		c.seedCarrierLossLocked(pd)
	}
	if !pd.physicalReserved {
		c.s.AcquireCarriers(pd.physical)
	}
	pd.gs.mu.Lock()
	releaseSetup := pd.gs.afterIO
	pd.gs.afterIO = func() {
		c.locked(func() { c.s.ReleaseCarriers(pd.physical) })
		if releaseSetup != nil {
			releaseSetup()
		}
	}
	pd.gs.mu.Unlock()
}

// queuePipeWriterLocked rechecks work received before handover or
// while the early-data writer was stopped.
func (c *Conn) queuePipeWriterLocked(pd *pipeDrv) {
	if pd.writer.poll.Ready.Load() || pd.writer.shutdown != nil {
		c.s.QueueWriter(pd.id, 0, &pd.writer.poll)
	}
}

// worker starts attachment-owned work reserved under the session lock.
func (pd *pipeDrv) worker(name string, f func()) {
	pd.gs.add()
	pd.c.side.add()
	labels.GoLabeled(pd.c.pipeTaskLabels(pd.id, name), func() {
		defer pd.c.side.done()
		defer pd.gs.done()
		safeLog(pd.c.cfg.Logger, name, f)
	})
}

const writerIdle = time.Second

// A negative idle deadline means the session timer has requested exit.
const writerExpired core.Time = -1

// laneWriter serializes output on one carrier half. sessMu guards its state.
type laneWriter struct {
	shutdown <-chan struct{} // pending half-close, ready after the close code is recorded
	wake     core.Signal
	idle     core.Deadline[*laneWriter]
	idleAt   core.Time // zero while active
	starts   uint64    // reservations over this lane
	poll     core.WriteSignal
	running  bool
	enabled  bool
}

func (c *Conn) expireWritersLocked(now core.Time) {
	first := c.writerIdle.PopDue(now)
	if first == nil {
		return
	}
	for d := first; d != nil; d = c.writerIdle.PopDue(now) {
		w := d.Value
		w.idleAt = writerExpired
		w.wake.FireLocked()
	}
}

type writerStart struct {
	pd     *pipeDrv
	lo     *laneOut
	writer *laneWriter
	lane   uint64
}

func (c *Conn) reserveWritersLocked(starts []writerStart) []writerStart {
	requests := c.s.TakePollRequests()
	for _, req := range requests {
		pd := c.pipes.get(req.Pipe)
		if c.closing || pd == nil || pd.retiring || pd.dead || pd.end.terminal {
			continue
		}
		if req.Lane == 0 {
			if !pd.wstop && req.Matches(&pd.writer.poll) {
				starts = c.reserveWriterLocked(starts, pd, nil, &pd.writer, 0)
			}
		} else if lo := pd.lanes[req.Lane]; lo != nil && req.Matches(&lo.writer.poll) {
			starts = c.reserveWriterLocked(starts, pd, lo, &lo.writer, req.Lane)
		}
	}
	clear(requests)
	return starts
}

func (c *Conn) reserveWriterLocked(starts []writerStart, pd *pipeDrv, lo *laneOut, w *laneWriter, lane uint64) []writerStart {
	if !w.enabled || w.shutdown == nil && !w.poll.Ready.Load() {
		return starts
	}
	if w.running {
		if w.idleAt != 0 {
			w.wake.FireLocked()
		}
		return starts
	}
	w.starts++
	w.running = true
	pd.gs.add()
	c.side.add()
	return append(starts, writerStart{pd, lo, w, lane})
}

// releaseLocked ends ownership of the carrier half before the epilogue can
// reserve it again. The worker counts cover the remaining lock-free epilogue.
func (s writerStart) releaseLocked() {
	s.pd.c.writerIdle.Cancel(&s.writer.idle)
	s.writer.idleAt = 0
	s.writer.running = false
	if s.lo == nil && s.pd.wdone != nil {
		close(s.pd.wdone)
		s.pd.wdone = nil
	}
}

func (s writerStart) run() {
	defer s.pd.c.side.done()
	defer s.pd.gs.done()
	// Labels live with the worker, including across park/wake cycles.
	task := "write"
	if s.lo != nil {
		task = "lane-write"
	}
	pprof.SetGoroutineLabels(s.pd.c.pipeTaskLabels(s.pd.id, task))
	if ch := s.pd.channel; s.lo == nil && ch != nil && ch.ready != nil {
		<-ch.ready
	}
	s.pd.c.writeLoop(s)
}

// addBootstrap attaches pipe 0 and starts its goroutines (under the lock).
func (c *Conn) addBootstrap(a preparedPipe, wait *attachment, held *core.ReaderFlight) error {
	pd := a.pd
	pd.nest, _ = nestPipe(c, a.outer) // a new session cannot form a loop
	c.s.AttachBootstrap(a.info, a.info, &pd.writer.poll)
	if p := pd.hc.io.Liveness; p != (PipeLiveness{}) {
		pd.end.mutableOptions().Liveness = Set(p)
	}
	c.s.SetPipeKind(0, uint8(pd.hc.io.Carrier)) // before its first record
	if d, ok := pd.tcp.minRTT(); ok {
		c.s.SetPipeCarrierMinRTT(pd.id, core.Duration(d))
	}
	if wait != nil {
		wait.attach(pd)
	}
	return c.startBootstrapLocked(a, held)
}

// Classification retains at most a bounded first input and its contiguous
// Join copy. A full reader may additionally pin one range per record byte.
const classificationSpace = 2 * core.RecvBlockSize

func receiveFlightSize(r io.Reader) int64 {
	n := int64(3 * core.RecvBlockSize)
	if byteSpanReader(r) != nil {
		n += MaxRecordSize * 2 * 32 // descriptor capacity during geometric growth
	}
	return n
}

func (c *Conn) reserveReceiveFlight(r io.Reader) (core.ReaderFlight, error) {
	return c.takeReceiveFlight(nil, r)
}

func (c *Conn) takeReceiveFlight(wait *attachment, r io.Reader) (core.ReaderFlight, error) {
	var direct core.ReaderFlight
	if r == nil {
		return direct, nil
	}
	flight := &direct
	if wait != nil && wait.classification != nil {
		flight = wait.classification
	}
	if !flight.Attach(c.s, receiveFlightSize(r)) {
		// A refused transfer leaves the classifier funded until it exits.
		return core.ReaderFlight{}, ErrMemoryBudget
	}
	return flight.Take(), nil
}

// bootstrapExporter is the late exporter that the reader of lane 0 of the
// bootstrap pipe loads before delivering the carrier's first bytes, nil
// for any other reader.
func (c *Conn) bootstrapExporter(pd *pipeDrv, lane uint64) *lateExporter {
	if pd.id != 0 || lane != 0 {
		return nil
	}
	return c.exp
}

// readLoop delivers owned, bounded input without waiting for the writer.
// Its caller holds a side count and the receive flight: the flight goes
// back before the count, so the session's end finds it released.
func (c *Conn) readLoop(pd *pipeDrv, lane uint64, r io.Reader, closeRead func(), account *accountHalf) {
	defer func() {
		if p := recover(); p != nil {
			c.fail(p)
		}
	}()
	if lane != 0 {
		defer closeRead() // A replaced driver or a failed reader also releases its lane.
	}
	if account != nil {
		defer account.retire()
	}
	messages := pd.framing == FramingRecords
	limit := MaxRecordSize
	if pd.maxRec > 0 {
		limit = min(limit, pd.maxRec)
	}
	if pd.id == 0 && lane == 0 {
		// Nothing of the bootstrap carrier is delivered before its own
		// handshake is complete; its early bytes wait in the carrier.
		if err := awaitCarrierHandshake(c.ctx, pd.hc.io.pipe()); err != nil {
			c.locked(func() {
				if !pd.dead && errors.Is(err, ErrHandshakeFailed) {
					now := c.clk.now()
					c.s.CarrierHandshakeFailed(now, err)
					c.s.PipeEnded(pd.id, lane, false, false, err, nil, now)
				}
			})
			closeRead()
			return
		}
	}
	early := newEarlyEnd(c, pd, lane)
	exp := c.bootstrapExporter(pd, lane)
	first := true
	var br byteReadState
	defer br.release()
	if lane == 0 {
		if _, ok := unprefixed(r).(*net.TCPConn); ok {
			br.regular.wire = pd.wire
		}
	}
	var record ReceivedMessage
	defer record.Release()
	reads := 0
	// The bootstrap pipe of a held responder stops after the peer's
	// parameters until BeforeActive releases it.
	hold := pd.id == 0 && lane == 0
	var release <-chan struct{}
	for {
		// No promise while activation, a host exporter or an early-data
		// decision can intervene between the read and its publication.
		if lane == 0 && exp == nil && (!first || pd.id != 0 || c.verdictDone == nil) {
			pd.reading.Store(true)
		}
		var input core.Input
		var n int
		var err error
		switch {
		case messages:
			record, err = readMessage(r, limit)
		default:
			n, input, err = br.read(r)
		}
		failed := err != nil && !pd.closing.Load()
		got := n > 0 || messages && err == nil
		if messages && got {
			err = record.end
		}
		if first && got {
			first = false
			c.awaitVerdict(pd, lane)
		}
		if exp != nil && got {
			exp.load()
			exp = nil
		}
		var fault *core.PhysicalFault
		var graceful bool
		if err != nil {
			fault = carrierFaultEvidence(err)
			graceful = fault == nil && errors.Is(err, io.EOF)
		}
		var tally RecordTotals
		if account != nil {
			switch {
			case messages:
				tally = accountMessageRead(&record, err, graceful)
			default:
				tally = tallyStreamRead(input.Bytes())
			}
		}
		// A carrier that fails before its handshake completed (a TLS
		// handshake run by the first Read) ends no session but its own.
		hsFailed := err != nil && pd.id == 0 && lane == 0 && carrierHandshakeIncomplete(pd.hc.io.pipe())
		consumed, dead := 0, false
		slot := c.announceInput()
		if lane == 0 && pd.wire == nil {
			pd.reading.Store(false)
		}
		interopInputAnnounced(c, pd.id, input.Len())
		pd.checkPath()
		c.locked(func() {
			applied := false
			defer func() {
				if !applied {
					c.inputDroppedLocked(slot)
				}
			}()
			if pd.dead { // replaced: its ID may already belong to another attachment
				dead = true
				if lane == 0 {
					c.releaseReadLocked(pd)
				}
				if account != nil {
					account.add(tally, true)
				}
				applied = true
				c.inputAppliedLocked(slot)
				return
			}
			now := c.clk.now()
			pd.watchCarrierLocked(now)
			if got && early.ended() {
				c.s.CarrierHandshakeDone()
			}
			if hsFailed {
				c.s.CarrierHandshakeFailed(now, err)
			}
			switch {
			case messages && got:
				switch c.s.ReceiveMessage(pd.id, lane, record.span, now) {
				case core.RecordValid:
					tally.Valid = 1
				case core.RecordProtocolInvalid:
					tally.ProtocolInvalid = 1
				case core.RecordUnclassified:
				}
			case input.Len() > 0 && account != nil:
				var validation core.RecordValidations
				consumed = c.s.ReceiveTracked(pd.id, lane, input, now, &validation)
				tally.Valid, tally.ProtocolInvalid = validation.Valid, validation.ProtocolInvalid
			case input.Len() > 0:
				consumed = c.s.Receive(pd.id, lane, input, now)
			}
			if got && pd.receiveSampler != nil {
				pd.trafficLocked(now)
			}
			if account != nil {
				if err == nil && consumed < input.Len() {
					tally.PartialBytes = 0 // The reader keeps the unfinished suffix for the next batch.
				}
				account.add(tally, err != nil)
			}
			if err != nil {
				cause := err
				// Multipath decides whether the end was expected from the
				// attachment's drain and close state.
				if graceful && !c.s.Features().Multipath {
					cause = nil
				}
				c.s.PipeEnded(pd.id, lane, graceful, input.Len() > consumed, cause, fault, now)
				if fault != nil {
					pd.faultLocked(fault)
				}
				if failed && !graceful && lane == 0 {
					pd.carrierFailedLocked(err)
				}
			}
			if reads++; reads&63 == 0 && lane == 0 {
				if d, ok := pd.tcp.minRTT(); ok {
					c.s.SetPipeCarrierMinRTT(pd.id, core.Duration(d))
				}
			}
			if _, ready := c.s.PeerParams(); hold && ready {
				hold = false
				if su := c.setup; su != nil && su.hold != nil {
					release = su.hold.release
				}
			}
			if lane == 0 {
				// What the socket held at the cut may take more reads.
				pd.reading.Store(false)
				if pd.wire == nil || err != nil || release != nil {
					c.releaseReadLocked(pd)
				} else if pd.readHeld {
					c.heldReader = pd
				}
			}
			applied = true
			c.inputAppliedLocked(slot)
		})
		if !messages && !dead && err == nil {
			br.advance(consumed)
		}
		if release != nil {
			// The peer's parameters are processed: no further read until
			// BeforeActive released the bootstrap pipe.
			select {
			case <-release:
			case <-c.ctx.Done():
			}
			release = nil
		}
		record.Release()
		if dead {
			return
		}
		if lane == 0 {
			c.passDatagrams(pd)
		} else {
			c.passDatagrams(nil)
		}
		if err != nil {
			if lane == 0 {
				closeRead()
			}
			return
		}
	}
}

// writeLoop produces batches for one outbound lane and writes them. It owns
// the lane's write side: no other goroutine writes to it.
func (c *Conn) writeLoop(start writerStart) {
	pd, lane, lo := start.pd, start.lane, start.lo
	var b *core.Batch
	var gather net.Buffers
	var written int
	var werr error
	var fault *core.PhysicalFault
	var reported bool // b was written and WriteDone is owed
	var failed bool   // werr is the carrier's own
	defer func() {
		panicValue := recover()
		if panicValue != nil || reported || b != nil && b.NeedsProgress() {
			c.locked(func() {
				if reported {
					c.s.WriteDone(b, written, werr, c.clk.now(), fault)
				} else if b != nil {
					if panicValue != nil {
						c.s.ShapeWriteUnknown(b, b.EncodedLen())
					}
					c.s.DiscardBatch(b)
				}
				if panicValue != nil {
					// A panicking carrier cannot accept another batch.
					start.writer.enabled = false
					start.releaseLocked()
					panic(panicValue)
				}
			})
		}
		if b != nil {
			core.PutBatch(b)
		}
	}()
	var w io.Writer = pd.hc.io.W
	account := pd.accountWrite
	if lo != nil {
		w, account = lo.w, lo.account
	}
	sealedOverhead := 0
	if account != nil {
		if sealed, ok := unprefixed(w).(*sealedWriter); ok {
			sealedOverhead = sealed.framedOverhead()
		}
	}
	// The carrier's unsent count: the half's own, else the TCP socket's.
	var unsentOf func() (uint64, bool)
	if u, ok := queueOwner(w).(adapter.UnsentReporter); ok {
		unsentOf = u.Unsent
	} else if lo == nil && pd.tcp.rc != nil && !pd.sharedSocket {
		unsentOf = pd.tcp.unsent
	}

	var ending bool
	var found *carrierstats.Sampler // of a carrier that had none

	for {
		// A carrier with a backlog reporter samples outside the session
		// lock. Without one (including QUIC), the claim can consume a
		// request published up to the point of the claim under the lock.
		requested := unsentOf != nil && start.writer.poll.Ready.Load()
		var unsent uint64
		var unsentOK bool
		if requested && werr == nil {
			unsent, unsentOK = unsentOf()
		}
		pd.checkPath()
		var shutdown <-chan struct{}
		var lowWant uint64 // a low-water mark to set outside the lock
		produced, stop, wait := false, false, false
		sampling, find := false, false
		var sampler *carrierstats.Sampler
		driveErr := c.drive(func() bool {
			ending = ending || pd.end.terminal
			if !requested && !reported && !ending && !pd.dead && !pd.wstop && !pd.retiring && !c.closing &&
				start.writer.idleAt > 0 && !start.writer.poll.Ready.Load() && start.writer.shutdown == nil {
				// The timer still owns this parked writer. A stale token
				// changes neither protocol state nor its expiry.
				start.writer.wake.Drain()
				wait = true
				return false
			}
			defer func() {
				if stop {
					start.releaseLocked()
				}
			}()
			if pd.dead || lo == nil && pd.wstop {
				if reported {
					reported = false
					c.s.WriteDone(b, written, werr, c.clk.now(), fault)
				}
				stop = true
				return true
			}
			if start.writer.idleAt == writerExpired && !start.writer.poll.Ready.Load() && start.writer.shutdown == nil {
				// Only this worker receives the token and every sender holds sessMu.
				// The next worker creates its channel only if it parks.
				start.writer.wake.C = nil
				c.s.TrimIdleWriter(pd.id, lane)
				stop = true
				return true
			}
			c.writerIdle.Cancel(&start.writer.idle)
			start.writer.idleAt = 0
			now := c.clk.now()
			pd.adoptSamplerLocked(found)
			pd.watchCarrierLocked(now)
			if unsentOK {
				c.s.SetCarrierUnsent(pd.id, lane, unsent, now)
			} else if requested && werr == nil {
				c.s.CarrierUnsentUnavailable(pd.id, lane, now)
			}
			if pd.tuneLowWater && lane == 0 && now.Sub(pd.lowAt) >= lowWaterRetune {
				lowWant = c.s.NotsentLowat(pd.id)
				pd.lowAt = now
			}
			if reported {
				reported = false
				c.s.WriteDone(b, written, werr, now, fault)
				if fault != nil {
					pd.faultLocked(fault)
				}
				if failed && lo == nil {
					pd.carrierFailedLocked(werr)
				}
			}
			shutdown = start.writer.shutdown
			start.writer.shutdown = nil
			if shutdown == nil && werr == nil && (unsentOf == nil || requested) && c.s.ClaimWrite(pd.id, lane, &start.writer.poll) {
				b = c.s.TakeBatch(b)
				produced = c.s.PollTransmit(pd.id, lane, b, core.DefaultBatch, now)
			}
			if produced {
				sampling, find, sampler = pd.trafficLocked(now), lo == nil && pd.findSamplerLocked(now), pd.sampler
			}
			stop = !produced && shutdown == nil && (werr != nil || c.closing || pd.retiring || ending)
			if !stop && !produced && shutdown == nil && !start.writer.poll.Ready.Load() {
				c.s.ParkWriter(pd.id, lane)
				start.writer.idleAt = now.Add(core.Duration(writerIdle))
				start.writer.idle.Value = start.writer
				c.writerIdle.Set(&start.writer.idle, start.writer.idleAt)
				start.writer.wake.Drain()
				wait = true
			}
			return true
		})
		if driveErr != nil {
			if !stop {
				c.peek(start.releaseLocked)
			}
			return
		}
		if lowWant > 0 {
			pd.tcp.setLowWater(int(min(lowWant, uint64(math.MaxInt32))))
		}
		if stop {
			return
		}
		if wait {
			if b != nil {
				core.PutBatch(b)
				b = nil
			}
			select {
			case <-start.writer.wake.C:
			case <-c.done:
				ending = true
			}
			continue
		}
		if produced {
			if account != nil {
				b.RequireProgress()
			}
			var progress func(int)
			if b.TracksShapeProgress() {
				progress = func(n int) { c.locked(func() { c.s.ShapeWriteProgress(b, n, c.clk.now()) }) }
			}
			if sampling && sampler != nil {
				carrierstats.Mark(sampler)
			}
			written, werr = writeBatch(w, pd.framing, b, &gather, progress)
			if pd.framing != FramingRecords && werr == nil && written != b.Len() {
				werr = io.ErrShortWrite
			}
			if werr != nil {
				failed = !pd.closing.Load()
				if e, ok := errors.AsType[*unknownWriteError](werr); ok {
					c.locked(func() { c.s.SetNow(c.clk.now()); c.s.ShapeWriteUnknown(b, e.end) })
				}
				fault = carrierFaultEvidence(werr)
			}
			reported = true
			if find && werr == nil {
				found = c.sessionSampler(pd.hc.io.W)
			}
			if account != nil {
				framed := pd.framing == FramingRecords
				bytes, records, partial := b.Tally(written, framed, sealedOverhead)
				_, imprecise := errors.AsType[*unknownWriteError](werr)
				if progress, ok := errors.AsType[*recordWriteError](werr); ok && !progress.complete {
					partial = progress.bytes
				}
				account.add(RecordTotals{Bytes: bytes, Records: records, PartialBytes: partial, Imprecise: imprecise}, werr != nil)
			}
			if b.Shutdown {
				shutdown = closedChan
			}
		}
		if shutdown != nil {
			<-shutdown
			if lo == nil {
				account.retire()
				pd.hc.shutdownWrite()
			} else {
				lo.close(false)
			}
		}
	}
}

// batchWriter takes a batch without a copy (a stream carrying a nested
// session's pipe).
type batchWriter interface {
	WriteBatch(b *core.Batch) (int, error)
}

// unknownWriteError marks a terminal carrier result with an unidentified accepted
// prefix. end is the encoded end of the attempted unit within the batch.
type unknownWriteError struct {
	cause error
	end   int
}

func (e *unknownWriteError) Error() string { return e.cause.Error() }
func (e *unknownWriteError) Unwrap() error { return e.cause }

// observeWrite distinguishes a carrier refusal from a lost acceptance report.
func observeWrite(write func() error) error {
	returned := false
	err := hostCall(nil, "carrier write", func() error {
		err := write()
		returned = true
		return err
	})
	if !returned {
		return &unknownWriteError{cause: err}
	}
	return err
}

// messageResult returns the proved body prefix and, for an unknown suffix,
// the encoded upper bound. A sealed writer reports partial ciphertext
// separately through the progress callback. Only complete ciphertext
// proves the whole body.
func messageResult(size, envelope, end int, err error) (int, error) {
	if err == nil {
		return size, nil
	}
	proved := 0
	if progress, ok := errors.AsType[*recordWriteError](err); ok {
		if progress.complete {
			return size, err
		}
		if envelope == 0 {
			proved = int(min(progress.bytes, uint64(size)))
		}
		if _, unknown := errors.AsType[*unknownWriteError](err); !unknown {
			return proved, err
		}
	}
	return proved, &unknownWriteError{cause: err, end: end}
}

func writeMessageUnit(w io.Writer, m []byte) (int, error) {
	mw, ok := w.(adapter.MessageWriter)
	if !ok {
		return 0, errors.New("zmux: Records framing needs a MessageWriter")
	}
	err := observeWrite(func() error { return mw.WriteMessage(m) })
	return messageResult(len(m), 0, len(m), err)
}

// writeBatch hands a batch to the carrier in one call (gather write on a
// net.Conn or a adapter.BuffersWriter).
func writeBatch(w io.Writer, framing Framing, b *core.Batch, gather *net.Buffers, progress func(int)) (int, error) {
	if bw, ok := w.(batchWriter); ok && framing == FramingByteStream {
		return bw.WriteBatch(b)
	}
	if framing == FramingRecords {
		if !b.NeedsProgress() {
			if sealed, ok := unprefixed(w).(*sealedWriter); ok && sealed.canSealBatch() {
				if err := sealed.writeRecords(nil, b, nil); err != nil {
					return 0, err
				}
				return b.Len(), nil
			}
		}
		msgs := b.Messages()
		n := 0
		if bw, ok := w.(adapter.MessageBatchWriter); ok && !b.NeedsProgress() {
			for _, m := range msgs {
				n += len(m)
			}
			return messageResult(n, b.EnvelopeSize(), b.EncodedLen(), bw.WriteMessages(msgs))
		}
		mw, ok := w.(adapter.MessageWriter)
		if !ok {
			return 0, errors.New("zmux: Records framing needs a MessageWriter")
		}
		write := mw.WriteMessage
		if b.NeedsProgress() {
			write = func(m []byte) error {
				return observeWrite(func() error { return mw.WriteMessage(m) })
			}
		}
		for i, m := range msgs {
			var err error
			if sealed, ok := unprefixed(w).(*sealedWriter); ok && progress != nil && !sealed.msgs {
				err = sealed.writeMessages([][]byte{m}, func(prefix int) { progress(n + i*b.EnvelopeSize() + prefix) })
			} else {
				err = write(m)
			}
			envelope := b.EnvelopeSize()
			accepted, err := messageResult(len(m), envelope, n+len(m)+(i+1)*envelope, err)
			n += accepted
			if progress != nil && accepted != 0 {
				progress(n + (i+1)*envelope)
			}
			if err != nil {
				return n, err
			}
		}
		return n, nil
	}
	if progress != nil {
		// Keep the immutable layout until every short-write suffix is submitted.
		return writeSuffix(w, b.FlatView(), progress)
	}
	if _, ok := w.(interface{ PreferFlatWrite() }); ok {
		// These byte-stream carriers take one contiguous slice. Reuse the
		// batch's scratch for exactly as long as the carrier owns the write.
		return w.Write(b.FlatView())
	}
	bufs := b.Bufs()
	if len(bufs) == 1 {
		return w.Write(bufs[0])
	}
	if tlsRecords(w) {
		// A gather write would cost a TLS record per buffer.
		return carrierio.WriteFlat(w, bufs)
	}
	if nc, ok := w.(net.Conn); ok {
		*gather = bufs
		n, err := gather.WriteTo(nc)
		*gather = nil
		return int(n), err
	}
	if bw, ok := w.(adapter.BuffersWriter); ok {
		return bw.WriteBuffers(bufs)
	}
	// Any other writer (a transform) gets one write per batch.
	return carrierio.WriteFlat(w, bufs)
}

// ---- lanes ----

// laneOpening exists from the first outbound lane request until retirement.
type laneOpening struct {
	ctx    context.Context
	cancel context.CancelFunc
}

// closeHalves cancels the shared context after claiming the attachment.
func newLaneOpening(ctx context.Context, cancel context.CancelFunc) *laneOpening {
	return &laneOpening{ctx, cancel}
}

// openLane opens a requested outbound lane outside the lock.
func (c *Conn) openLane(pd *pipeDrv) {
	defer c.side.done()
	defer pd.gs.done()
	var w io.WriteCloser
	err := hostCall(c.cfg.Logger, "LaneOpener.OpenLane", func() error {
		var err error
		w, err = pd.opener.OpenLane(pd.opening.ctx)
		return err
	})
	defer func() {
		if w != nil {
			safeLog(c.cfg.Logger, "lane close", func() { _ = w.Close() })
		}
	}()
	var source CarrierHalfSource
	if pd.end.accounting != nil && err == nil && w != nil {
		if named, ok := w.(LaneSource); ok {
			err = hostCall(c.cfg.Logger, "LaneSource", func() error { source = named.LaneSource(); return nil })
		}
		if source == (CarrierHalfSource{}) && pd.hc.io.LanesShareSource {
			source = pd.hc.io.sendSource()
		}
	}
	c.locked(func() {
		if pd.retiring || pd.dead || c.pipes.get(pd.id) != pd {
			return
		}
		if err != nil || c.closing || w == nil {
			c.s.LaneOpenFailed(pd.id)
			return
		}
		if a := pd.end.accounting; a != nil {
			if a.checkSources(CarrierHalfSource{}, source, false, true) != nil {
				c.s.LaneOpenFailed(pd.id)
				return
			}
		}
		lo := &laneOut{w: w, writer: laneWriter{enabled: true}}
		info := core.CarrierInfo{Framing: core.Framing(pd.framing), Lanes: true, MaxRecord: pd.maxRec}
		lane, ok := c.s.LaneOpened(pd.id, info, &lo.writer.poll)
		if !ok {
			return
		}
		if pd.accountSegment != nil {
			lo.account = pd.accountSegment.startHalf(source, true, lane)
		}
		w = nil // The lane now owns its writer.
		lo.lane = lane
		if pd.lanes == nil {
			pd.lanes = map[uint64]*laneOut{}
		}
		pd.lanes[lane] = lo
	})
}

// ---- carrier commands ----

// pendingAct is a carrier command with its attachment, resolved under the
// lock in the critical section that queued it: a retired attachment leaves
// c.pipes in a later critical section, which may run before the command is
// performed, and a command looked up then would be lost (an aborted half
// that is never closed blocks its goroutine for good).
type pendingAct struct {
	pd            *pipeDrv
	lo            *laneOut
	shutdownReady chan struct{}
	reason        string
	a             core.Action
	code          ApplicationErrorCode
	reserved      bool // action may touch the carrier until doAction returns
	start         bool
	// coded: the session has ended, with an application close of code and
	// reason or (0, "") otherwise, before this command ended the pipe
	// (CloseCodeRecorder). The
	// shutdown of a closing session's pipe comes before its inbound side
	// ends, so the code is recorded before either half has ended.
	coded bool
}

// resolveActionLocked binds a to its attachment (under the lock).
func (c *Conn) resolveActionLocked(a core.Action) pendingAct {
	pa := pendingAct{a: a, pd: c.pipes.get(a.Pipe)}
	if pd := pa.pd; pd != nil {
		if pd.retiring {
			// An abort may expedite the outstanding graceful-close timer.
			if a.Kind != core.ActAbort {
				pa.pd = nil
			}
			return pa
		}
		pd.gs.add()
		pa.reserved = true
		pa.lo = pd.lanes[a.Lane]
		if a.Kind == core.ActShutdown {
			pa.shutdownReady = make(chan struct{})
			if a.Lane == 0 {
				pd.shutReq = true
				pd.writer.shutdown = pa.shutdownReady
				c.s.QueueWriter(a.Pipe, a.Lane, &pd.writer.poll)
			} else if pa.lo != nil {
				pa.lo.writer.shutdown = pa.shutdownReady
				c.s.QueueWriter(a.Pipe, a.Lane, &pa.lo.writer.poll)
			}
		}
		if a.Kind == core.ActOpenLane && pd.opener != nil && !c.closing && !pd.retiring {
			if pd.opening == nil {
				pd.opening = newLaneOpening(context.WithCancel(c.ctx))
			}
			pd.gs.add()
			c.side.add()
			pa.start = true
		}
		if a.Kind == core.ActShutdown || a.Kind == core.ActAbort || a.Kind == core.ActClose {
			if e := c.s.Err(); e != nil {
				pa.coded = true // 0 and no reason after any end but an application close
				if e.Kind == core.CloseApplication {
					pa.code, pa.reason = ApplicationErrorCode(e.Code), e.Reason
				}
			}
		}
	}
	return pa
}

// doAction performs a carrier command outside the lock.
func (c *Conn) doAction(pa pendingAct) {
	a, pd, lo, start := pa.a, pa.pd, pa.lo, pa.start
	if pd == nil {
		return
	}
	if pa.reserved {
		defer pd.gs.done()
	}
	switch a.Kind {
	case core.ActShutdown:
		// The lane owns the half-close. Release it after the host callback.
		defer close(pa.shutdownReady)
		if pa.coded {
			pd.hc.recordCloseCode(pa.code, pa.reason)
		}
	case core.ActAbort:
		if pa.coded {
			pd.hc.recordCloseCode(pa.code, pa.reason)
		}
		pd.closeAll()
	case core.ActClose:
		if pa.coded {
			pd.hc.recordCloseCode(pa.code, pa.reason)
		}
		if a.Dir == core.DirBidi {
			pd.closeGraceful(time.Duration(a.After)) // the peer's CONNECTION_CLOSE was read
			return
		}
		if a.Dir&core.DirIn != 0 {
			pd.hc.closeRead()
		}
		if a.Dir&core.DirOut != 0 {
			pd.hc.shutdownWrite()
		}
	case core.ActOpenLane:
		if start {
			labels.GoLabeled(pd.c.pipeTaskLabels(pd.id, "lane-open"), func() { c.openLane(pd) })
		} else if pd.opener == nil {
			// A full critical section: the wakes and actions the failure
			// produces run now.
			c.locked(func() {
				c.s.LaneOpenFailed(pd.id)
			})
		}
	case core.ActResetLane:
		if lo != nil {
			lo.close(true)
		}
	}
}

// closeAll aborts every half and lane of the attachment.
func (pd *pipeDrv) closeAll() {
	pd.closeHalves(true, 0)
}

func (pd *pipeDrv) closeGraceful(bound time.Duration) {
	pd.closeHalves(false, bound)
}

// Retirement claims the halves and reserves the abort timer before the
// first host close. A concurrent abort can bring the timer forward.
func (pd *pipeDrv) closeHalves(abort bool, bound time.Duration) {
	var lanes []*laneOut
	var in map[*inboundLane]struct{}
	var stop context.CancelFunc
	var escalate func()
	owner := false
	pd.c.peek(func() {
		if pd.retiring {
			if abort && pd.graceT != nil && pd.graceT.Stop() {
				escalate = pd.graceAb
			}
			return
		}
		owner = true
		pd.retiring = true
		pd.closing.Store(true)
		pd.accountSegment.retire()
		pd.writer.wake.FireLocked()
		for _, lo := range pd.lanes {
			lo.writer.wake.FireLocked()
			lanes = append(lanes, lo)
		}
		if pd.opening != nil {
			stop = pd.opening.cancel
		}
		in, pd.inLanes = pd.inLanes, nil
		refs := int32(1) // the close pass
		if !abort {
			refs++ // independently scheduled abort
		}
		for lane := range in {
			if !lane.owner.reserveRefs(refs) {
				delete(in, lane)
			} else if !abort {
				lane.graceHeld = true
			}
		}
		if !abort {
			pd.gs.add()
			pd.graceAb = func() {
				defer pd.gs.done()
				defer pd.c.peek(func() { pd.graceAb, pd.graceT = nil, nil })
				for lane := range in {
					pd.c.settleGrace(lane)
				}
				safeLog(pd.c.cfg.Logger, "carrier Abort", func() { pd.hc.abort(net.ErrClosed) })
				for _, lo := range lanes {
					lo.abort()
				}
			}
			// Host time, like closeFlush: a bound on carrier IO must expire
			// even when the session clock (ClockDomain) is frozen.
			pd.graceT = time.AfterFunc(bound, pd.graceAb)
		}
	})
	if escalate != nil {
		escalate()
	}
	if !owner {
		return
	}
	if stop != nil {
		stop()
	}
	pd.endChannel()
	safeLog(pd.c.cfg.Logger, "carrier close", func() { pd.hc.closeAll(abort, net.ErrClosed) })
	for _, lo := range lanes {
		safeLog(pd.c.cfg.Logger, "lane close", func() { lo.close(abort) })
	}
	for lane := range in {
		if abort {
			lane.abort()
		}
		lane.close()
		lane.owner.release()
	}
	pd.gs.finish()
}

// fail closes the session after a panic outside the lock.
func (c *Conn) fail(p any) {
	c.locked(func() { panic(p) })
}

// ---- orphaned handles (GC cleanup) ----

// orphanQueue is a lock-free stack of the handles collected unclosed: the
// runtime's cleanup goroutine pushes, the session takes them all under its
// lock.
type orphanQueue struct{ head atomic.Pointer[handle] }

func (q *orphanQueue) push(h *handle) {
	for {
		old := q.head.Load()
		h.orphanNext = old
		if q.head.CompareAndSwap(old, h) {
			return
		}
	}
}

// orphanSweep bounds how long a handle collected unclosed waits for its
// release on a session without other activity: while the session has
// unreleased handles its timer fires at least this often.
const orphanSweep = 5 * time.Second

// releaseOrphansLocked releases the handles collected unclosed (under the
// lock); every critical section calls it.
func (c *Conn) releaseOrphansLocked() {
	if c.orphans.head.Load() == nil {
		return
	}
	for h := c.orphans.head.Swap(nil); h != nil; {
		next := h.orphanNext
		h.orphanNext = nil
		c.s.Release(h.st)
		h = next
	}
}

// addAfterIO registers an independent lifetime release after physical close.
func (g *pipeGoroutines) addAfterIO(done func()) {
	g.mu.Lock()
	if g.fired {
		g.mu.Unlock()
		done()
		return
	}
	prior := g.afterIO
	g.afterIO = func() {
		if prior != nil {
			prior()
		}
		done()
	}
	g.mu.Unlock()
}
