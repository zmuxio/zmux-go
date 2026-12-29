package zmux

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/labels"
	"github.com/zmuxio/zmux-go/internal/limit"
	"github.com/zmuxio/zmux-go/internal/streamref"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// Role is the role argument of Start; the zero value is invalid, so a
// forgotten role is an error rather than a silent client.
type Role uint8

const (
	// RoleClient is the initiator (the endpoint that dialled the carrier).
	RoleClient Role = iota + 1
	// RoleServer is the responder.
	RoleServer
	// RoleAuto negotiates the role with zmux_role (symmetric carriers).
	RoleAuto
)

// StreamID is a stream identifier (RFC 9000).
type StreamID int64

// Conn is a zmux session. Its methods are safe for concurrent use.
//
// A session is not closed by the garbage collector: like a net.Conn it
// holds its carriers, goroutines and timers until Close (or
// CloseWithError, Shutdown or the peer's close) ends it, so every session
// must be closed, also when its streams are all done.
//
// Concurrency model: one mutex guards the sans-IO core; no
// I/O or blocking runs under it. Each inbound lane has a reader. Each
// outbound lane starts a writer on demand and keeps it for writerIdle after
// an empty poll. A lane wake signals its parked writer under the lock or
// reserves a new writer to launch after unlock.
type Conn struct {
	controlWork     *controlQueues
	handshakeShaper shaping.HandshakeShaper
	handshakeChange chan struct{}
	timer           timeshim.Timer // fires for the session's pending work (session lock)
	ctx             context.Context
	err             error // terminal error once done
	// firstTimer releases a held first flight at the handshake timeout;
	// firstTimeouts counts that (session lock).
	firstTimer timeshim.Timer
	stopSetup  func() bool // detach the establishment context on early return
	// admitted is the admission value of the bootstrap carrier (set
	// before the session is shared, never changed).
	bootstrapAdmission any // entry admission value, before any inner peer credential
	admitted           any

	s             *core.Session // the sans-IO core (session lock)
	cfg           *driverConfig
	authorizeJoin JoinAuthorizer // authorizer for subsequent Joins (session lock)
	joinRefs      atomic.Uint64  // the last JoinRef issued

	bindingGeneration uint64
	nextCapacityBatch uint64
	control           *SessionControl
	directionLog      *directionObservationLog
	pipes             pipeDrivers
	done              <-chan struct{}
	cancel            context.CancelCauseFunc
	// exp is the late exporter of PipeAuth.Exporter, nil without it.
	exp *lateExporter
	// boot holds the bootstrap carrier's exporters (ExportKeyingMaterial),
	// nil when it has none; set before the session is shared.
	boot *lateExporter
	// verdictDone closes once the carrier's early-data verdict has been
	// applied; nil without one (set before the session is shared).
	verdictDone chan struct{}
	// setup is what the session needs only while it is being set up
	// (session lock); nil once it is (connSetup).
	setup *connSetup
	// orphans are the handles collected unclosed (cleanupHandle); handles
	// counts those not released, and while there are any the timer also
	// fires at sweepAt to release orphans (session lock).
	orphans            orphanQueue
	handlers           *connHandlers // allocated on first registration, guarded by sessMu
	onAbandon          func(error)   // ListenerConfig.OnAbandon while queued for Accept
	lst                *Listener     // the listener that accepted the session
	suspPrev, suspNext *Conn         // under the session registry membership shard
	hk                 *hooks        // application hooks (nil: none)
	receiveScheduler   Scheduler     // local receive preference (session lock)
	// ending is closed when the first Close or Abort has returned; nil
	// before either. closeSig, while Close waits, is woken at every
	// unlock.
	ending   chan struct{}
	closeSig *core.Signal
	clk      clock
	closeMsg string

	streamTimers core.DeadlineQueue[*handle]
	writerIdle   core.DeadlineQueue[*laneWriter]
	// Wait only while a receive grant is short of backing (session lock).
	receiveWait *receiveWatch
	// The Locators lst knows the session by (at most two), under the session registry membership shard.
	lstLocs []string

	events eventQueue
	// side counts every goroutine of the session that Wait waits for:
	// those started in its critical sections (add) and those started
	// outside them (goSide: rejoins, channel drain and lane opens).
	// It is sealed when done is closed: no goSide starts after
	// that, and the last goroutine to end closes Done's channel.
	side pipeGoroutines
	chIn *chIn // received channel datagrams for the session
	// The bootstrap carrier's protocol and live TLS sources stay available
	// to Info after pipe zero retires.
	bootProtocols *carrierProtocols
	nextAttempt   AttemptID // session owner
	coreTimerAt   core.Time // deadline computed by the core at the last session mutation
	timerAt       core.Time
	timerVersion  atomic.Uint64 // invalidates an early precise callback
	timerArm      core.Time     // when the timer was armed to fire
	timerLate     time.Duration // smoothed lateness of the host timer
	// Readers announce input they have read before taking the session
	// lock (announceInput): in inputAnnounced[inputEpoch&1]. A timer
	// firing while input is announced advances the epoch and leaves its
	// protocol verdicts (timerOwed) to the readers announced in the old
	// one, so input already received is applied before any timeout is
	// judged. Later announcements count in the new epoch and do not extend
	// the wait: each reader it waits for passes the lock once.
	inputEpoch     atomic.Uint64
	inputAnnounced [2]atomic.Int32
	firstTimeouts  uint64
	id             SessionID
	handles        int
	// shapeFaults are the shaper panics already logged (session lock).
	shapeFaults    uint64
	sweepAt        core.Time
	suspGeneration uint64 // advanced under session and suspension locks
	nestedLanes    int    // lanes that nested pipes hold on this session
	// closeCode and closeMsg are the first Close's, which an Abort during
	// its flush sends instead of its own (the first call decides).
	closeCode ApplicationErrorCode
	chInMax   int // capacity of the datagram receive queue
	// doneOnce publishes the session's end.
	doneOnce   sync.Once
	unregister sync.Once
	sessMu     sync.Mutex  // guards s and the fields marked so
	inSusp     atomic.Bool // membership in the listener suspension list
	dialed     Endpoint    // who dialed the bootstrap carrier; 0: unknown
	carrier    CarrierKind // kind of the bootstrap carrier
	// The small flags sit together, so that they pack into one word.
	closing          bool // CLOSED: no new goroutines
	aborted          bool // Abort was called
	listenerAccepted bool // guarded by the listener stop cutoff until its final snapshot

	// earlyIn: the bootstrap carrier delivered early data, whose streams
	// are replayable (set before the session is shared).
	earlyIn bool
	// A shaping deadline is met in place: the timer is armed lead before
	// it, by the host timer's observed lateness, and the callback waits
	// for the deadline itself.
	timerPrecise bool
	// timerOwed: a timer firing deferred its verdicts to the readers
	// announced in epoch slot owedSlot: the core's (owedCore) and the
	// host deadline verdicts (owedHost, see timerVerdictLocked). A firing
	// while that deferral is outstanding waits for the following epoch
	// (nextCore, nextHost). Released host verdicts (dueHost) run once the
	// drive that released them has drained its events.
	timerOwed bool
	// heldReader is the reader whose drive is running, if the owed
	// verdicts still wait for it.
	heldReader *pipeDrv
	owedSlot   uint8
	owedCore   bool
	nextCore   bool
	*hostVerdicts
}

// ok reports a session the package made: neither nil nor the zero value.
func (c *Conn) ok() bool { return c != nil && c.s != nil }

// Host deadline queues are needed only when a setup timeout races announced input.
type hostVerdicts struct {
	owedHost []func()
	nextHost []func()
	dueHost  []func()
}

var sigPool = sync.Pool{New: func() any { s := make([]*core.Signal, 0, 16); return &s }}
var actPool = sync.Pool{New: func() any { s := make([]core.Action, 0, 4); return &s }}
var pendPool = sync.Pool{New: func() any { s := make([]pendingAct, 0, 4); return &s }}

// peek leaves pending protocol work for the next driving critical section.
func (c *Conn) peek(f func()) {
	_ = c.drive(func() bool { f(); return false })
}

func (c *Conn) locked(f func()) {
	_ = c.drive(func() bool { f(); return true })
}

func lockedValue[T any](c *Conn, f func() T) (v T) {
	c.locked(func() { v = f() })
	return v
}

func lockedError(c *Conn, f func() error) (err error) {
	if fault := c.drive(func() bool { err = f(); return true }); fault != nil {
		err = fault
	}
	return err
}

func lockedResult[T any](c *Conn, f func() (T, error)) (v T, err error) {
	if fault := c.drive(func() bool { v, err = f(); return true }); fault != nil {
		var zero T
		return zero, fault
	}
	return v, err
}

func lockedPair[T, U any](c *Conn, f func() (T, U)) (v T, w U) {
	c.locked(func() { v, w = f() })
	return v, w
}

func lockedTriple[T, U, V any](c *Conn, f func() (T, U, V)) (a T, b U, d V) {
	c.locked(func() { a, b, d = f() })
	return a, b, d
}

// drive owns the session lock and the delivery of the work a mutation
// commits. It also covers observation-only sections and the driver's
// timer and writer paths, which sometimes have no protocol work to run.
func (c *Conn) drive(f func() bool) (fault error) {
	c.sessMu.Lock()
	c.s.BeginMemory()
	held := true
	defer func() {
		if p := recover(); p != nil {
			if !held {
				c.sessMu.Lock()
				c.s.BeginMemory()
			}
			fault = c.endDrive(p)
		} else if held {
			c.s.CommitMemory(&c.sessMu)
		}
	}()
	// A buffered read can advance the drain with no carrier input or timer tick.
	if c.s != nil && c.s.State() == core.StateClosing {
		c.s.SetNow(c.clk.now())
	}
	if f() {
		c.finishDrive(&held)
	}
	return nil
}

func (c *Conn) finishDrive(held *bool) {
	if !c.closing && c.orphans.head.Load() != nil {
		c.releaseOrphansLocked()
	}
	c.s.DispatchCapsules()
	if c.setup != nil {
		c.setupDueLocked()
	}
	if c.controlWork != nil && len(c.controlWork.holdCancels) != 0 && c.s.State() >= core.StateClosing {
		for _, cancel := range c.controlWork.holdCancels {
			(*cancel)()
		}
		c.controlWork.holdCancels = nil
	}
	if c.s.SettlePending() {
		c.s.Settle()
	}
	// Logical close withdraws outstanding capacity changes. The
	// protocol and the held opener can finish their I/O independently.
	if len(c.activeChanges()) != 0 && c.s.State() >= core.StateClosing {
		for len(c.activeChanges()) != 0 {
			c.activeChanges()[0].cancelLocked()
		}
	}
	wakeEvents := c.drainEventsLocked()
	for c.hostVerdicts != nil && len(c.dueHost) != 0 {
		// Deadline verdicts released by input applied in this drive see
		// the events that input produced (a confirmed join) first.
		due := c.dueHost
		c.dueHost = nil
		for _, f := range due {
			f()
		}
		wakeEvents = c.drainEventsLocked() || wakeEvents
	}
	if f := c.s.ShapeFaults(); f > c.shapeFaults {
		c.shapeFaults = f
		c.hk.warn("zmux: a Shaper, its factory or the HandshakeShaper panicked; the panic was contained (ShapingStats.Faults)")
	}
	// Accepting an empty offer can finish the read drain. Settle that
	// change before publishing the end and rearming timers.
	var deliveries []func()
	if c.handlers != nil && c.ending == nil && c.s.State() != core.StateClosed {
		deliveries = c.collectStreamsLocked()
	}
	closed := c.s.State() == core.StateClosed && !c.closing
	if c.s.State() != core.StateClosed {
		c.rearmLocked(c.writerIdle.Next())
	}
	var timers [2]timeshim.Timer
	if closed {
		timers = c.recordEndLocked()
	}
	c.watchReceiveCreditLocked()
	// Most turns have no carrier commands. Borrow delivery buffers only
	// for work that must cross the unlock.
	var pp *[]pendingAct
	var pend []pendingAct
	if c.s.HasActions() {
		ap := actPool.Get().(*[]core.Action)
		acts := c.s.TakeActions((*ap)[:0]) // confirmation expiry can enqueue carrier closes
		pp = pendPool.Get().(*[]pendingAct)
		pend = (*pp)[:0]
		for _, a := range acts {
			pend = append(pend, c.resolveActionLocked(a))
		}
		clear(acts)
		*ap = acts[:0]
		actPool.Put(ap)
	}
	// Reserve writers for the poll requests and shutdowns queued under this lock.
	var first [1]writerStart
	starts := c.reserveWritersLocked(first[:0])
	var wp *[]*core.Signal
	var ws []*core.Signal
	if c.s.HasWakes() || c.closeSig != nil || wakeEvents {
		wp = sigPool.Get().(*[]*core.Signal)
		ws = c.s.TakeWakes((*wp)[:0])
		if c.closeSig != nil {
			ws = append(ws, c.closeSig)
		}
		if wakeEvents {
			ws = c.wakeEventWaitersLocked(ws)
		}
	}
	startEvents := c.prepareEventsLocked()
	reader := c.heldReader
	c.heldReader = nil
	hk := c.hk
	hk.note(c.s.HasWindowProposal(), c.s.WantsPick())
	handoffs := c.s.TakeHandoffEvents()
	c.releaseSetupWakeLocked()
	c.s.CommitMemory(&c.sessMu)
	*held = false
	for _, start := range starts {
		go start.run()
	}
	for _, deliver := range deliveries {
		go deliver()
	}
	if startEvents {
		go c.deliverEvents()
	}
	if closed {
		c.stopSessionTimers(timers)
		c.unregisterSession()
	}
	if reader != nil && (len(pend) != 0 || len(handoffs) != 0 || slices.ContainsFunc(ws, (*core.Signal).Hooked)) {
		// Host code may block, and a deferred verdict must not wait for it.
		c.locked(func() { c.releaseReadLocked(reader) })
	}
	c.deliverSignals(ws, handoffs)
	if wp != nil {
		clear(ws)
		*wp = ws[:0]
		sigPool.Put(wp)
	}
	if pp != nil {
		for _, pa := range pend {
			c.doActionContained(pa)
		}
		clear(pend)
		*pp = pend[:0]
		pendPool.Put(pp)
	}
	hk.start()
	if closed {
		c.publishEnd()
	}
}

type receiveWatch struct {
	wait core.MemoryWait
	stop chan struct{}
}

func (c *Conn) watchReceiveCreditLocked() {
	wait := c.s.MemoryWait()
	if current := c.receiveWait; current != nil {
		if current.wait == wait {
			return
		}
		close(current.stop)
		c.receiveWait = nil
	}
	if wait == (core.MemoryWait{}) {
		return
	}
	stop := make(chan struct{})
	watch := &receiveWatch{wait, stop}
	c.receiveWait = watch
	go func() {
		select {
		case <-wait.Slots[0]:
		case <-wait.Slots[1]:
		case <-wait.Window:
		case <-wait.Turnover:
		case <-wait.Pressure:
		case <-stop:
			return
		case <-c.done:
			return
		}
		c.locked(func() {
			if c.receiveWait == watch {
				c.s.WakeReceiveCredit()
			}
		})
	}()
}

// recordEndLocked records the terminal state and the outcome of pending
// joins before the driver releases the lock.
func (c *Conn) recordEndLocked() [2]timeshim.Timer {
	c.detachSetupLocked()
	c.err = sessionErr(c.s.Err())
	if log := c.directionLog; log != nil {
		log.notify()
	}
	c.s.NotifyCapacity()
	if c.handlers != nil {
		c.handlers.bidi.call = nil
		c.handlers.uni.call = nil
	}
	c.events.freeze()
	c.hk.trace(traceItem{closed: true, err: c.err})
	c.endFirstRTTLocked()
	for _, pd := range c.pipes.all {
		if o := pd.end.join; o != nil && !o.settled {
			o.publishLocked(c.err)
		}
		pd.end.end()
	}
	c.closing = true
	c.streamTimers.Clear()
	c.timerVersion.Add(1)
	c.timerAt = core.Never
	timers := [2]timeshim.Timer{c.timer, c.firstTimer}
	c.timer, c.firstTimer = nil, nil
	return timers
}

func (c *Conn) stopSessionTimers(timers [2]timeshim.Timer) {
	for _, timer := range timers {
		if timer != nil {
			safeLog(c.cfg.Logger, "session timer stop", func() { timer.Stop() })
		}
	}
}

func (c *Conn) deliverSignals(wakes []*core.Signal, handoffs []core.HandoffEvent) {
	for _, wake := range wakes {
		wake.Fire()
		if hook := wake.Hook.Load(); hook != nil {
			safeLog(c.cfg.Logger, "session notification", *hook)
		}
	}
	for _, handoff := range handoffs {
		safeLog(c.cfg.Logger, "session handoff", handoff.Deliver)
	}
}

// unregisterSession removes listener membership before waking establishment
// waiters, which may observe the end before Done.
func (c *Conn) unregisterSession() {
	if c.lst != nil {
		c.lst.sessionClosed(c)
	}
}

// publishEnd seals the workers and removes the session's registries.
func (c *Conn) publishEnd() {
	c.doneOnce.Do(func() {
		unregisterLaneKey(c)
		forgetNesting(c)
		c.side.seal()
		c.cancel(c.err)
		c.side.finish()
	})
}

// endDrive terminates a failed drive without resuming protocol work. It
// owns the lock on entry and delivers shutdown work after releasing it.
func (c *Conn) endDrive(p any) error {
	reason := "internal error"
	switch v := p.(type) {
	case string:
		reason += ": " + v
	case error:
		reason += ": " + v.Error()
	}
	var abort []*pipeDrv
	var wakes []*core.Signal
	var handoffs []core.HandoffEvent
	var timers [2]timeshim.Timer
	var startEvents bool
	err := func() error {
		defer c.s.CommitMemory(&c.sessMu)
		c.s.EndInternal(reason)
		if c.setup != nil {
			c.setupDueLocked()
		}
		err := sessionErr(c.s.Err())
		for len(c.activeChanges()) != 0 {
			c.activeChanges()[0].cancelWithCauseLocked(err)
		}
		if !c.closing {
			timers = c.recordEndLocked()
		}
		c.releaseSetupWakeLocked()
		for _, pd := range c.pipes.all {
			abort = append(abort, pd)
		}
		c.s.TakeActions(nil)
		wakes = c.wakeEventWaitersLocked(c.s.TakeWakes(nil))
		if c.closeSig != nil {
			wakes = append(wakes, c.closeSig)
		}
		handoffs = c.s.TakeHandoffEvents()
		startEvents = c.prepareEventsLocked()
		return err
	}()
	defer c.publishEnd()
	c.hk.warn("zmux: internal session panic")
	c.stopSessionTimers(timers)
	c.unregisterSession()
	c.deliverSignals(wakes, handoffs)
	if startEvents {
		go c.deliverEvents()
	}
	for _, pd := range abort {
		safeLog(c.cfg.Logger, "carrier", pd.closeAll)
	}
	c.hk.start()
	return err
}

// doActionContained performs a carrier command; a panic of the carrier's
// code is contained (logged), so that the drive can finish.
func (c *Conn) doActionContained(pa pendingAct) {
	safeLog(c.cfg.Logger, "carrier", func() { c.doAction(pa) })
}

func (c *Conn) rearmLocked(idleAt core.Time) {
	c.coreTimerAt = c.s.NextTimeout()
	c.rearmDriverLocked(idleAt)
}

func (c *Conn) rearmDriverLocked(idleAt core.Time) {
	if c.owedCore || c.nextCore {
		// The last reader the deferred firing waits for runs the due
		// verdicts and rearms after them.
		return
	}
	t := min(c.coreTimerAt, idleAt, c.streamTimers.Next())
	switch {
	case c.handles == 0:
		c.sweepAt = 0
	case c.sweepAt == 0:
		c.sweepAt = c.clk.now().Add(core.Duration(orphanSweep))
		fallthrough
	default:
		t = min(t, c.sweepAt)
	}
	if t == c.timerAt {
		return
	}
	armed := c.timer != nil && c.timerAt >= 0 && c.timerAt != core.Never
	advancePrecise := c.timerPrecise && t < c.timerAt
	if c.timerPrecise {
		c.timerVersion.Add(1)
	}
	c.timerAt = t
	if t == core.Never {
		if armed {
			c.timer.Stop()
		}
		return
	}
	c.timerPrecise = c.cfg.ShapingPreciseTimer && c.clk.ext == nil && t == c.s.ShapingDeadline()
	arm := c.timerDeadline()
	// An earlier scheduled callback can install a deferred deadline.
	// Pulling a deadline forward still resets the timer immediately.
	if !armed || advancePrecise || arm < c.timerArm {
		c.armTimer(arm)
	}
}

func (c *Conn) timerDeadline() core.Time {
	if c.timerPrecise {
		return c.timerAt.Add(-core.Duration(min(c.timerLate+c.timerLate/4+50*time.Microsecond, maxTimerLead)))
	}
	return c.timerAt
}

func (c *Conn) armTimer(arm core.Time) {
	c.timerArm = arm
	if c.timer == nil {
		c.timer = c.clk.afterFuncAt(arm, c.onTimer)
	} else {
		c.clk.resetAt(c.timer, arm)
	}
}

// timerFires counts session timer callbacks (tests: quiet sessions fire
// none).
var timerFires atomic.Int64

// maxTimerLead bounds how long a timer callback waits in place for a
// shaping deadline: it yields in a loop (busy) for up to this long per
// deadline, the CPU cost of meeting shaping deadlines precisely
// (SetShaper).
const maxTimerLead = 2 * time.Millisecond

// announceInput records, before the session lock is taken, that a reader
// holds input; it returns the epoch slot that inputAppliedLocked or
// inputDroppedLocked ends.
func (c *Conn) announceInput() uint8 {
	slot := uint8(c.inputEpoch.Load() & 1)
	c.inputAnnounced[slot].Add(1)
	return slot
}

// inputAppliedLocked ends an announcement after its input was applied;
// the last reader a timer firing waits for runs its verdicts.
func (c *Conn) inputAppliedLocked(slot uint8) {
	if c.inputAnnounced[slot].Add(-1) == 0 && c.timerOwed && c.owedSlot == slot {
		c.releaseOwedLocked(true)
	}
}

// inputDroppedLocked ends an announcement whose apply panicked: the
// session is ending, no verdict runs.
func (c *Conn) inputDroppedLocked(slot uint8) {
	if c.inputAnnounced[slot].Add(-1) == 0 && c.timerOwed && c.owedSlot == slot {
		c.releaseOwedLocked(false)
	}
}

// releaseOwedLocked runs the verdicts the drained slot owed: the core's
// at once (unless the session is ending), the host's after the drive's
// events. Firings that came while the slot was owed now wait for the
// readers of the following epoch, if any.
func (c *Conn) releaseOwedLocked(apply bool) {
	c.timerOwed = false
	// A core-only deferral has no host verdicts to carry forward.
	var empty hostVerdicts
	h := c.hostVerdicts
	if h == nil {
		h = &empty
	}
	verdict := func(core bool, host []func()) {
		if core && apply && !c.closing {
			c.applyTimeoutLocked(c.clk.now())
		}
		h.dueHost = append(h.dueHost, host...)
	}
	verdict(c.owedCore, h.owedHost)
	c.owedCore, h.owedHost = false, nil
	if next, host := c.nextCore, h.nextHost; next || len(host) != 0 {
		c.nextCore, h.nextHost = false, nil
		if c.deferVerdictsLocked(len(host) != 0 || c.s.InputTimeoutDue(c.clk.now())) {
			c.owedCore, h.owedHost = next, host
		} else {
			verdict(next, host)
		}
	}
}

func (c *Conn) releaseReadLocked(pd *pipeDrv) {
	if pd.endHoldLocked() {
		c.inputAppliedLocked(c.owedSlot)
	}
}

func (pd *pipeDrv) endHoldLocked() bool {
	held := pd.readHeld
	pd.readHeld = false
	if held && pd.wire != nil {
		pd.wire.Next.Store(nil)
	}
	return held
}

// Requesting another read means the decoder cannot publish yet.
// If a read overlapped the queue sample, reconcile once while the
// socket is stationary. Later sends can never increase the cutoff.
// The carrier's Read is on the stack, perhaps with a lock that its Close
// takes: what the verdicts lead to runs elsewhere.
func (pd *pipeDrv) needWire(pos uint64) {
	_ = pd.c.drive(func() bool {
		if !pd.readHeld {
			return false
		}
		if pd.wireRaced {
			pd.wireRaced = false
			pd.wireEnd = min(pd.wireEnd, pos+uint64(tcpQueued(pd.wire.TCP)))
		}
		if pos < pd.wireEnd {
			return false
		}
		if c, slot := pd.c, pd.c.owedSlot; pd.endHoldLocked() {
			c.goSide(c.ctx, "input-cut", func() {
				c.locked(func() { c.inputAppliedLocked(slot) })
			})
		}
		return false
	})
}

func (pd *pipeDrv) holdReadLocked() bool {
	// Arm before sampling. A reader crossing the boundary either sees
	// the request or has already entered the next socket read.
	next := pd.needWire
	pd.wire.Next.Store(&next)
	before, _ := pd.wire.Position()
	n := tcpQueued(pd.wire.TCP)
	pos, decoding := pd.wire.Position()
	pd.wireEnd = pos + uint64(n)
	pd.wireRaced = pos != before
	if n == 0 && !decoding {
		pd.wire.Next.Store(nil)
		return false
	}
	return true
}

// An opaque decoder has no per-reader wire cutoff.
// Allow one dispatch to publish, even if the read never returns.
func (c *Conn) finishOpaqueCut(epoch uint64, readers []*pipeDrv) {
	runtime.Gosched()
	c.locked(func() {
		for _, pd := range readers {
			if !c.timerOwed || c.inputEpoch.Load() != epoch {
				return
			}
			if pd.readHeld && pd.reading.Load() {
				c.releaseReadLocked(pd)
			}
		}
	})
}

// Each active reader can contribute once to the same finite epoch.
func (c *Conn) deferVerdictsLocked(checkSockets bool) bool {
	if c.timerOwed {
		panic("zmux: verdicts deferred twice")
	}
	if checkSockets {
		var readers []*pipeDrv
		for _, pd := range c.pipes.all {
			if pd.dead || pd.retiring || pd.end.retired || !pd.reading.Load() {
				continue
			}
			if pd.wire == nil {
				readers = append(readers, pd)
			} else if pd.holdReadLocked() {
				pd.readHeld = true
				c.announceInput()
			}
		}
		if len(readers) != 0 {
			epoch := c.inputEpoch.Load() + 1
			if c.goSide(c.ctx, "input-cut", func() { c.finishOpaqueCut(epoch, readers) }) {
				for _, pd := range readers {
					pd.readHeld = true
					c.announceInput()
				}
			}
		}
	}
	if c.inputAnnounced[0].Load() == 0 && c.inputAnnounced[1].Load() == 0 {
		return false
	}
	slot := uint8((c.inputEpoch.Add(1) - 1) & 1)
	if c.inputAnnounced[slot].Load() == 0 {
		return false // only announcements made after the firing
	}
	c.timerOwed, c.owedSlot = true, slot
	return true
}

// timerVerdictLocked runs a host deadline verdict (an attempt or batch
// deadline timer) under the same rule as the core's: input readers
// announced before the firing apply it first, so a confirmation already
// received is not lost to the timer. f re-checks its own state.
func (c *Conn) timerVerdictLocked(f func()) {
	next := c.timerOwed
	if !next && !c.deferVerdictsLocked(true) {
		f()
		return
	}
	if c.hostVerdicts == nil {
		c.hostVerdicts = new(hostVerdicts)
	}
	if next {
		c.nextHost = append(c.nextHost, f)
	} else {
		c.owedHost = append(c.owedHost, f)
	}
}

func (c *Conn) waitPreciseTimer() {
	var now core.Time
	var at core.Time
	var precise bool
	var version uint64
	c.peek(func() {
		now = c.clk.now()
		if late := time.Duration(now - c.timerArm); late >= 0 && late < time.Second {
			c.timerLate += (late - c.timerLate) / 8
		}
		at, precise = c.timerAt, c.timerPrecise
		version = c.timerVersion.Load()
	})
	if precise && at != core.Never && time.Duration(at-now) <= maxTimerLead {
		// Wait in place for the deadline the timer fired ahead of. A
		// callback that started before a rearm reads the new deadline,
		// which may be further away: it does not wait (the rearmed timer
		// fires for it).
		for c.timerVersion.Load() == version && c.clk.now() < at {
			runtime.Gosched()
		}
	}
}

func (c *Conn) onTimer() {
	timerFires.Add(1)
	if c.cfg.ShapingPreciseTimer && c.clk.ext == nil {
		c.waitPreciseTimer()
	}
	_ = c.drive(func() bool {
		if c.closing || c.timerAt == core.Never {
			return false
		}
		now := c.clk.now()
		if now < c.timerAt {
			// A stale callback has no protocol work or writer expiries due.
			c.armTimer(c.timerDeadline())
			return false
		}
		c.timerAt = -1
		sweep := c.sweepAt != 0 && now >= c.sweepAt
		if sweep {
			c.sweepAt = 0 // the orphans are released in unlock; rearm moves it
		}
		c.expireWritersLocked(now)
		if !sweep && now < min(c.coreTimerAt, c.streamTimers.Next()) {
			// Expiring a parked writer changes only driver state. Reuse the
			// core deadline, which every session mutation republishes under
			// this lock, and leave protocol timer work to that deadline.
			c.rearmDriverLocked(c.writerIdle.Next())
			if c.timerAt == core.Never {
				// The last parked writer expired and there is no other
				// timer work. Keep reusing the timer during active bursts.
				c.timer = nil
			}
			return false
		}
		if now >= min(c.coreTimerAt, c.streamTimers.Next()) {
			c.timeoutLocked(now)
		}
		return true
	})
}

// Start establishes a session over any carrier with an explicit role. It
// normally returns after both directions of the parameter exchange finish.
// On early return Info reports Established only after the
// local write succeeds and the peer parameters have been processed.
//
// The carrier belongs to zmux from the call on, whether Start succeeds or
// fails: on any error, ErrInvalidConfig included, the caller does not
// close its halves. They are closed before Start returns unless the
// session's writer already took them; then the setup is cancelled and
// they close in the background, interrupting a blocked write. ctx bounds
// establishment only; the session's lifetime is Conn.Context, which does
// not inherit ctx.
//
// A session in the server or auto role started here has no Listener, so
// it cannot take joins: SteadyAttachments above one or ResumeTimeout is
// ErrInvalidConfig (serve such sessions with a Listener).
func Start(ctx context.Context, p PipeIO, role Role, cfg *Config) (*Conn, error) {
	p = owned(p)
	var c *Conn
	err := hostCall(nil, "bootstrap setup", func() error { var e error; c, e = start(ctx, p, role, cfg); return e })
	if err != nil {
		p.own.CloseUnreleased()
		return nil, err
	}
	return c, nil
}

func start(ctx context.Context, p PipeIO, role Role, cfg *Config) (*Conn, error) {
	if p.R == nil || p.W == nil {
		return nil, fmt.Errorf("%w: the bootstrap carrier needs both halves", ErrInvalidConfig)
	}
	if err := p.validate(); err != nil {
		return nil, err
	}
	cfg = cfg.Clone()
	transport := core.RoleInitiator
	crole := core.RoleInitiator
	switch role {
	case RoleClient:
	case RoleServer:
		transport, crole = core.RoleResponder, core.RoleResponder
	case RoleAuto:
		transport, crole = core.RoleAuto, core.RoleAuto
	default:
		return nil, fmt.Errorf("%w: role %d", ErrInvalidConfig, role)
	}
	cc, err := cfg.coreConfig(crole, transport)
	if err != nil {
		return nil, err
	}
	if role == RoleClient {
		_, cc.EarlyCarrier = earlyCarrier(p, &cfg.Security.EarlyData)
	}

	if role != RoleClient && (cc.SessionPolicy.Limits.SteadyAttachments > 1 || cc.Resume > 0) {
		return nil, fmt.Errorf("%w: Config.Multipath.SteadyAttachments=%d, Config.Multipath.ResumeTimeout=%v: use a Listener for inbound joins or set the limits to one and zero", ErrInvalidConfig, cc.SessionPolicy.Limits.SteadyAttachments, time.Duration(cc.Resume))
	}
	return setupCore(ctx, p, cfg, cc, nil, nil, nil, nil)
}

// startCore starts a session from a resolved core configuration; lst is
// the listener that owns it, if any, and admitted the admission value of
// its bootstrap carrier. On an error it closes p, or, when the session
// already owned p, returns the session too: it is ending and closes p
// itself once its CONNECTION_CLOSE is out. The caller never closes p.
func startCore(ctx context.Context, p PipeIO, cfg *Config, cc core.Config, lst *Listener, admitted, entry any, wait *attachment) (*Conn, error) {
	p = owned(p)
	c, err := setupCore(ctx, p, cfg, cc, lst, admitted, entry, wait)
	if err != nil {
		if c == nil {
			cc.ReleaseReserved() // a reservation the listener made when it prepared the session
		}
		p.own.CloseUnreleased()
	}
	return c, err
}

// bootstrapAuth resolves the session secret source of a session on p
// into cc: the exporters of p's carriers (boot) and the late exporter the
// core reads (exp, nil without one). validateUnmanaged rejects Exporter
// without boot, which the inspection cannot follow.
//
//goland:noinspection GoMaybeNil
func bootstrapAuth(p PipeIO, cfg *Config, cc *core.Config, initiator bool) (exp, boot *lateExporter, err error) {
	boot = bootExporters(p, initiator)
	mode, secure := secureFirstMode(p)
	a := &cfg.Multipath.PipeAuth
	if secure {
		if boot == nil {
			return nil, nil, fmt.Errorf("%w: a secure first pipe without an exporter", ErrInvalidConfig)
		}
		secureFirstConfig(cc, mode)
		exp = boot
		cc.Exporter = exp.value
		return exp, boot, nil
	}
	if err := a.validateUnmanaged(cc, boot != nil); err != nil {
		return nil, nil, err
	}
	if a.Exporter {
		exp = boot
		cc.Exporter = exp.value
	}
	return exp, boot, nil
}

// validateUnmanaged checks the candidate before reserving or advertising
// parameters. An authenticated Establish supplies its own secret instead.
func (a *PipeAuth) validateUnmanaged(cc *core.Config, hasExporter bool) error {
	switch {
	case a.DeferredPSK && len(a.PSK) > 0:
		return fmt.Errorf("%w: Config.Multipath.PipeAuth.DeferredPSK=true with PSK set, choose only one", ErrInvalidConfig)
	case len(a.PSK) > 0 && len(a.PSK) < 16:
		return fmt.Errorf("%w: Config.Multipath.PipeAuth.PSK is too short, use at least 16 bytes", ErrInvalidConfig)
	case cc.Local.Has&wire.HasMultipath != 0 && !a.Exporter && len(a.PSK) == 0 && !a.DeferredPSK:
		return fmt.Errorf("%w: Config.Multipath.SteadyAttachments=%d, Config.Multipath.ResumeTimeout=%v require a secret source: set Config.Multipath.PipeAuth (PSK, DeferredPSK or Exporter) or use a secure first pipe", ErrInvalidConfig, cc.SessionPolicy.Limits.SteadyAttachments, time.Duration(cc.Resume))
	case a.Exporter && !hasExporter:
		return fmt.Errorf("%w: Config.Multipath.PipeAuth.Exporter=true, use an exporter-capable carrier or disable it", ErrInvalidConfig)
	}
	return nil
}

// secureFirstConfig resolves cc for a session over a secure first pipe of
// mode. The completed Establish supplies the join secret.
func secureFirstConfig(cc *core.Config, mode RecordMode) {
	cc.SecureFirstPipe, cc.FirstPipeMode, cc.Declared = true, join.Mode(mode), true
	cc.PSK, cc.DeferredPSK = nil, false
	if cc.Local.Has&wire.HasMultipath != 0 {
		cc.Local.SecretFlags = wire.SecretExporter
	}
}

// setupCore is startCore without the close: a Conn returned with an error
// owns the close of its carrier, which may still be in progress. A
// listener reuses the writer prepared after session selection. Its
// carrier p now also replays the first record to the reader.
func setupCore(ctx context.Context, p PipeIO, cfg *Config, cc core.Config, lst *Listener, admitted, entry any, wait *attachment) (_ *Conn, err error) {
	var c *Conn
	var boot preparedPipe
	// The provisional driver stays with setup through every fallible
	// operation. Only installation of the reader transfers it to c.
	var prep *bootstrapDriver
	var internal bool
	if wait != nil {
		prep = wait.boot.driver
		if prep != nil {
			c = prep.c
			defer func() {
				if bp := wait.boot; bp.phase == bootInstalled {
					cancelled := wait.cancellation(ctx)
					o := bp.failureOutcome(err, cancelled)
					err = o.err
					if internal && cancelled == nil {
						o = closeOutcome(&closeReason{code: wire.InternalError}, err)
					}
					bp.finish(p, o, nil)
				}
			}()
		}
	}
	// Account for the bootstrap reader before fitting the advertised
	// window. A classified listener pipe carries this grant already.
	if lst != nil {
		cc.Budget = lst.budget
	}
	cc.InitBudget()
	var direct core.ReaderFlight
	defer direct.Release()
	flight := &direct
	if wait != nil && wait.classification != nil {
		flight = wait.classification
	}
	if !flight.Bootstrap(cc.Budget, receiveFlightSize(p.R)) {
		return c, ErrMemoryBudget
	}
	if prep == nil {
		c, boot, err = prepareConn(p, cfg, cc, lst == nil && cc.TransportRole == core.RoleInitiator)
		if err != nil {
			if c != nil {
				c.Abort(0, bootAbortReason(err))
			}
			return c, err
		}
	}
	var earlyServer, earlyClient bool
	var verdict EarlyClientCarrier
	if !safeLog(cfg.Hooks.Logger, "early carrier", func() {
		_, earlyServer = earlyIn(p)
		verdict, earlyClient = earlyCarrier(p, &cfg.Security.EarlyData)
	}) {
		if prep != nil {
			internal = true
			return c, errRejected
		}
		c.Abort(0, "early carrier")
		return c, errRejected
	}
	var setupErr error
	var early bool
	c.locked(func() {
		// The presenting writer and its timers can already have ended the
		// session. Registration and reader adoption must precede teardown
		// in the same lock turn, or leave setup owning the entire rollback.
		if c.closing || c.s.State() >= core.StateClosing || prep != nil && prep.pd.retiring {
			setupErr = c.errLocked()
			return
		}
		if wait != nil {
			setupErr = wait.commit(ctx, setupBootstrap)
		} else {
			setupErr = ctx.Err()
		}
		if setupErr != nil {
			return
		}
		flight.BindBootstrap(c.s)
		c.lst = lst
		c.admitted, c.bootstrapAdmission = admitted, entry
		switch {
		case lst != nil || cc.TransportRole == core.RoleResponder:
			c.dialed = EndpointPeer
		case cc.TransportRole == core.RoleInitiator:
			c.dialed = EndpointLocal
		}
		registerLaneKey(c)
		if lst != nil {
			var presented *sessionTicket
			if wait != nil && wait.boot != nil {
				presented = wait.boot.ticket
			}
			t := lst.register(c, presented, c.s.Config().Local.Locator)
			if t == nil {
				setupErr = net.ErrClosed
				return
			}
			c.setupLocked().ticket = t
		}
		if prep != nil {
			wait.boot.locatorDone() // the session holds the ticket now
		}
		if earlyServer {
			c.s.CarrierEarlyIn(cfg.Security.EarlyData.PlainQMux)
			c.earlyIn = true
		}
		if earlyClient {
			c.verdictDone = make(chan struct{})
		}
		if cc.TransportRole == core.RoleResponder && cfg.Hooks.BeforeActive != nil {
			c.holdBootstrapLocked()
		}
		if prep != nil {
			// The replay reader forwards the original carrier's TLS state.
			c.adoptBootLocked(prep.pd, p.R, flight)
			wait.boot.adopt()
			// The session judges its handshake deadline from now on.
			c.s.ArmHandshake(c.clk.now(), wait.clock.handshakeDeadline())
			if c.setup == nil || c.setup.hold == nil {
				c.s.ReleaseActive(0)
			}
		} else {
			if setupErr = c.addBootstrap(boot, wait, flight); setupErr != nil {
				c.s.EndInternal(setupErr.Error()) // no writer started
				return
			}
		}
		if cc.HoldFirstFlight {
			c.firstTimer = c.clk.source().AfterFunc(c.cfg.handshakeTimeout(), func() { c.releaseFirst(true) })
		}
		early = lst == nil && (cfg.Security.EarlyData.ReturnBeforeEstablished || cc.HoldFirstFlight || cc.EarlyCarrier)
		if early && ctx.Done() != nil {
			c.stopSetup = context.AfterFunc(ctx, func() {
				c.locked(func() {
					if c.s.State() == core.StateEstablishing {
						c.cancelSetupLocked()
					}
				})
			})
		}
	})
	if setupErr != nil {
		if prep == nil {
			closePipe(p)
			c.cancelSetup()
		}
		return c, setupErr
	}
	if earlyClient {
		c.watchEarly(p, verdict)
	}
	if early {
		return c, nil
	}
	var stop <-chan struct{}
	if lst != nil {
		stop = lst.drain
	}
	if err := c.waitEstablished(ctx, stop); err != nil {
		err = c.endBootstrap(lst, err)
		return c, err
	}
	return c, nil
}

// prepareConn makes the session a carrier p starts, up to its first I/O:
// its secret source, its reservations, its core and shaper, and the
// properties of p. A non-nil connection owns the receive reservation
// even on error. The caller must then abort it or finish a carried close.
func prepareConn(p PipeIO, cfg *Config, cc core.Config, initiator bool) (*Conn, preparedPipe, error) {
	exp, boot, err := bootstrapAuth(p, cfg, &cc, initiator)
	if err != nil {
		return nil, preparedPipe{}, err
	}
	c, err := newBootConn(cfg, cc)
	if err != nil {
		return nil, preparedPipe{}, err
	}
	c.exp, c.boot = exp, boot
	a, err := c.bindBoot(p)
	return c, a, err
}

// newBootConn creates the session of cc, with its receive reservation.
func newBootConn(cfg *Config, cc core.Config) (*Conn, error) {
	clk := newClock(cfg.Runtime.ClockDomain)
	cc.DatagramOptions = clk.datagramOptions(cfg.Datagram.Defaults)
	if _, err := cc.DatagramOptions.ResolveDeadline(clk.now()); err != nil {
		return nil, apiErr(err)
	}
	cc.InitBudget()
	if err := cc.ReserveReceive(); err != nil {
		return nil, err
	}
	return newConn(cfg, cc, clk), nil
}

// bindBoot samples the properties of the bootstrap carrier p. On an error
// the caller owns c and either aborts it or sends a carried close.
func (c *Conn) bindBoot(p PipeIO) (preparedPipe, error) {
	if protocols := p.protocols(); protocols.protocol != "" || protocols.writeTLS != nil || protocols.readTLS != nil {
		c.bootProtocols = &protocols
	}
	a, err := c.preparePipe(0, p, p, singleLowWater)
	if err != nil {
		return a, err
	}
	if !c.s.CanAcquireCarriers(a.pd.physical) {
		return a, ErrCarrierCapacity
	}
	return a, nil
}

// bootAbortReason is the abort reason of a bindBoot error.
func bootAbortReason(err error) string {
	if errors.Is(err, ErrCarrierCapacity) {
		return "carrier capacity"
	}
	return "carrier properties"
}

// lateExporter is the exporter value of PipeAuth.Exporter,
// read late: by the bootstrap pipe's reader, outside the session
// lock, before it delivers the first bytes of the carrier, which carry the
// peer's parameters (the core asks for the value while it processes them).
// The reader reads nothing before the carrier's handshake is complete
// (awaitCarrierHandshake), so the exporter answers by then. For a split
// bootstrap whose halves are two connections the value is the uplink's
// exporter followed by the downlink's.
type lateExporter struct {
	up, down adapter.KeyingMaterialExporter // either may be nil
	err      error
	b        []byte
	once     sync.Once
	loaded   atomic.Bool
}

// bootExporters finds the exporters of p's halves (Exporter's rule per
// half); nil when neither has one.
func bootExporters(p PipeIO, initiator bool) *lateExporter {
	up, down := any(p.W), any(p.R) // the initiator writes on the uplink
	if !initiator {
		up, down = p.R, p.W
	}
	e := &lateExporter{}
	e.up, _ = exporterOf(up)
	if !carrierio.SameHalf(unprefixed(down), unprefixed(up)) { // the halves of one carrier: one exporter
		e.down, _ = exporterOf(down)
	}
	if e.up == nil && e.down == nil {
		return nil
	}
	return e
}

// export reads the exporters: the one value of a carrier, or for a split
// bootstrap whose halves are two connections the uplink's value followed
// by the downlink's.
func (e *lateExporter) export(label string, ctxData []byte, length int) ([]byte, error) {
	u, err := readExporter(e.up, label, ctxData, length)
	if err != nil {
		return nil, err
	}
	d, err := readExporter(e.down, label, ctxData, length)
	if err != nil {
		return nil, err
	}
	switch {
	case u != nil && d != nil && !bytes.Equal(u, d):
		return append(u, d...), nil
	case u != nil:
		return u, nil
	}
	return d, nil
}

func readExporter(x adapter.KeyingMaterialExporter, label string, ctxData []byte, length int) ([]byte, error) {
	if x == nil {
		return nil, nil
	}
	return x.ExportKeyingMaterial(label, ctxData, length)
}

// load reads the exporter once; it calls the carrier, so never under the
// session lock.
func (e *lateExporter) load() {
	e.once.Do(func() {
		e.b, e.err = e.export(wire.ExporterSession, nil, 32)
		e.loaded.Store(true)
	})
}

// value is the core's Exporter: the value load read.
func (e *lateExporter) value() ([]byte, error) {
	if !e.loaded.Load() {
		return nil, errors.New("not read before the peer's parameters")
	}
	return e.b, e.err
}

// DialOptions controls carrier preparation before ownership passes to the caller.
type DialOptions struct {
	Credential CarrierCredential
}

func carrierIOError(err error) error {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, net.ErrClosed) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrCarrierIO, err)
}

// Dial opens a network carrier. Pass the result to Start or AddPipe.
func Dial(ctx context.Context, network, addr string, opts DialOptions) (PipeIO, error) {
	nc, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err != nil {
		return PipeIO{}, carrierIOError(err)
	}
	return finishDial(ctx, nc, opts)
}

// DialTLS completes TLS and presents the credential on the negotiated connection.
func DialTLS(ctx context.Context, network, addr string, tlsConf *tls.Config, opts DialOptions) (PipeIO, error) {
	raw, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err != nil {
		return PipeIO{}, carrierIOError(err)
	}
	//goland:noinspection GoResourceLeak // ClientTLS closes raw on failure; the returned PipeIO owns nc on success
	nc, err := carrierio.ClientTLS(ctx, raw, addr, tlsConf)
	if err != nil {
		return PipeIO{}, fmt.Errorf("%w: %w", ErrHandshakeFailed, err)
	}
	return finishDial(ctx, nc, opts)
}

func finishDial(ctx context.Context, nc net.Conn, opts DialOptions) (PipeIO, error) {
	p := NetPipe(nc)
	if err := PresentPipe(ctx, p, opts.Credential); err != nil {
		_ = nc.Close()
		return PipeIO{}, err
	}
	return p, nil
}

func newConn(cfg *Config, cc core.Config, clk clock) *Conn {
	c := &Conn{cfg: compileDriverConfig(cfg, time.Duration(cc.HandshakeTimeout), time.Duration(cc.JoinTimeout)), clk: clk,
		coreTimerAt: core.Never, timerAt: core.Never}
	c.ctx, c.cancel = context.WithCancelCause(context.Background())
	c.done = c.ctx.Done()
	c.authorizeJoin = cfg.Multipath.AuthorizeJoin
	c.receiveScheduler = cfg.Scheduling.ReceiveScheduler
	c.id = nextSessionID()

	cc.ClockOrigin = c.clk.base
	if cfg.Shaping.Shaper != nil {
		c.handshakeShaper = cfg.Shaping.Shaper.Handshake
		cc.ShapeFactory = c.coreFactory(cfg.Shaping.Shaper.Factory)
	}
	c.s = core.New(cc, c.clk.now())
	c.chInMax = c.s.Config().DgramRecvQ
	c.hk = newHooks(c, nil)
	if cfg.Hooks.Tracer != nil {
		c.events.fresh = []Event{}
	}
	return c
}

func (c *Conn) waitEstablished(ctx context.Context, stop <-chan struct{}) error {
	for {
		var pending <-chan struct{}
		var err *core.SessionError
		c.locked(func() { pending, err = c.s.WaitEstablished(), c.s.Err() })
		if pending == nil {
			if err != nil {
				return sessionErr(err)
			}
			return nil
		}
		select {
		case <-pending:
		case <-stop:
			return net.ErrClosed
		case <-ctx.Done():
			return ctx.Err()
		case <-c.done:
		}
	}
}

// Context is canceled when the session ends; context.Cause returns its
// error. It does not inherit the context passed to Start,
// which bounds establishment only.
func (c *Conn) Context() context.Context {
	if !c.ok() {
		return closedContext
	}
	return c.ctx
}

// ID is the session's identity within the process, as a Tracer is given
// it.
func (c *Conn) ID() SessionID {
	if !c.ok() {
		return 0
	}
	return c.id
}

// errLocked is the session's error, or net.ErrClosed (under the lock).
func (c *Conn) errLocked() error {
	if c.err != nil {
		return c.err
	}
	if e := c.s.Err(); e != nil {
		return sessionErr(e)
	}
	return net.ErrClosed
}

// closedErr returns the terminal error (call after done is closed).
func (c *Conn) closedErr() (err error) {
	c.peek(func() {
		switch e := c.s.Err(); {
		case c.err != nil:
			err = c.err
		case e != nil:
			err = sessionErr(e)
		default:
			err = net.ErrClosed
		}
	})
	return err
}

// closeLimit bounds the whole of Close: the flush and the hand-off of
// CONNECTION_CLOSE to the carriers. The flush ends at closeFlushLimit, so
// that a carrier that takes data, when the data waits for credit, still
// gets CONNECTION_CLOSE within the bound.
const (
	closeLimit      = time.Duration(core.CloseLimit)
	closeFlushLimit = closeLimit * 9 / 10
)

// Close is CloseWithError(0, ""): the graceful close without error. It
// always returns nil, and makes Conn an io.Closer.
func (c *Conn) Close() error {
	return c.closeSession(0, "")
}

// CloseWithError closes the session gracefully with an application error
// code and reason, which the peer sees as ApplicationError (code 0 and an
// empty reason is the close without error; a reason over 1024 bytes is cut at a
// UTF-8 character boundary). The data the streams have
// written and not yet sent is sent first, as far as flow control and the
// carriers allow; then CONNECTION_CLOSE is handed to the carrier of every
// usable outbound pipe, after which each pipe's write side is shut down
// gracefully and its inbound side read until the peer ends it or the
// linger timeout passes. Streams still open fail with the session's error;
// they are not waited for (Shutdown waits for them). CloseWithError returns
// once CONNECTION_CLOSE has been handed to every such carrier (written to
// it; for a socket, taken into the kernel's send buffer), at once when no
// pipe can carry it, and at the latest one second after the call, flushing
// included: what has not been handed over by then is discarded and the
// carriers that did not take CONNECTION_CLOSE are closed. The half-close
// and the linger go on in the background, so a process may exit as soon as
// it returns; Wait and Done wait for them, and so for the peer to have read
// the close.
//
// CloseWithError (and Close) and Abort are idempotent: the first call of
// either decides the code, the reason and what is sent, and a later call
// returns no later than the first and sends nothing more, except that an
// Abort while CloseWithError is still flushing discards what remains
// unsent and ends the flush at once, still with the close's code and
// reason. Either returns at once on an ended session. CloseWithError
// always returns nil.
func (c *Conn) CloseWithError(code ApplicationErrorCode, reason string) error {
	return c.closeSession(code, reason)
}
func (c *Conn) closeSession(code ApplicationErrorCode, reason string) error {
	if !c.ok() {
		return net.ErrClosed
	}
	var ending <-chan struct{}
	var sig *core.Signal
	c.locked(func() {
		// Once an ending is committed, later calls wait for that close.
		if c.ending != nil || c.closing || c.aborted {
			ending = c.ending
			return
		}
		c.ending = make(chan struct{})
		reason = wire.TruncateReason(reason)
		c.closeCode, c.closeMsg = code, reason
		c.s.WakeAcceptWaiters(true)
		c.s.WakeAcceptWaiters(false)
		sig = core.NewSignal()
		c.closeSig = sig
	})
	if sig == nil {
		if ending != nil {
			select {
			case <-ending:
			case <-c.done:
			}
		}
		return nil
	}
	defer func() {
		c.locked(func() { c.closeSig = nil })
		close(c.ending)
	}()
	c.closeFlush(sig, code, reason)
	return nil
}

// closeFlush is CloseWithError after its start: the flush, CONNECTION_CLOSE
// and the hand-off, within closeLimit.
func (c *Conn) closeFlush(sig *core.Signal, code ApplicationErrorCode, msg string) {
	start := time.Now()
	t := time.NewTimer(closeFlushLimit) // real time: a bound on carrier IO
	defer t.Stop()
	// The flush: until nothing written can be sent now, data that waits
	// for credit included. The checks peek: an unlock would wake sig
	// itself.
	for flushed := false; !flushed; {
		var flushing bool
		c.peek(func() { flushing = !c.aborted && c.s.Flushable() })
		if !flushing {
			break
		}
		select {
		case <-sig.C:
		case <-c.done:
			return
		case <-t.C:
			flushed = true // given up: the rest is discarded
		}
	}
	c.locked(func() {
		now := c.clk.now()
		c.s.SetNow(now)
		c.s.Close(uint64(code), []byte(msg)) // nothing when an Abort closed it first
		// A wait for lanes ends while the hand-off still has its share
		// of closeLimit.
		c.s.LimitLaneWait(now.Add(core.Duration(max(0, closeFlushLimit-time.Since(start)))))
	})
	// The hand-off: until every carrier took CONNECTION_CLOSE, within what
	// remains of closeLimit.
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(closeLimit - time.Since(start))
	for expired := false; !expired; {
		var done bool
		c.peek(func() { done = c.handedOffLocked() })
		if done {
			return
		}
		select {
		case <-sig.C:
		case <-c.done:
			return
		case <-t.C:
			expired = true
		}
	}
	c.locked(func() {
		c.s.SetNow(c.clk.now())
		if !c.handedOffLocked() {
			c.s.EndClose()
		}
	})
}

// handedOffLocked reports whether CONNECTION_CLOSE has been handed to
// every carrier that can take it and their half-close requested.
func (c *Conn) handedOffLocked() bool {
	if !c.s.CloseHandedOff() {
		return false
	}
	for _, pd := range c.pipes.all {
		if pd.shutReq && !pd.hc.wDone.Load() {
			return false
		}
	}
	return true
}

// cancelSetup ends an unpublished session through its driver, which
// serializes transport NO_ERROR behind any submitted parameters.
func (c *Conn) cancelSetup() { c.locked(c.cancelSetupLocked) }

func (c *Conn) cancelSetupLocked() {
	c.s.SetNow(c.clk.now())
	c.s.CancelSetup()
	c.endFirstRTTLocked()
}

func (c *Conn) detachSetupLocked() {
	if c.stopSetup != nil {
		c.stopSetup()
		c.stopSetup = nil
	}
}

// Abort ends the session at once with an application error: it sends
// CONNECTION_CLOSE with code and reason on each usable outbound pipe whose
// carrier takes it, discards the data not yet sent, fails the open streams
// with the session's error and returns without waiting for any carrier.
// The carriers are then shut down gracefully in the background, as
// CloseWithError does after its hand-off. Code 0 is allowed and differs
// from Close only in what is drained. An Abort after CloseWithError or
// Abort sends nothing more, except that one while CloseWithError is still
// flushing ends the flush, sending the close's code and reason.
func (c *Conn) Abort(code ApplicationErrorCode, reason string) {
	if !c.ok() {
		return
	}
	c.locked(func() {
		if c.ending != nil {
			code, reason = c.closeCode, c.closeMsg // the first call decides
		}
		if c.s.State() == core.StateClosed {
			return
		}
		c.aborted = true
		c.s.SetNow(c.clk.now())
		c.s.Close(uint64(code), []byte(reason))
		c.endFirstRTTLocked()
	})
}

// Shutdown closes gracefully: it sends GOAWAY when the session negotiated
// it, so that the peer opens no new stream, waits until the open streams
// have ended, then closes with code and msg. When ctx ends first
// it falls back to the graceful close of Close, with code and msg, and
// returns ctx's error: streams were still open and their output may be
// lost. Check for context.DeadlineExceeded or context.Canceled there.
// A peer close with code zero also succeeds when all
// local sends and finishes reached the carrier. A peer error or session
// failure is preserved. Abandoned or unconfirmed output additionally
// matches ErrDrainIncomplete. The usual call is
//
//	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
//	defer cancel()
//	err := conn.Shutdown(ctx, 0, "")
func (c *Conn) Shutdown(ctx context.Context, code ApplicationErrorCode, msg string) error {
	if !c.ok() {
		return net.ErrClosed
	}
	c.locked(func() {
		c.s.SetNow(c.clk.now())
		c.s.Shutdown(uint64(code), []byte(msg))
	})
	select {
	case <-c.done:
		if err := ctx.Err(); err != nil {
			return err
		}
		return lockedError(c, func() error {
			if c.s.DrainOutcome() != core.DrainHandedOff {
				return errors.Join(ErrDrainIncomplete, c.err, c.s.DrainCause())
			}
			if c.s.CleanClose() {
				return nil
			}
			return c.err
		})
	case <-ctx.Done():
		_ = c.closeSession(code, msg)
		return ctx.Err()
	}
}

// Wait returns the session's error after the session closes, its tracked
// workers exit, and each pipe's inbound side ends or the linger timeout
// expires. After CloseWithError, a return before the linger timeout confirms
// that the peer read CONNECTION_CLOSE. Done is the selectable form of Wait.
//
// Host hooks (Tracer, Pick, AllowConnectionWindowIncrease) and callbacks
// registered with HandleStreams, HandleUniStreams, or HandleEvents may call
// Wait. These callbacks may still be running or start after Wait returns.
func (c *Conn) Wait() error {
	if !c.ok() {
		return net.ErrClosed
	}
	<-c.side.finished()
	return c.closedErr()
}

// goSide runs f on a goroutine of the session that Wait waits for (side),
// labelled from lctx. Once the session's end is published (done) it
// returns false and the caller undoes what it prepared for f. Stream and
// event callbacks run outside side and may outlive Wait.
func (c *Conn) goSide(lctx context.Context, name string, f func()) bool {
	if !c.side.tryAdd() {
		return false
	}
	labels.Go(lctx, name, func() {
		defer c.side.done()
		f()
	})
	return true
}

// Done returns a channel that is closed when Wait would return; Wait then
// returns the session's error at once. A select on it bounds the wait with
// a timer or a context, "the close delivered or given up after d":
//
//	_ = conn.CloseWithError(code, "replaced")
//	select {
//	case <-conn.Done():
//	case <-ctx.Done(): // the linger goes on and ends the carriers
//	}
//
// A wait given up this way changes nothing in the session.
func (c *Conn) Done() <-chan struct{} {
	if !c.ok() {
		return closedDone
	}
	return c.side.finished()
}

// closedDone and closedContext stand for a nil session, stream or pipe:
// it is already over.
var (
	closedDone    = func() chan struct{} { ch := make(chan struct{}); close(ch); return ch }()
	closedContext = func() context.Context {
		ctx, cancel := context.WithCancelCause(context.Background())
		cancel(net.ErrClosed)
		return ctx
	}()
)

// Ping sends a QX_PING request (or joins the outstanding one) and returns
// the measured round-trip time.
func (view Observation) Ping(ctx context.Context) (time.Duration, error) {
	c := view.c
	if !c.ok() {
		return 0, net.ErrClosed
	}
	sig := core.NewSignal()
	var ticket uint64
	var err error
	c.locked(func() {
		c.s.SetNow(c.clk.now())
		ticket, err = c.s.Ping(sig)
	})
	if err != nil {
		return 0, apiErr(err)
	}
	defer func() {
		c.locked(func() {
			c.s.CancelPingWait(sig)
		})
	}()
	for {
		var done bool
		var rtt core.Duration
		var err error
		c.locked(func() {
			done, rtt, err = c.s.PingDone(ticket)
			if !done && err == nil {
				c.s.CancelPingWait(sig)
				sig.Drain()
				_, err = c.s.Ping(sig)
			}
		})
		if done {
			return time.Duration(rtt), nil
		}
		if err != nil {
			return 0, apiErr(err)
		}
		select {
		case <-sig.C:
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-c.done:
		}
	}
}

// QMuxVersion is the QMux version zmux implements, the one SessionInfo
// reports.
const QMuxVersion = "draft-02"

// SessionInfo reports the negotiation results.
type SessionInfo struct {
	// TLS is the state of the TLS (or QUIC) handshake this process ran for
	// the bootstrap carrier (TerminatedTLS); nil where TLS ended outside
	// the process or the carrier has none.
	TLS *tls.ConnectionState
	// PeerGoAway holds the watermarks of the GOAWAY frames received (the
	// minimum per stream type) and the latest error code; nil while none
	// was received. EventGoAwayReceived reports each one.
	PeerGoAway *GoAway
	// QMuxVersion is the QMux version in use (QMuxVersion, the only one).
	QMuxVersion string
	// ApplicationProtocol is the application protocol the bootstrap carrier
	// negotiated: PipeIO.Protocol (a WebSocket subprotocol, for example),
	// else, for a raw TLS or QUIC carrier, the ALPN of the handshake this
	// process ran for it; empty when neither gives one.
	ApplicationProtocol string
	SupportsDatagrams   struct{ Local, Remote bool }
	SupportsResetAt     struct{ Local, Remote bool }
	Role                Role
	Established         bool
	// IdleTimeout is the effective idle timeout: the smaller of the two
	// ends' max_idle_timeout, this end's own before the peer's is known,
	// 0 when neither end has one.
	IdleTimeout time.Duration
	// Suspended: the session has no pipe and waits for one (resume).
	Suspended          bool
	Multipath          bool
	PipeAck            bool
	Resume             bool
	JoinSecurityAbsent bool
	// JoinPending: there are no join keys yet, because Conn.Security().SetJoinSecret has not
	// supplied the deferred PSK or an Unmanaged first pipe was not declared end to end.
	JoinPending bool
	// WeakestRecordMode is the mode of the session's weakest pipe.
	WeakestRecordMode RecordMode
	PeerIsZmux        bool
}

// GoAway are the watermarks of a received GOAWAY:
// streams the receiver initiated with an index at or above MaxBidi
// (bidirectional) or MaxUni (unidirectional) were not and will not be
// processed by the peer, and fail with a retryable error.
type GoAway struct {
	MaxBidi, MaxUni uint64
	// ErrorCode is the GOAWAY's application error code.
	ErrorCode ApplicationErrorCode
}

// SetJoinSecret supplies the PSK of PipeAuth.DeferredPSK, at least 16 bytes, once: the
// join keys are derived from it (together with the exporter when both are configured)
// and the held joins of the peer go on. It fails with ErrInvalidConfig without
// DeferredPSK or with a shorter PSK, ErrNotNegotiated after an establishment without
// multipath, ErrJoinSecretSet when already supplied, and with the session's error
// once it is closed.
func (view Security) SetJoinSecret(psk []byte) error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	if len(psk) < 16 {
		return fmt.Errorf("%w: join secret shorter than 16 bytes", ErrInvalidConfig)
	}
	return lockedError(c, func() error {
		if !c.s.Config().DeferredPSK {
			return fmt.Errorf("%w: SetJoinSecret without PipeAuth.DeferredPSK", ErrInvalidConfig)
		}
		if c.closing {
			return c.errLocked()
		}
		return apiErr(c.s.SetJoinSecret(psk))
	})
}

// ExportKeyingMaterial exports keying material (RFC 5705, RFC 8446
// exporters) from the innermost end-to-end handshake of the bootstrap
// carrier, the source Exporter finds (the carrier's own exporter, a
// transform's, or the TLS handshake this process runs). For a split
// bootstrap whose halves are two connections the result is the uplink's
// value followed by the downlink's, 2*length bytes, as for
// PipeAuth.Exporter. It fails with ErrNoExporter when the carrier has
// none, ErrInvalidConfig for a label of zmux's own ("EXPORTER-zmux-"),
// which keys the joins, and with the carrier's error while its handshake
// is incomplete. Both ends obtain the same value. A value that binds a channel to
// the session takes at least 32 bytes and a label of its own: shorter ones can
// collide and identify nothing.
func (view Security) ExportKeyingMaterial(label string, ctxData []byte, length int) ([]byte, error) {
	c := view.c
	if !c.ok() {
		return nil, net.ErrClosed
	}
	if strings.HasPrefix(label, "EXPORTER-zmux-") {
		return nil, fmt.Errorf("%w: exporter label %q is reserved", ErrInvalidConfig, label)
	}
	if length < 0 {
		return nil, fmt.Errorf("%w: exporter length %d is negative", ErrInvalidConfig, length)
	}
	if c.boot == nil {
		return nil, ErrNoExporter
	}
	return c.boot.export(label, ctxData, length)
}

// SessionBinding returns a 32-byte value that identifies this session,
// the same at both ends: HKDF-Extract (SHA-256) of the two Session
// Nonces under a fixed label. An application
// includes it in an authentication transcript to bind that
// authentication to this session. It is public, not a secret. It is nil
// before establishment and when multipath is not in use, whose parameter
// carries the nonces (Info().Multipath).
func (view Security) SessionBinding() []byte {
	c := view.c
	if !c.ok() {
		return nil
	}
	return lockedValue(c, func() []byte {
		return c.s.SessionBinding()
	})
}

// Info returns the negotiation results.
func (c *Conn) Info() SessionInfo {
	var st SessionInfo
	if !c.ok() {
		return st
	}
	st.QMuxVersion = QMuxVersion
	// The carrier's state is read outside the session lock.
	if boot := c.bootProtocols; boot != nil {
		if ts, ok := boot.tlsState(); ok {
			st.TLS = &ts
			if k := boot.kind; k == 0 || k == CarrierRaw || k == CarrierQUIC {
				// Over HTTP the ALPN names the HTTP version.
				st.ApplicationProtocol = ts.NegotiatedProtocol
			}
		}
		if boot.protocol != "" {
			st.ApplicationProtocol = boot.protocol
		}
	}
	return lockedValue(c, func() SessionInfo {
		st.Established = c.s.Established()
		st.IdleTimeout = time.Duration(c.s.IdleTimeout())
		role := c.s.Config().Role
		if st.Established {
			role, _ = c.s.Role()
		}
		switch role {
		case core.RoleInitiator:
			st.Role = RoleClient
		case core.RoleResponder:
			st.Role = RoleServer
		case core.RoleAuto:
			st.Role = RoleAuto
		}
		st.Suspended = c.s.State() == core.StateSuspended
		f := c.s.Features()
		st.Multipath, st.PipeAck, st.Resume, st.JoinSecurityAbsent = f.Multipath, f.PipeAck, f.Resume, f.JoinSecurityUnavailable
		st.JoinPending = c.s.JoinPendingNow()
		if m, unmanaged := c.s.WeakestMode(); unmanaged {
			st.WeakestRecordMode = RecordUnmanaged
		} else {
			st.WeakestRecordMode = RecordMode(m)
		}
		l := c.s.LocalParams()
		st.SupportsDatagrams.Local = l.Has&wire.HasDatagram != 0
		st.SupportsResetAt.Local = l.Has&wire.HasResetAt != 0
		if !st.Established {
			return st
		}
		if p, ok := c.s.PeerParams(); ok {
			st.SupportsDatagrams.Remote = p.Has&wire.HasDatagram != 0 && p.MaxDatagramFrameSize > 0
			st.SupportsResetAt.Remote = p.Has&wire.HasResetAt != 0
			st.PeerIsZmux = p.IsZmux()
		}
		if g, ok := c.s.PeerGoAway(); ok {
			st.PeerGoAway = &GoAway{MaxBidi: g.MaxBidi, MaxUni: g.MaxUni, ErrorCode: ApplicationErrorCode(g.Code)}
		}
		return st
	})
}

// SessionStats is a snapshot of a session's statistics.
// Each field holds a value it had during the call; relations between
// counts (a subset, a sum) hold for their final values, not in every
// snapshot. Counts only increase, from 0 when the session was made;
// the fields marked gauge are current values. A duration or RTT that is
// absent (before the first sample) is 0.
type SessionStats struct {
	// DrainOutcome records the final local handoff verdict.
	DrainOutcome                                     DrainOutcome
	Memory                                           SessionMemory
	PacketResourceRefusals, DatagramsDroppedResource uint64

	// BytesSent and BytesReceived count every byte of the records passed
	// to and received from the carriers (framing, frames of every kind,
	// copies and acknowledgements included), not what a carrier adds.
	BytesSent, BytesReceived     uint64
	RecordsSent, RecordsReceived uint64

	// The application bytes: stream payload the application
	// wrote and read, and datagram payload handed to a carrier and
	// returned to the application.
	BytesWritten, BytesRead                  uint64
	DatagramBytesSent, DatagramBytesReceived uint64

	// StreamsOpenedLocal counts a local stream when its first frame is
	// emitted or it is pinned, StreamsOpenedRemote a peer stream when it is
	// first seen.
	StreamsOpenedLocal, StreamsOpenedRemote uint64
	StreamsActive                           uint64 // gauge: streams the session holds
	StreamCreditWaits                       uint64 // opens that waited for stream-count credit

	// DatagramsSent counts session and stream datagrams handed to a
	// carrier, DatagramsReceived those received and queued for the
	// application; the Channel counts are those of them on a carrier
	// datagram channel (adapter.DatagramChannel).
	DatagramsSent, DatagramsReceived               uint64
	DatagramsSentChannel, DatagramsReceivedChannel uint64
	// DatagramsDroppedSend counts every datagram dropped on the send side,
	// DatagramSendDrops those of them by reason; DatagramsDroppedRecv
	// received ones dropped (a full queue, an unknown or closed stream, the
	// byte limit), DatagramsDroppedLimit received ones the receive limiter
	// dropped.
	DatagramsDroppedSend, DatagramsDroppedRecv, DatagramsDroppedLimit uint64
	DatagramSendDrops, DatagramReceiveDrops                           DatagramDrops
	DatagramDuplicatesDropped, DatagramStaleDropped                   uint64
	DatagramCopiesSent, DatagramCopyBytes                             uint64
	// DatagramCopyBudgetDropped, DatagramCopyPathDropped and
	// DatagramCopyIndependenceDropped count requested extra copies not
	// dispatched, one each, by the first reason: the copy budget or
	// Datagram.SendBytes; no eligible pipe (size, deadline, writability);
	// no pipe independent of the original's (fate evidence).
	DatagramCopyBudgetDropped, DatagramCopyPathDropped uint64
	DatagramCopyIndependenceDropped                    uint64
	// CapsulesSent counts the PacketStream capsules committed to their
	// streams, CapsuleBytesSent their payload bytes, CapsulesDroppedSend
	// those dropped before, by reason. A capsule drop is never in
	// DatagramsDroppedSend.
	CapsulesSent, CapsuleBytesSent uint64
	CapsulesDroppedSend            CapsuleDrops

	// LogLinesDropped counts the warnings not delivered to Config.Hooks.Logger
	// because the session's queue of 256 lines was full (the Logger blocked
	// or slow); it is not configurable.
	LogLinesDropped uint64

	NoEffectBudget uint64 // gauge: tokens of the no-effect budget

	// The RTT of pipe 0 outside multipath, of the primary pipe in a
	// multipath session; MeanDeviation is 0 where the source measures no
	// variation.
	SmoothedRTT, MinRTT, LatestRTT, MeanDeviation time.Duration
	HasRTT                                        bool // the protocol completed an RTT measurement on that pipe
	// Carrier is the selected bootstrap carrier kind, the
	// latest after a switch; 0 for a session not dialed in a mode. The
	// chosen candidate's Variant is its pipe's PipeStats.Variant.
	Carrier CarrierKind

	// BytesReinjected counts stream bytes sent again after a pipe failed
	// or became suspect, or opportunistically; BytesOpportunistic those
	// of them sent opportunistically.
	BytesReinjected, BytesOpportunistic uint64
	Penalties                           uint64 // pipes penalized for slowing down
	Reinjections                        uint64 // reinjection episodes
	BytesRedundant                      uint64 // stream bytes sent as redundant copies
	BytesDuplicateReceived              uint64 // stream bytes received again (multipath)
	// Stream gap counters and total completed wait, enabled by Tracer.StreamEvents.
	StreamGapsStarted, StreamGapsFilled uint64
	StreamGapWait                       time.Duration

	SendBuffered uint64 // gauge: written stream bytes not yet sent
	RecvBuffered uint64 // gauge: received stream bytes not yet read
	Retained     uint64 // gauge: sent stream bytes not yet acknowledged (multipath)

	PipesActive      uint64 // gauge: ACTIVE outbound pipes
	PipesAdded       uint64 // attachments, the bootstrap pair included
	PipeFailures     uint64
	JoinAuthFailures uint64 // Hellos that did not verify
	JoinReplays      uint64 // joins closed as replays or too late
	// HeldArrivals counts frames other than PIPE_PING, PIPE_ACK, PADDING,
	// CONNECTION_CLOSE and the attachment's own PIPE_STATUS and
	// PIPE_ABANDON that arrived on a held attachment (sent before the hold
	// took effect at the peer): diagnostic only, they are processed.
	HeldArrivals uint64
	// QualityDeliveryDiscarded counts PIPE_QUALITY entries beyond the cumulative
	// delivery bound and frames ignored for a forbidden position.
	QualityDeliveryDiscarded uint64
	// JoinPending counts peer joins held for the join keys (not join auth failures).
	JoinPending uint64
	// JoinFailures is a gauge of own consecutive failed joins, reset by a Proven join.
	JoinFailures uint64
	// JoinBatchDropped counts first batch frames dropped without closing the session.
	JoinBatchDropped uint64
	JoinRefusals     uint64 // own joins refused with ZMUX_PIPE_RESOURCE_LIMIT, or answered with ZMUX_RESUME_FAILED
	Suspensions      uint64
	SuspendedTime    time.Duration // the current suspension included

	SchedulerAnswers   uint64 // custom scheduler answers that named a pipe and were applied; Wait is not counted
	SchedulerFallbacks uint64 // answers replaced by the affinity choice
	// FirstFlightTimeouts is 1 when EarlyData.HoldFirstFlight was released
	// by Config.Timeouts.HandshakeTimeout rather than ReleaseFirstFlight.
	FirstFlightTimeouts uint64
}

// Stats returns a snapshot of the session's statistics.
func (c *Conn) Stats() SessionStats {
	if !c.ok() {
		return SessionStats{}
	}
	return lockedValue(c, func() SessionStats {
		c.s.SetNow(c.clk.now()) // SuspendedTime is current
		s, g := c.s.SessionStats(), c.s.Gauges()
		return SessionStats{DrainOutcome: DrainOutcome(c.s.DrainOutcome()), Carrier: c.carrier,
			Memory: SessionMemory(c.s.Memory()), PacketResourceRefusals: s.PacketResourceRefusals, DatagramsDroppedResource: s.DatagramsDroppedResource,
			BytesSent: s.BytesSent, BytesReceived: s.BytesReceived, RecordsSent: s.RecordsSent,
			QualityDeliveryDiscarded: s.QualityDeliveryDiscarded,
			RecordsReceived:          s.RecordsReceived, BytesWritten: s.AppBytesWritten, BytesRead: s.AppBytesRead,
			DatagramBytesSent: s.DatagramBytesSent, DatagramBytesReceived: s.DatagramBytesReceived,
			StreamsOpenedLocal: s.StreamsOpenedLocal, StreamsOpenedRemote: s.StreamsOpenedRemote,
			StreamsActive: g.StreamsActive, StreamCreditWaits: s.StreamCreditWaits,
			DatagramsSent: s.DatagramsSent, DatagramsReceived: s.DatagramsReceived,
			DatagramsSentChannel: s.DatagramsSentChannel, DatagramsReceivedChannel: s.DatagramsReceivedChannel,
			DatagramsDroppedSend: s.DatagramsDroppedSend, DatagramsDroppedRecv: s.DatagramsDroppedRecv,
			DatagramDuplicatesDropped: s.DatagramDuplicatesDropped, DatagramStaleDropped: s.DatagramStaleDropped,
			DatagramSendDrops: DatagramDrops(s.DatagramSendDrops), DatagramReceiveDrops: DatagramDrops(s.DatagramReceiveDrops),
			DatagramCopiesSent: s.DatagramCopiesSent, DatagramCopyBytes: s.DatagramCopyBytes,
			DatagramCopyBudgetDropped: s.DatagramCopyBudgetDropped, DatagramCopyPathDropped: s.DatagramCopyPathDropped,
			DatagramCopyIndependenceDropped: s.DatagramCopyIndependenceDropped,
			DatagramsDroppedLimit:           s.DatagramsDroppedLimit, NoEffectBudget: c.s.BudgetTokens(),
			CapsulesSent: s.CapsulesSent, CapsuleBytesSent: s.CapsuleBytesSent, CapsulesDroppedSend: CapsuleDrops(s.CapsulesDroppedSend),
			SmoothedRTT: time.Duration(g.SmoothedRTT), MinRTT: time.Duration(g.MinRTT),
			LatestRTT: time.Duration(g.LatestRTT), MeanDeviation: time.Duration(g.MeanDeviation), HasRTT: g.HasRTT,
			BytesReinjected: s.BytesReinjected, BytesOpportunistic: s.BytesOpportunistic, Penalties: s.Penalties,
			Reinjections: s.Reinjections, BytesRedundant: s.BytesRedundant, BytesDuplicateReceived: s.BytesDuplicateReceived,
			StreamGapsStarted: s.StreamGapsStarted, StreamGapsFilled: s.StreamGapsFilled,
			StreamGapWait: time.Duration(s.StreamGapWait),
			SendBuffered:  g.SendBuffered, RecvBuffered: g.RecvBuffered, Retained: g.Retained,
			PipesActive: g.PipesActive, PipesAdded: s.PipesAdded, PipeFailures: s.PipeFailures,
			JoinAuthFailures: s.JoinAuthFailures, JoinReplays: s.JoinReplays, HeldArrivals: s.HeldArrivals, JoinPending: s.JoinPending, JoinFailures: c.s.JoinFailures(), JoinBatchDropped: s.JoinBatchDropped, JoinRefusals: s.JoinRefusals,
			Suspensions: s.Suspensions, SuspendedTime: time.Duration(s.SuspendedTime),
			SchedulerAnswers: s.SchedulerAnswers, SchedulerFallbacks: s.SchedulerFallbacks,
			FirstFlightTimeouts: c.firstTimeouts, LogLinesDropped: c.hk.logLinesDropped()}
	})
}

// ReleaseFirstFlight ends EarlyData.HoldFirstFlight: everything queued so
// far is built into records and written to the bootstrap carrier in one
// write (one Write or WriteBuffers on a byte stream, one WriteMessages
// where the half is a adapter.MessageBatchWriter), as far as one batch holds it.
// Calls after the first, and on a session without HoldFirstFlight, do
// nothing. It never blocks.
func (view Security) ReleaseFirstFlight() {
	c := view.c
	if !c.ok() {
		return
	}
	c.releaseFirst(false)
}

// releaseFirst releases the first flight; timeout: by the handshake
// timeout.
func (c *Conn) releaseFirst(timeout bool) {
	c.locked(func() {
		if c.firstTimer != nil {
			c.firstTimer.Stop()
			c.firstTimer = nil
		}
		if c.s.ReleaseFirstFlight(c.clk.now()) && timeout {
			c.firstTimeouts++
		}
	})
}

// admittedValue is the Decision.Value of the admission that accepted the
// session's bootstrap carrier (for a split bootstrap, its uplink half's).
func (c *Conn) admittedValue() any { return c.admitted }

// Admitted is a session or one of its pipes, whose admission value
// AdmittedAs reads: a *Conn or a *Pipe.
type Admitted interface{ admittedValue() any }

// AdmittedAs returns the Decision.Value of the admission that accepted a,
// as a T; ok is false when there is none or it is not a T. For a *Conn it
// is the value of the session's bootstrap carrier (for a split bootstrap,
// its uplink half's), which does not change for the session's lifetime,
// resumes included; for a *Pipe it is that of the pipe's carrier, the one
// that carried its Hello (the session's for the bootstrap pipe), and there
// is none once the session no longer knows the pipe. There is none on the
// dialing side. zmux does not compare a pipe's value with the session's: a
// host that requires a join to come from the session's client compares
// them, in WrapPipe or after the pipe event.
func AdmittedAs[T any](a Admitted) (v T, ok bool) {
	v, ok = a.admittedValue().(T)
	return v, ok
}

// BootstrapAdmissionAs returns the entry admission value of a session
// delivered by a listener. An inner carrier credential can supply a separate
// peer value, which AdmittedAs continues to return.
func BootstrapAdmissionAs[T any](c *Conn) (v T, ok bool) {
	if c != nil {
		v, ok = c.bootstrapAdmission.(T)
	}
	return v, ok
}

// LocalAddr returns the local address of pipe 0 when its carrier has one.
func (c *Conn) LocalAddr() net.Addr {
	if !c.ok() {
		return nil
	}
	if nc := c.pipe0Conn(); nc != nil {
		var a net.Addr
		safeLog(c.cfg.Logger, "carrier LocalAddr", func() { a = nc.LocalAddr() })
		return a
	}
	return nil
}

// pipe0Conn returns pipe 0's sending half when it is a net.Conn, read
// under the lock; its methods are the host's and run outside it.
func (c *Conn) pipe0Conn() (nc net.Conn) {
	c.peek(func() {
		if pd := c.pipes.get(0); pd != nil {
			nc, _ = pd.hc.io.W.(net.Conn)
		}
	})
	return nc
}

// RemoteAddr returns the remote address of pipe 0 when its carrier has one.
func (c *Conn) RemoteAddr() net.Addr {
	if !c.ok() {
		return nil
	}
	if nc := c.pipe0Conn(); nc != nil {
		var a net.Addr
		safeLog(c.cfg.Logger, "carrier RemoteAddr", func() { a = nc.RemoteAddr() })
		return a
	}
	return nil
}

// ---- datagrams ----

// TrySendDatagram copies p into the bounded send queue without blocking.
// A full queue may evict unprotected datagrams. At establishment the session
// drops and counts queued datagrams the peer's parameters disallow.
func (c *Conn) TrySendDatagram(p []byte, o DatagramSendOptions) error {
	if !c.ok() {
		return net.ErrClosed
	}
	return c.trySendDatagram(nil, 0, p, o)
}

// MaxDatagramPayload reports the framing ceiling without scanning paths.
func (c *Conn) MaxDatagramPayload() int {
	if !c.ok() {
		return 0
	}
	return lockedValue(c, func() int { return c.s.DatagramCeiling(nil, 0) })
}

// DatagramPath reports the current session datagram payload limits.
func (c *Conn) DatagramPath() DatagramPath {
	if !c.ok() {
		return DatagramPath{}
	}
	return c.datagramPath(nil, 0)
}

func (c *Conn) datagramPath(st *core.Stream, contextID uint64) DatagramPath {
	return lockedValue(c, func() DatagramPath {
		admission, path, native, available := c.s.DatagramPath(st, contextID)
		return DatagramPath{MaxPayload: admission, PathPayload: path, NativePayload: native, Native: available}
	})
}

func (c *Conn) trySendDatagram(st *core.Stream, cx uint64, p []byte, opts DatagramSendOptions) error {
	if c == nil {
		return net.ErrClosed
	}
	if err := opts.validate(); err != nil {
		return err
	}
	_, err := c.admitDatagram(context.Background(), core.DatagramRequest{
		Stream: st, Context: cx, Payload: p, Options: c.clk.datagramOptions(opts), At: c.clk.now(),
	})
	return err
}

// admitDatagram keeps the optional host limiter outside the owner lock.
// A reservation is charged only when the owner queues a datagram.
func (c *Conn) admitDatagram(ctx context.Context, req core.DatagramRequest) (core.DatagramAdmission, error) {
	return c.admitDatagramBatch(ctx, req, nil, len(req.Payload), nil, false)
}

func (c *Conn) admitDatagramBatch(ctx context.Context, req core.DatagramRequest, members []core.DatagramGroupMember, total int, tally *streamref.Tally, requireWritable bool) (core.DatagramAdmission, error) {
	lim := limit.Guard{L: c.cfg.DatagramLimiter.Send}
	var grant int64
	if lim.L != nil && !req.Limited && req.Representation != core.CapsuleOnly {
		var ok bool
		grant, ok = lim.Police(total)
		req.Limited = !ok
	}
	var result core.DatagramAdmission
	var err error
	c.locked(func() {
		req.BeginFunding()
		defer req.EndFunding()
		if err = ctx.Err(); err != nil {
			return
		}
		if requireWritable {
			if err = c.s.WriteErrOf(req.Stream); err != nil {
				return
			}
		}
		c.s.SetNow(c.clk.now())
		if len(members) == 0 {
			result, err = c.s.AdmitDatagram(req)
			if result == core.DatagramQueued {
				grant = 0
			}
			return
		}
		result, err = c.s.AdmitDatagramGroup(req, members)
		for _, m := range members {
			if m.Queued {
				grant -= int64(len(m.Payload))
				if tally != nil {
					tally.Accept(len(m.Payload))
				}
			}
		}
	})
	if grant > 0 {
		lim.Refund(grant)
	}
	return result, apiErr(err)
}

// admitPacket sends a packet of a packet stream under the datagram send
// limiter, as admitDatagram does for a datagram.
func (c *Conn) admitPacket(ctx context.Context, req core.DatagramRequest, wait bool) (PacketForm, *core.CapsuleWait, error) {
	lim := limit.Guard{L: c.cfg.DatagramLimiter.Send}
	var grant int64
	if lim.L != nil && req.Representation != core.CapsuleOnly && len(req.Payload) <= req.PacketMax {
		var ok bool
		grant, ok = lim.Police(len(req.Payload))
		req.Limited = !ok
	}
	var form core.PacketForm
	var w *core.CapsuleWait
	var err error
	c.locked(func() {
		req.BeginFunding()
		defer req.EndFunding()
		if err = ctx.Err(); err != nil {
			return
		}
		c.s.SetNow(c.clk.now())
		if len(req.Payload) > req.PacketMax && (req.Representation == core.CapsuleOnly || !c.s.HasPacketEgressPolicy(req.Stream)) {
			err = ErrPacketTooLarge
			return
		}
		form, w, err = c.s.SendPacket(req, wait)
		if form == core.PacketDatagram {
			grant = 0
		}
	})
	if grant > 0 {
		lim.Refund(grant)
	}
	return PacketForm(form), w, apiErr(err)
}

// SendDatagramWait queues a session datagram, waiting for room in the send
// queue instead of dropping its oldest entry.
func (c *Conn) SendDatagramWait(ctx context.Context, p []byte, opts DatagramSendOptions) error {
	if !c.ok() {
		return net.ErrClosed
	}
	return c.sendDatagramWait(ctx, nil, 0, p, opts)
}

// sendDatagramWait waits for room in the send queue, then queues a session
// (st nil) or stream datagram.
func (c *Conn) sendDatagramWait(ctx context.Context, st *core.Stream, cx uint64, p []byte, opts DatagramSendOptions) error {
	if c == nil {
		return net.ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := opts.validate(); err != nil {
		return err
	}
	sig := core.NewSignal()
	var deadline core.Time
	var funding *core.BudgetWait
	req := core.DatagramRequest{Stream: st, Context: cx, Payload: p, Options: c.clk.datagramOptions(opts),
		At: c.clk.now(), Wait: sig, WaitDeadline: &deadline, Funding: &funding}
	defer func() { c.locked(func() { c.s.CancelDatagramSendWait(sig); sig.Funding = nil; funding.Recycle() }) }()
	for {
		admission, err := c.admitDatagram(ctx, req)
		if admission != core.DatagramWaiting {
			return err
		}
		var timer timeshim.Timer
		if deadline != core.Never {
			timer = c.clk.afterFuncAt(deadline, sig.Fire)
		}
		select {
		case <-sig.C:
		case <-funding.Done():
		case <-ctx.Done():
		case <-c.done:
		}
		if timer != nil {
			timer.Stop()
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		select {
		case <-c.done:
			return c.closedErr()
		default:
		}
	}
}

// passDatagrams runs received datagrams through the receive limiter,
// outside the lock.
// reader, the pipe whose reader calls it, ends its part in a deferred
// verdict: the limiter may block.
func (c *Conn) passDatagrams(reader *pipeDrv) {
	if c.cfg.DatagramLimiter.Receive == nil {
		return
	}
	lim := limit.Guard{L: c.cfg.DatagramLimiter.Receive} // a panic drops the datagram, not the session
	var ds []core.PendingDatagram
	c.locked(func() {
		if ds = c.s.TakeLimitedDatagrams(nil); len(ds) != 0 && reader != nil {
			c.releaseReadLocked(reader)
		}
	})
	if len(ds) == 0 {
		return
	}
	// Policed here, on the driver, outside the lock; a datagram the
	// queue then refuses is refunded after the lock.
	granted := make([]int64, len(ds))
	pass := make([]bool, len(ds))
	for i := range ds {
		granted[i], pass[i] = lim.Police(ds[i].Len())
	}
	c.locked(func() {
		for i := range ds {
			if pass[i] && c.s.DeliverDatagram(ds[i], false) {
				granted[i] = 0 // queued: the grant is used
			} else if !pass[i] {
				c.s.DeliverDatagram(ds[i], true)
			}
		}
	})
	for _, g := range granted {
		lim.Refund(g)
	}
}

// ReceiveDatagram returns the next session datagram.
func (c *Conn) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	if !c.ok() {
		return nil, net.ErrClosed
	}
	sig := core.NewSignal()
	defer func() {
		c.locked(func() {
			c.s.CancelDatagramWait(sig)
		})
	}()
	for {
		var d []byte
		var ok bool
		var err error
		c.locked(func() {
			c.s.SetNow(c.clk.now()) // sojourns are current (DatagramQueueDelay)
			if d, ok = c.s.RecvDatagram(); !ok {
				if e := c.s.Err(); e != nil {
					err = sessionErr(e)
				} else {
					sig.Drain()
					c.s.CancelDatagramWait(sig)
					c.s.WaitDatagram(sig)
				}
			}
		})
		if ok {
			return d, nil
		}
		if err != nil {
			return nil, err
		}
		select {
		case <-sig.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// ---- streams ----

// TryOpenBi opens a bidirectional stream without waiting; without stream
// credit it returns StreamLimitReachedError, and when the memory budget
// cannot fund the stream now, ErrMemoryBudget. Nothing is sent before the
// first write.
//
// The peer can accept this stream only after its first frame is sent:
// data, FIN, or an explicit flush (Stream.Flush; PinID sends it too). A
// stream that is opened but never written stays invisible to the peer.
func (c *Conn) TryOpenBi() (*Stream, error) {
	if !c.ok() {
		return nil, net.ErrClosed
	}
	h, err := c.open(context.Background(), true, false)
	if err != nil {
		return nil, err
	}
	return newStream(h), nil
}

// OpenBi opens a bidirectional stream, waiting for credit in FIFO
// order, and through a transient memory budget shortage until the next
// release.
//
// The peer can accept this stream only after its first frame is sent:
// data, FIN, or an explicit flush (Stream.Flush; PinID sends it too). A
// stream that is opened but never written stays invisible to the peer.
func (c *Conn) OpenBi(ctx context.Context) (*Stream, error) {
	if !c.ok() {
		return nil, net.ErrClosed
	}
	h, err := c.open(ctx, true, true)
	if err != nil {
		return nil, err
	}
	return newStream(h), nil
}

// TryOpenUni opens a unidirectional stream without waiting.
func (c *Conn) TryOpenUni() (*SendStream, error) {
	if !c.ok() {
		return nil, net.ErrClosed
	}
	h, err := c.open(context.Background(), false, false)
	if err != nil {
		return nil, err
	}
	return newSendStream(h), nil
}

// OpenUni opens a unidirectional stream, waiting for credit.
func (c *Conn) OpenUni(ctx context.Context) (*SendStream, error) {
	if !c.ok() {
		return nil, net.ErrClosed
	}
	h, err := c.open(ctx, false, true)
	if err != nil {
		return nil, err
	}
	return newSendStream(h), nil
}

// open opens a stream; with wait it waits for credit until ctx ends.
func (c *Conn) open(ctx context.Context, bidi, wait bool) (*handle, error) {
	if c == nil {
		return nil, net.ErrClosed
	}
	var released *core.BudgetWait
	defer func() { released.Recycle() }()
	var sig *core.Signal
	defer func() {
		if sig != nil {
			c.locked(func() {
				c.s.CancelOpenWait(bidi, sig)
			})
		}
	}()
	for {
		var st *core.Stream
		var err error
		var h *handle
		c.locked(func() {
			if ctx != nil && ctx.Err() != nil {
				err = ctx.Err()
				return
			}
			c.s.SetNow(c.clk.now())
			if wait && ctx != nil {
				st, err = c.s.TryOpen(bidi, sig, &released)
			} else {
				st, err = c.s.TryOpen(bidi, nil, nil)
			}
			if wait && ctx != nil && (errors.Is(err, core.ErrStreamLimit) || errors.Is(err, core.ErrMemoryBudget)) {
				if sig == nil {
					sig = core.NewSignal()
					if errors.Is(err, core.ErrStreamLimit) {
						c.s.CountCreditWait()
					}
				}
				if errors.Is(err, core.ErrMemoryBudget) && released == nil {
					return
				}
				sig.Funding = released
				sig.Drain()
				c.s.WaitOpen(bidi, sig)
				err = nil
			}
			if st != nil {
				h = c.newHandle(st)
			}
		})
		if st != nil {
			return h, nil
		}
		if err != nil {
			return nil, apiErr(err)
		}
		var credit <-chan struct{}
		if sig != nil {
			credit = sig.C
		}
		select {
		case <-credit:
		case <-released.Done():
		case <-ctx.Done():
			err = ctx.Err()
		case <-c.done:
		}
		if err != nil {
			return nil, err
		}
	}
}

// AcceptBi returns the next bidirectional stream the peer opened.
// After a peer close, queued streams remain available until the read drain
// expires. Each acceptance counts as progress. Close and Abort discard
// pending streams. Once the queue is empty, AcceptBi returns the session error.
func (c *Conn) AcceptBi(ctx context.Context) (*Stream, error) {
	if !c.ok() {
		return nil, net.ErrClosed
	}
	h, err := c.accept(ctx, true)
	if err != nil {
		return nil, err
	}
	return newStream(h), nil
}

// AcceptUni returns the next unidirectional stream the peer opened.
// It drains queued streams after a peer close as AcceptBi does. While the
// session is open, the first call grants staged unidirectional credit.
func (c *Conn) AcceptUni(ctx context.Context) (*ReceiveStream, error) {
	if !c.ok() {
		return nil, net.ErrClosed
	}
	h, err := c.accept(ctx, false)
	if err != nil {
		return nil, err
	}
	return newReceiveStream(h), nil
}

func (c *Conn) accept(ctx context.Context, bidi bool) (*handle, error) {
	if c == nil {
		return nil, net.ErrClosed
	}
	sig := core.NewSignal()
	registered := false
	defer func() {
		if registered {
			c.locked(func() {
				c.s.CancelAcceptWait(bidi, sig)
			})
		}
	}()
	for {
		var h *handle
		var err error
		c.locked(func() {
			if c.handlers != nil && c.handlers.stream(bidi).limit > 0 {
				err = ErrHandlerRegistered
				return
			}
			if c.ending != nil {
				if c.s.Err() == nil {
					err = &ApplicationError{ErrorCode: c.closeCode, ErrorMessage: c.closeMsg}
				} else {
					err = c.errLocked()
				}
				return
			}
			if st, ok := c.s.TryAccept(bidi); ok {
				h = c.newHandle(st)
			} else if e := c.s.Err(); e != nil {
				err = sessionErr(e)
			} else {
				if registered {
					c.s.CancelAcceptWait(bidi, sig)
				}
				sig.Drain()
				c.s.WaitAccept(bidi, sig)
				registered = true
			}
		})
		if h != nil {
			return h, nil
		}
		if err != nil {
			return nil, err
		}
		select {
		case <-sig.C:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// closingNow reports whether the session stopped ordinary protocol work.
func (c *Conn) closingNow() (closing bool) {
	c.peek(func() { closing = c.closing || c.s.State() >= core.StateClosing })
	return closing
}

// These queues exist only for a capacity transaction, activation callback
// or retirement. All access, including allocation, holds sessMu.
type controlQueues struct {
	holdCancels []*context.CancelFunc // BeforeActive contexts, cancelled when the session starts closing
	changes     []*CapacityChange     // active batches in reservation order
	retiredIDs  []uint64              // pipes retired in this critical section
	retiredDone []uint64              // pipes retired in the previous one
}

func (c *Conn) controlQueues() *controlQueues {
	if c.controlWork == nil {
		c.controlWork = new(controlQueues)
	}
	return c.controlWork
}

func (c *Conn) activeChanges() []*CapacityChange {
	if c.controlWork == nil {
		return nil
	}
	return c.controlWork.changes
}
