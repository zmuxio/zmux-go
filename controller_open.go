package zmux

import (
	"context"
	"errors"
	"math"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/djylb/timeshim"
)

// bootstrapRun is one attempt of an open, from the dial to the handshake's
// end.
type bootstrapRun struct {
	attempt   context.Context
	cancel    context.CancelFunc
	stop      func() bool
	candidate Candidate
	err       error
	work      *controllerWork
	endLife   context.CancelFunc
	pipe      PipeIO
	overdue   timeshim.Timer // set at the start of the opener, which precedes every other use

	// Owned by the open's loop.
	stage    bootstrapStage
	late     bool // another one may start beside it: it was not answered in time,
	outdated bool // or the network changed
	dropped  bool // it was stopped for another attempt
}

type bootstrapStage uint8

const (
	bootstrapDialing bootstrapStage = iota
	bootstrapDialed
	bootstrapHandshake
)

func (b *bootstrapRun) discard() {
	b.releaseAttempt()
	closePipe(b.pipe)
	b.endLife()
	b.work.releaseCleanup()
}

func (b *bootstrapRun) releaseAttempt() {
	if b.overdue != nil {
		b.overdue.Stop()
	}
	b.stop()
	b.cancel()
	b.work.releaseKey()
}

// bootstrapStarts serializes the invocation fence with selection of a winner.
type bootstrapStarts struct {
	mu     sync.Mutex
	next   AttemptID
	closed bool
}

// start also reports when the answer is overdue. The cache calls stop to end
// the attempt for another one.
func (b *bootstrapStarts) start(ctx context.Context, token keyReservation, stop func()) (AttemptID, time.Time, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// Nothing has started yet: a check before a start may refuse at the
	// deadline. It is checked after the key's own gates, so a start held
	// by both reports the key's reason.
	deadline, _ := ctx.Deadline()
	if err := ctx.Err(); err != nil {
		if !errors.Is(err, context.DeadlineExceeded) {
			return 0, time.Time{}, err
		}
		deadline = time.Time{}
	}
	if b.closed {
		return 0, time.Time{}, context.Canceled
	}
	if b.next == ^AttemptID(0) {
		return 0, time.Time{}, ErrAttemptIDExhausted
	}
	overdue, err := token.start(deadline, stop)
	if err != nil {
		return 0, time.Time{}, err
	}
	b.next++
	return b.next, overdue, nil
}

func (b *bootstrapStarts) finish() AttemptID {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return b.next
}

type bootstrapResult struct {
	err error
	c   *Conn
	run *bootstrapRun
}

// Open prepares candidates in bounded staggered order and runs one protocol
// bootstrap at a time. Successful resources transfer directly to the session.
// An attempt that is not answered in the usual time goes on, but no longer
// holds up the others: its candidate is tried again beside it, and the first
// session wins.
//
// A host may call Open again whenever it wants a session: a candidate that
// failed before is tried after a short random pause, however long it cools
// (CarrierCacheOptions.RecoveryBackoff). An Open that ends while candidates
// wait returns a CarrierWaitError.
func (ctl *SessionController) Open(ctx context.Context, cfg *Config, initial SessionTarget) (*Conn, *SessionControl, error) {
	if ctl == nil {
		return nil, nil, net.ErrClosed
	}
	cfg = cfg.Clone()
	if cfg.Runtime.ClockDomain != nil && cfg.Runtime.ClockDomain.resolved() != ctl.opts.ClockDomain.resolved() {
		return nil, nil, ErrClockDomainMismatch
	}
	target, err := ctl.validateTarget(initial)
	if err != nil {
		return nil, nil, err
	}
	cfg.Runtime.ClockDomain = ctl.opts.ClockDomain
	cfg.Timeouts.HandshakeTimeout = cfg.handshakeTimeout()
	cfg.Security.EarlyData, cfg.Security.EarlyData.ReturnBeforeEstablished = EarlyData{}, false
	c, err := ctl.openBootstrap(ctx, cfg, target.Credential)
	if err != nil {
		return nil, nil, err
	}
	if !c.Info().Multipath {
		if hasSessionTarget(target) {
			c.Abort(0, "multipath not negotiated")
			return nil, nil, ErrNotNegotiated
		}
		return c, nil, nil
	}
	sc, err := ctl.Manage(c, target, ManageOptions{})
	if err != nil {
		c.Abort(0, "controller setup")
		return nil, nil, err
	}
	return c, sc, nil
}

func (ctl *SessionController) openBootstrap(ctx context.Context, cfg *Config, credential CarrierCredential) (*Conn, error) {
	var demand controllerDemand
	ctl.mu.Lock()
	if ctl.closed {
		ctl.mu.Unlock()
		return nil, net.ErrClosed
	}
	err := ctl.queueLocked(&demand)
	ctl.mu.Unlock()
	if err != nil {
		return nil, err
	}
	defer ctl.dropDemand(&demand)
	clk := cfg.Runtime.ClockDomain.clockSource()
	setup, cancel := timeshim.WithTimeout(ctx, clk, cfg.Timeouts.HandshakeTimeout)
	defer cancel()
	stop := context.AfterFunc(ctl.ctx, cancel)
	defer stop()
	asked := clk.Now()
	most := time.Duration(math.MaxInt64)
	if deadline, ok := setup.Deadline(); ok {
		most = max(deadline.Sub(asked)/2, 0)
	}
	var starts bootstrapStarts
	defer starts.finish()
	prepared := make(chan *bootstrapRun)
	// One handshake that is not overdue runs at a time; each result is always
	// delivered, so an open that ends meanwhile still decides the session's fate.
	handshake := make(chan bootstrapResult)
	used := make(map[CandidateID]bool)
	first := make(map[CandidateID]time.Time) // when the candidate was tried first
	again := make(map[CandidateID]time.Time) // when it is tried beside a silent attempt
	var (
		runs       []*bootstrapRun // in progress, without the dropped ones
		handshakes int             // the results to come
		startAfter time.Time
		outcome    error
		waiting    *CarrierWaitError // what the last pass waited for
	)
	remove := func(run *bootstrapRun) {
		runs = slices.DeleteFunc(runs, func(r *bootstrapRun) bool { return r == run })
	}
	// afresh lets the candidate begin again on the new network.
	afresh := func(id CandidateID) {
		delete(used, id)
		delete(first, id)
		delete(again, id)
		startAfter = time.Time{}
	}
	// A failure ends the candidate's tries, unless it comes from being stopped
	// or from the old network.
	failed := func(run *bootstrapRun, err error) {
		remove(run)
		id, state := run.candidate.ID, run.work.key.state()
		outcome, startAfter = err, time.Time{}
		switch {
		case state.outdated || ctl.rekeyed(run):
			if !run.outdated {
				afresh(id)
			}
		case state.stopped:
			delete(used, id)
		default:
			used[id] = true
		}
	}
	drop := func(run *bootstrapRun) {
		remove(run)
		run.dropped = true
		if run.stage == bootstrapDialed {
			run.discard()
		} else {
			run.cancel()
		}
	}
	defer func() {
		cancel()
		for _, run := range slices.Clone(runs) {
			drop(run)
		}
		for ; handshakes > 0; handshakes-- {
			if result := <-handshake; result.err == nil {
				result.c.Abort(0, "bootstrap canceled")
			}
		}
	}()
	running := func(stage bootstrapStage) bool {
		return slices.ContainsFunc(runs, func(r *bootstrapRun) bool { return !r.late && r.stage >= stage })
	}
	for setup.Err() == nil {
		watch := ctl.watchAdmission(nil)
		candidates := ctl.order(nil, true)
		now := clk.Now()
		var next time.Time
		var blocked error
		var cooling []coolingCandidate
		start := func(c Candidate, work *controllerWork) {
			run := ctl.newBootstrapRun(setup, cfg, c, work)
			runs = append(runs, run)
			go ctl.prepareBootstrap(setup, cfg, credential, run, &starts, prepared)
			used[c.ID] = true
			if first[c.ID].IsZero() {
				first[c.ID] = now
			}
			startAfter = now.Add(controllerStagger)
		}
		for _, run := range slices.Clone(runs) {
			id := run.candidate.ID
			state := run.work.key.state()
			if moved := ctl.rekeyed(run); state.stopped || moved {
				if moved {
					run.work.key.leave()
				}
				drop(run)
				if !run.outdated && (state.outdated || moved) {
					afresh(id)
				} else if !run.outdated {
					delete(used, id)
					startAfter = time.Time{}
				}
				continue
			}
			switch {
			case state.outdated && !run.outdated:
				run.late, run.outdated = true, true
				afresh(id)
			case state.overdue && !run.late:
				// Its attempts keep apart by half of the time it has been silent.
				run.late = true
				delete(used, id)
				silent, taken := now.Sub(first[id]), now.Sub(run.work.reservedAt)
				again[id] = now.Add(max(silent/2-taken, 0))
				startAfter = time.Time{}
			}
		}
		// others: a candidate that may still start while the rest cools.
		others := running(bootstrapDialing)
		if !now.Before(startAfter) {
			slices.SortStableFunc(candidates, func(a, b Candidate) int { // the untried ones first
				switch _, tried := first[a.ID]; {
				case tried == !first[b.ID].IsZero():
					return 0
				case tried:
					return 1
				default:
					return -1
				}
			})
			waiting = nil
			wait := func(err error, at time.Time) {
				if retryGate(err) && !at.IsZero() && (waiting == nil || at.Before(waiting.RetryAt)) {
					waiting = &CarrierWaitError{Err: err, RetryAt: at}
				}
			}
			for _, c := range candidates {
				if used[c.ID] {
					continue
				}
				key := candKey(c.CacheKey, c)
				after := ctl.opts.DialAfter[c.ID]
				open := ctl.cache.openTimes(key, asked, most)
				open.ready = latest(open.ready, again[c.ID])
				if !now.Before(after) && (now.Before(open.held) || now.Before(open.ready)) {
					retry, err := ctl.admissible(c, AttemptBootstrap, &demand, 1, time.Time{})
					if errors.Is(err, net.ErrClosed) {
						return nil, err
					}
					at := latest(retry, open.ready)
					if now.Before(open.held) {
						at = latest(at, open.held)
					}
					if !retryGate(err) {
						if now.Before(open.held) {
							cooling = append(cooling, coolingCandidate{Candidate: c, openTimes: open})
						} else {
							others = true // it goes first once it is ready
						}
						err = open.cause
					}
					ctl.suppressStart(&demand, key, time.Time{}, err)
					wait(err, at)
					next = earliest(next, at)
					continue
				}
				if now.Before(after) {
					others = true
					retry, err := ctl.admissible(c, AttemptBootstrap, &demand, 1, time.Time{})
					if errors.Is(err, net.ErrClosed) {
						return nil, err
					}
					if !retryGate(err) {
						err = ErrControllerDialAfter
					}
					wake := latest(retry, after)
					wait(err, retry)
					ctl.suppressStart(&demand, key, time.Time{}, err)
					next = earliest(next, wake)
					continue
				}
				work, at, err := ctl.acquire(c, AttemptBootstrap, &demand, 1, time.Time{})
				if err != nil {
					ctl.suppressStart(&demand, key, time.Time{}, err)
					wait(err, at)
					next = earliest(next, at)
					others = others || !retryGate(err)
					if sharedControllerBlock(err) {
						blocked = err
						break
					}
					if errors.Is(err, ErrControllerQueueFull) {
						return nil, err
					}
					continue
				}
				start(c, work)
				others = true
				break
			}
			// Nothing else is left to try: the host asked for a session, so
			// the candidate that would be due first is tried now.
			if !others && blocked == nil {
				slices.SortStableFunc(cooling, func(a, b coolingCandidate) int { return a.until.Compare(b.until) })
				for _, c := range cooling {
					if now.Before(c.ready) {
						wait(c.cause, c.ready)
						next = earliest(next, c.ready)
						break
					}
					work, at, err := ctl.acquire(c.Candidate, AttemptBootstrap, &demand, 1, time.Time{})
					if err == nil {
						start(c.Candidate, work)
						break
					}
					wait(err, at)
					next = earliest(next, at)
					if sharedControllerBlock(err) {
						blocked = err
						break
					}
					if errors.Is(err, ErrControllerQueueFull) {
						return nil, err
					}
				}
			}
		}
		if blocked == nil {
			ctl.dropDemand(&demand)
		}
		if len(used) < len(candidates) && now.Before(startAfter) {
			next = earliest(next, startAfter)
		}
		if !running(bootstrapHandshake) {
			if i := slices.IndexFunc(runs, func(r *bootstrapRun) bool { return r.stage == bootstrapDialed }); i >= 0 {
				runs[i].stage = bootstrapHandshake
				handshakes++
				go ctl.bootstrap(cfg, runs[i], handshake)
			}
		}
		if len(runs) == 0 && len(used) == len(candidates) {
			return nil, errors.Join(ErrNoEligibleCandidate, outcome)
		}
		var timer *timeshim.ChanTimer
		var tick <-chan time.Time
		if !next.IsZero() {
			timer = timeshim.NewTimerAt(clk, next)
			tick = timer.C
		}
		select {
		case <-setup.Done():
		case <-watch.domain:
		case <-watch.cache:
		case <-tick:
		case run := <-prepared:
			switch {
			case run.dropped && run.err == nil:
				run.discard()
			case run.dropped:
			case run.err == nil:
				run.stage = bootstrapDialed
			default:
				failed(run, run.err)
			}
		case result := <-handshake:
			handshakes--
			switch {
			case result.run.dropped && result.err == nil:
				result.c.Abort(0, "bootstrap canceled")
			case result.run.dropped:
			case result.err == nil:
				if timer != nil {
					timer.Stop()
				}
				remove(result.run)
				return ctl.takeBootstrap(result, &starts), nil
			default:
				failed(result.run, result.err)
			}
		}
		if timer != nil {
			timer.Stop()
		}
	}
	for handshakes > 0 {
		// The open ended while a handshake ran: setup's end stops it, and
		// a session established before setup's deadline is still taken.
		result := <-handshake
		handshakes--
		if result.err == nil {
			if !result.run.dropped && establishedBefore(setup, result.c) {
				remove(result.run)
				return ctl.takeBootstrap(result, &starts), nil
			}
			result.c.Abort(0, "bootstrap canceled")
		}
	}
	if waiting != nil {
		return nil, errors.Join(setup.Err(), waiting)
	}
	return nil, setup.Err()
}

// rekeyed reports whether the candidate of run has another key now.
func (ctl *SessionController) rekeyed(run *bootstrapRun) bool {
	return ctl.candidate(run.candidate.ID).CacheKey != run.work.key.cacheKey().Key
}

// coolingCandidate is a candidate that its cooldown holds back.
type coolingCandidate struct {
	Candidate
	openTimes
}

func (ctl *SessionController) takeBootstrap(result bootstrapResult, starts *bootstrapStarts) *Conn {
	result.c.locked(func() {
		result.c.nextAttempt = starts.finish()
		// The bootstrap member belongs to its admission key.
		validClaim{candidate: result.run.candidate, pipes: []uint64{0}}.attribute(result.c.s)
	})
	return result.c
}

// establishedBefore reports whether c was established before setup's
// deadline, setup having ended by that deadline: the session is judged
// by when its establishing input was applied, not by when the open saw
// it. A canceled setup takes no session.
func establishedBefore(setup context.Context, c *Conn) bool {
	deadline, ok := setup.Deadline()
	if !ok || !errors.Is(setup.Err(), context.DeadlineExceeded) {
		return false
	}
	return lockedValue(c, func() bool {
		return c.s.Established() && c.clk.wall(c.s.EstablishedAt()).Before(deadline)
	})
}

func (ctl *SessionController) newBootstrapRun(setup context.Context, cfg *Config, candidate Candidate, work *controllerWork) *bootstrapRun {
	deadline := boundedAttemptDeadline(setup, work.reservedAt, work.reservedAt, ctl.opts.Limits.AttemptTimeout)
	attempt, cancel := timeshim.WithDeadline(setup, cfg.Runtime.ClockDomain.clockSource(), deadline)
	return &bootstrapRun{candidate: candidate, work: work, attempt: attempt, cancel: cancel, stop: context.AfterFunc(attempt, work.releaseKey)}
}

func (ctl *SessionController) prepareBootstrap(setup context.Context, cfg *Config, credential CarrierCredential, run *bootstrapRun, starts *bootstrapStarts, results chan<- *bootstrapRun) {
	candidate, work, attempt := run.candidate, run.work, run.attempt
	life, endLife := context.WithCancel(context.WithoutCancel(setup))
	run.endLife = endLife
	req := OpenRequest{Cause: AttemptBootstrap, Need: Both, Stage: OpenBootstrap,
		Layout: []AttachmentSpec{{Directions: Both}}, Credential: credential, Lifetime: life}
	started := false
	ps, panicked, err := invokeOpener(attempt, cfg.Hooks.Logger, func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
		id, overdue, err := starts.start(attempt, work.key, run.cancel)
		if err != nil {
			return nil, err
		}
		run.overdue = timeshim.AfterFuncAt(cfg.Runtime.ClockDomain.clockSource(), overdue, func() {
			deadline, _ := attempt.Deadline()
			work.overdue(deadline)
		})
		ctl.startHappened(work.demand, work.key.cacheKey())
		r.Attempt, started = id, true
		return openCandidate(ctx, r, candidate)
	}, req)
	work.releaseWork()
	if err == nil {
		err = attempt.Err()
	}
	if err == nil {
		err = validateOpened(ps, 1)
	}
	run.err = err
	if err == nil {
		run.pipe = ps[0]
	} else {
		key := work.key.cacheKey()
		switch {
		case !started:
			ctl.suppressStart(work.demand, key, time.Time{}, err)
		case !panicked && attempt.Err() == nil && !errors.Is(err, ErrInvalidConfig):
			ctl.reportAttemptFailure(work.key, peerRetryDelay(err))
		case errors.Is(attempt.Err(), context.DeadlineExceeded):
			work.key.timedOut()
		}
		run.releaseAttempt()
		closeReturned(ps)
		endLife()
		work.releaseCleanup()
	}
	select {
	case results <- run:
	case <-setup.Done():
		if run.err == nil {
			run.discard()
		}
	}
}

func (ctl *SessionController) bootstrap(cfg *Config, run *bootstrapRun, results chan<- bootstrapResult) {
	// Start bounds establishment by the attempt deadline: a session it
	// returns was established (or handed over early) before the deadline
	// fired. The clock is not read again here, since this goroutine may
	// run late.
	c, err := Start(run.attempt, run.pipe, RoleClient, cfg)
	interopBootstrapStarted(run.candidate.ID)
	key := run.work.key.cacheKey()
	if err == nil {
		_ = ctl.cache.applyFeedback(key, CacheUsable, CarrierObservation{}, cacheFeedback{attempt: run.work.key.attempt})
		ctl.cache.confirmRecovery(key, cfg.Runtime.ClockDomain.clockSource().Now().Sub(run.work.reservedAt))
		var pd *pipeDrv
		c.peek(func() { pd = c.pipes.get(0) })
		if pd == nil {
			run.endLife()
		} else {
			pd.gs.addAfterIO(run.endLife)
		}
	} else {
		run.endLife()
		if run.attempt.Err() == nil && !errors.Is(err, context.DeadlineExceeded) {
			ctl.reportAttemptFailure(run.work.key, 0)
		} else if !errors.Is(run.attempt.Err(), context.Canceled) {
			run.work.key.timedOut()
		}
	}
	run.releaseAttempt()
	run.work.releaseCleanup()
	results <- bootstrapResult{run: run, c: c, err: err}
}
