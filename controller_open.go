package zmux

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/djylb/timeshim"
)

type bootstrapResource struct {
	attempt   context.Context
	cancel    context.CancelFunc
	stop      func() bool
	candidate Candidate
	err       error
	work      *controllerWork
	endLife   context.CancelFunc
	pipe      PipeIO
}

func (b bootstrapResource) discard() {
	b.releaseAttempt()
	closePipe(b.pipe)
	b.endLife()
	b.work.releaseCleanup()
}

func (b bootstrapResource) releaseAttempt() {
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

func (b *bootstrapStarts) start(ctx context.Context, clk *ClockDomain, token keyReservation) (AttemptID, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// Nothing has started yet: a check before a start may refuse at the
	// deadline. It is checked after the key's own gates, so a start held
	// by both reports the key's reason.
	expired := false
	if err := ctx.Err(); err != nil {
		if !errors.Is(err, context.DeadlineExceeded) {
			return 0, err
		}
		expired = true
	}
	if deadline, ok := ctx.Deadline(); ok && !clk.clockSource().Now().Before(deadline) {
		expired = true
	}
	if b.closed {
		return 0, context.Canceled
	}
	if b.next == ^AttemptID(0) {
		return 0, ErrAttemptIDExhausted
	}
	if err := token.start(expired); err != nil {
		return 0, err
	}
	b.next++
	return b.next, nil
}

func (b *bootstrapStarts) finish() AttemptID {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closed = true
	return b.next
}

type bootstrapResult struct {
	err      error
	c        *Conn
	resource bootstrapResource
}

// Open prepares candidates in bounded staggered order and runs one protocol
// bootstrap at a time. Successful resources transfer directly to the session.
func (ctl *SessionController) Open(ctx context.Context, cfg *Config, initial SessionTarget) (*Conn, *SessionControl, error) {
	if ctl == nil {
		return nil, nil, net.ErrClosed
	}
	cfg = cfg.Clone()
	if cfg.ClockDomain != nil && cfg.ClockDomain.resolved() != ctl.opts.ClockDomain.resolved() {
		return nil, nil, ErrClockDomainMismatch
	}
	target, err := ctl.validateTarget(initial)
	if err != nil {
		return nil, nil, err
	}
	cfg.ClockDomain = ctl.opts.ClockDomain
	cfg.EarlyData, cfg.ReturnBeforeEstablished = EarlyData{}, false
	c, err := ctl.openBootstrap(ctx, cfg)
	if err != nil {
		return nil, nil, err
	}
	if !c.ConnectionState().Multipath {
		if hasSessionTarget(target) {
			c.Abort(0, "multipath not negotiated")
			return nil, nil, ErrNotNegotiated
		}
		return c, nil, nil
	}
	sc, err := ctl.Manage(c, target)
	if err != nil {
		c.Abort(0, "controller setup")
		return nil, nil, err
	}
	return c, sc, nil
}

func (ctl *SessionController) openBootstrap(ctx context.Context, cfg *Config) (*Conn, error) {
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
	clk := cfg.ClockDomain.clockSource()
	setup, cancel := timeshim.WithTimeout(ctx, clk, cfg.handshakeTimeout())
	defer cancel()
	stop := context.AfterFunc(ctl.ctx, cancel)
	defer stop()
	var starts bootstrapStarts
	defer starts.finish()
	candidates := ctl.order(nil, true)
	prepared := make(chan bootstrapResource)
	// One handshake runs at a time; its result is always delivered, so
	// an open that ends meanwhile still decides the session's fate.
	handshake := make(chan bootstrapResult, 1)
	used := make(map[CandidateID]bool, len(candidates))
	var queue []bootstrapResource
	defer func() {
		for _, resource := range queue {
			resource.discard()
		}
	}()
	var (
		startAfter time.Time
		tails      int
		booting    bool
		outcome    error
	)
	defer func() {
		if booting { // an early return: the running handshake is not taken
			cancel()
			if result := <-handshake; result.err == nil {
				result.c.Abort(0, "bootstrap canceled")
			}
		}
	}()
	for setup.Err() == nil {
		domain := ctl.watch()
		now := clk.Now()
		var next time.Time
		var blocked error
		if !now.Before(startAfter) {
			// The order stays fixed for the open; each start takes the
			// candidate's current key.
			reg := ctl.candidates()
			for _, c := range candidates {
				if used[c.ID] {
					continue
				}
				c = reg.candidate(c.ID)
				after := ctl.opts.DialAfter[c.ID]
				if now.Before(after) {
					retry, err := ctl.admissible(c, AttemptBootstrap, &demand, 1, time.Time{})
					if errors.Is(err, net.ErrClosed) {
						return nil, err
					}
					if !retryGate(err) {
						err = ErrControllerDialAfter
					}
					wake := latest(retry, after)
					ctl.suppressStart(&demand, candKey(c.CacheKey, c), time.Time{}, err)
					next = earliest(next, wake)
					continue
				}
				work, at, err := ctl.acquire(c, AttemptBootstrap, &demand, 1, time.Time{})
				if err != nil {
					ctl.suppressStart(&demand, candKey(c.CacheKey, c), time.Time{}, err)
					next = earliest(next, at)
					if sharedControllerBlock(err) {
						blocked = err
						break
					}
					if errors.Is(err, ErrControllerQueueFull) {
						return nil, err
					}
					continue
				}
				tails++
				go ctl.prepareBootstrap(setup, cfg, c, work, &starts, prepared)
				used[c.ID] = true
				startAfter = now.Add(controllerStagger)
				break
			}
		}
		if blocked == nil {
			ctl.dropDemand(&demand)
		}
		if len(used) < len(candidates) && now.Before(startAfter) {
			next = earliest(next, startAfter)
		}
		if !booting && len(queue) != 0 {
			resource := queue[0]
			queue = queue[1:]
			booting = true
			go ctl.bootstrap(cfg, resource, handshake)
		}
		if tails == 0 && !booting && len(queue) == 0 && len(used) == len(candidates) {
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
		case <-domain:
		case <-tick:
		case ready := <-prepared:
			tails--
			if ready.err == nil {
				queue = append(queue, ready)
			} else {
				outcome, startAfter = ready.err, time.Time{}
			}
		case result := <-handshake:
			booting = false
			if result.err == nil {
				if timer != nil {
					timer.Stop()
				}
				return ctl.takeBootstrap(result, &starts), nil
			}
			outcome, startAfter = result.err, time.Time{}
		}
		if timer != nil {
			timer.Stop()
		}
	}
	if booting {
		// The open ended while a handshake ran: setup's end stops it, and
		// a session established before setup's deadline is still taken.
		booting = false
		result := <-handshake
		if result.err == nil {
			if establishedBefore(setup, result.c) {
				return ctl.takeBootstrap(result, &starts), nil
			}
			result.c.Abort(0, "bootstrap canceled")
		}
	}
	return nil, setup.Err()
}

func (ctl *SessionController) takeBootstrap(result bootstrapResult, starts *bootstrapStarts) *Conn {
	result.c.locked(func() {
		result.c.nextAttempt = starts.finish()
		result.c.s.SetBootstrapCandidate(string(result.resource.candidate.ID))
		// The bootstrap member belongs to its admission key.
		if m := result.c.s.CandidateIdentity(result.c.s.MemberOf(0)); m != nil {
			result.resource.candidate.recordAttribution(m)
		}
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

func (ctl *SessionController) prepareBootstrap(setup context.Context, cfg *Config, candidate Candidate, work *controllerWork, starts *bootstrapStarts, results chan<- bootstrapResource) {
	life, endLife := context.WithCancel(context.WithoutCancel(setup))
	deadline := boundedAttemptDeadline(setup, work.reservedAt, work.reservedAt, ctl.opts.Limits.AttemptTimeout)
	attempt, cancel := timeshim.WithDeadline(setup, cfg.ClockDomain.clockSource(), deadline)
	stop := context.AfterFunc(attempt, work.releaseKey)
	req := OpenRequest{Cause: AttemptBootstrap, Need: Both, Stage: OpenBootstrap,
		Layout: []AttachmentSpec{{Directions: Both}}, Credential: cfg.CarrierCredential, Lifetime: life}
	started := false
	ps, panicked, err := invokeOpener(attempt, cfg.Logger, func(ctx context.Context, r OpenRequest) ([]PipeIO, error) {
		id, err := starts.start(attempt, cfg.ClockDomain, work.key)
		if err != nil {
			return nil, err
		}
		work.demand.starts.started(work.key.cacheKey())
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
	ready := bootstrapResource{candidate: candidate, work: work, endLife: endLife, err: err,
		attempt: attempt, cancel: cancel, stop: stop}
	if err == nil {
		ready.pipe = ps[0]
	} else {
		key := work.key.cacheKey()
		if !started {
			ctl.suppressStart(work.demand, key, time.Time{}, err)
		} else if !panicked && attempt.Err() == nil && !errors.Is(err, ErrInvalidConfig) {
			ctl.reportAttemptFailure(key, peerRetryDelay(err))
		}
		ready.releaseAttempt()
		closeReturned(ps)
		endLife()
		work.releaseCleanup()
	}
	select {
	case results <- ready:
	case <-setup.Done():
		if ready.err == nil {
			ready.discard()
		}
	}
}

// testHookBootstrapStarted, when set, runs after Start returns a
// bootstrap session and before the controller takes it (tests).
var testHookBootstrapStarted atomic.Pointer[func(CandidateID)]

func (ctl *SessionController) bootstrap(cfg *Config, resource bootstrapResource, results chan<- bootstrapResult) {
	// Start bounds establishment by the attempt deadline: a session it
	// returns was established (or handed over early) before the deadline
	// fired. The clock is not read again here, since this goroutine may
	// run late.
	c, err := Start(resource.attempt, resource.pipe, RoleClient, cfg)
	if h := testHookBootstrapStarted.Load(); h != nil {
		(*h)(resource.candidate.ID)
	}
	key := resource.work.key.cacheKey()
	if err == nil {
		_ = ctl.cache.update(key, CacheUsable, CarrierObservation{})
		ctl.cache.confirmRecovery(key)
		var pd *pipeDrv
		c.peek(func() { pd = c.pipes.get(0) })
		if pd == nil {
			resource.endLife()
		} else {
			pd.gs.addAfterIO(resource.endLife)
		}
	} else {
		resource.endLife()
		if resource.attempt.Err() == nil && !errors.Is(err, context.DeadlineExceeded) {
			ctl.reportAttemptFailure(key, 0)
		}
	}
	resource.releaseAttempt()
	resource.work.releaseCleanup()
	results <- bootstrapResult{resource: resource, c: c, err: err}
}
