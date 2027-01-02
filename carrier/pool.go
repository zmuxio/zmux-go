package carrier

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/poolhost"
	"github.com/zmuxio/zmux-go/varint"
)

// PoolLimits bound how a carrier pool uses each underlying connection. The
// zero value selects the defaults.
type PoolLimits struct {
	// Policy, when set, is asked when a pipe is taken or released, when a
	// connection joins, and after the decision's Recheck. It
	// is asked on a goroutine of the pool, one look at a time, started
	// when a look is due and ended when none is pending; Get and Release
	// never wait for it: they use the latest decision, which a look
	// still under way delivers to the calls after it, and the events that
	// come meanwhile coalesce into one more look. Count is the connections to spread pipes over,
	// dialled as pipes are taken (0: a connection is dialled only when a
	// pipe finds none with room), connections above it retire gracefully,
	// the longest idle first, and RetireConnections retires connections by
	// fate group. Liveness gives the defaults for pipes taken after the
	// decision. A look whose Decide returns an error or
	// panics, or whose decision fails ConnectionDecision.Validate, is
	// rejected as a whole: the pool goes on as with
	// the zero decision and reports the error to DecisionRejected, else
	// logs it to Logger.
	Policy ConnectionPolicy
	// DecisionRejected, when set, receives the error of each look of
	// Policy the pool rejected, outside the pool's lock, on the goroutine
	// that asked the policy; it must not block, and a panic in it is
	// contained (logged to Logger).
	DecisionRejected func(err error)
	// Logger, when set, receives at warning level the rejected looks of
	// Policy when DecisionRejected is unset. A pool belongs to no session:
	// unset, nothing is logged.
	Logger *slog.Logger
	// MaxPipesPerConnection bounds the pipes on a connection at once
	// (0: 8).
	MaxPipesPerConnection int
	// MaxPipesPerConnectionLifetime bounds the pipes a connection carries
	// over its life (0: unlimited).
	MaxPipesPerConnectionLifetime int
	// MaxConnectionAge stops giving pipes to a connection this old (0:
	// unlimited).
	MaxConnectionAge time.Duration
}

// ConnPool shares underlying connections between pipes, for adapters
// that carry several pipes over one connection (HTTP/2 and HTTP/3 request
// streams, QUIC streams). A new pipe goes to the open
// connection with the most room within the limits, else to a new one; a
// connection that reached its lifetime limits takes no new pipe and is
// closed once its last pipe ends. The pipes of one connection get one
// fate group: they fail together and are never counted as independent
// paths. The zero value with Dial set is ready; it is safe for concurrent
// use.
type ConnPool[C comparable] struct {
	lastDial time.Time
	// Dial opens an underlying connection. If C has a Context() context.Context
	// method, its context bounds the connection lifetime.
	Dial func(ctx context.Context) (C, error)
	// Close closes a connection the pool retired once no pipe uses it.
	Close func(C)
	// Traffic reads lifetime connection bytes for the policy view. It runs
	// outside the pool lock and must return promptly. Nil leaves bytes unknown.
	Traffic  func(C) (sent, received uint64)
	recheck  *time.Timer // asks the policy again after its Recheck
	ended    sync.Cond   // signalled under mu when the decide goroutine ends; L is mu, set by the first wait
	observed []C
	conns    []*pooledConn[C]
	dials    []*poolDial[C] // dials of Get under way, oldest first; the growth dials count as connections against the decision
	// PoolLimits bound the use of each connection; set them before the
	// first Get.
	PoolLimits
	view     ConnectionView     // owned by the decide goroutine: what the policy is asked about
	next     ConnectionDecision // owned by the decide goroutine: the decision being asked for
	dec      ConnectionDecision
	failures int
	mu       sync.Mutex
	closed   bool
	pending  bool // under mu: an event came that no decision looked at yet
	asking   bool // under mu: the decide goroutine runs
}

// poolDial is a dial of Get under way. A growth dial counts in
// PoolView.Dialing and toward the size a decision's Count is compared
// with, and a decision that shrinks the pool cancels it; a dial on demand
// (demand: no connection had room) does neither.
type poolDial[C comparable] struct {
	done      chan struct{}
	waiters   map[*reservation[C]]struct{}
	err       error
	cancel    context.CancelFunc
	cancelled bool // under mu: by a decision
	demand    bool
}

type reservation[C comparable] struct {
	done  <-chan struct{}
	dial  *poolDial[C]
	lease *Lease[C]
}

// takeMode is what take does when the policy and the connections disagree.
type takeMode uint8

const (
	// takeByPolicy dials first when the policy wants another connection.
	takeByPolicy takeMode = iota
	// takeRoomOnly leases a connection with room, else nothing.
	takeRoomOnly
	// takeOrDemand leases a connection with room, else dials on demand.
	takeOrDemand
)

type pooledConn[C comparable] struct {
	ended   <-chan struct{}
	born    time.Time
	idle    time.Time // when its last pipe ended; zero until one did
	c       C
	fate    uint64
	active  int
	total   int
	retired bool
}

// Lease is one pipe's use of a pooled connection; the adapter releases it
// when the pipe ends.
type Lease[C comparable] struct {
	// Conn is the connection to open the pipe on.
	Conn C
	p    *ConnPool[C]
	pc   *pooledConn[C]
	// FateGroup is the connection's fate group (set it as the zmux.PipeIO's).
	FateGroup uint64
	// Liveness is the pool policy in force when this pipe was leased.
	Liveness zmux.PipeLiveness
	once     sync.Once
}

func (p *ConnPool[C]) leaseLocked(pc *pooledConn[C]) *Lease[C] {
	return &Lease[C]{Conn: pc.c, p: p, pc: pc, FateGroup: pc.fate, Liveness: p.dec.Liveness}
}

// Release ends the lease when its pipe ended; the last lease of a retired
// connection closes it. Release is idempotent.
func (l *Lease[C]) Release() { l.once.Do(func() { l.p.release(l.pc) }) }

// Retire stops giving new pipes to the lease's connection (for example
// after it failed); it closes once its pipes are released.
func (l *Lease[C]) Retire() { l.p.retire(l.pc) }

var errPoolClosed = errors.New("zmux: carrier pool closed")

// Get returns a lease on a connection with room, dialling one when none
// has; the dial runs outside the pool's lock. The lease is non-nil exactly
// when the error is nil.
//
// A dial Get makes because no connection has room is on demand: the pool
// reserves its room for concurrent callers and cancels it when the last
// caller leaves. Only policy growth dials count toward the decision's
// Count and Dialing, and only those dials can be cancelled by shrinking.
func (p *ConnPool[C]) Get(ctx context.Context) (*Lease[C], error) {
	mode := takeByPolicy
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		l, r, err := p.take(ctx, mode)
		if err != nil || l != nil {
			return l, err
		}
		l, err = p.await(ctx, r)
		if err != nil && ctx.Err() == nil && !errors.Is(err, errPoolClosed) {
			// Room may have become available during the failed dial.
			if fallback, _, _ := p.take(ctx, takeRoomOnly); fallback != nil {
				return fallback, nil
			}
		}
		if err != nil || l != nil {
			return l, err
		}
		mode = takeOrDemand // growth cancelled by a smaller count
	}
}

// await withdraws just this reservation on cancellation. The last caller
// owns cleanup until the outstanding dial returns.
func (p *ConnPool[C]) await(ctx context.Context, r *reservation[C]) (*Lease[C], error) {
	pd := r.dial
	select {
	case <-pd.done:
	case <-ctx.Done():
		p.mu.Lock()
		delete(pd.waiters, r)
		last := len(pd.waiters) == 0
		if last {
			p.dropDial(pd)
			pd.cancel()
		}
		l := r.lease
		p.mu.Unlock()
		if l != nil {
			l.Release()
		}
		if last {
			<-pd.done
		}
		return nil, ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		if r.lease != nil {
			r.lease.Release()
		}
		return nil, err
	}
	return r.lease, pd.err
}

// dial commits all surviving reservations together before the policy
// can shrink the pool or another caller can use their room.
func (p *ConnPool[C]) dial(ctx context.Context, pd *poolDial[C]) {
	defer close(pd.done)
	var c C
	err := ctx.Err()
	if err == nil {
		c, err = p.Dial(ctx)
	}
	var pc *pooledConn[C]
	var lifetime context.Context
	if err == nil {
		var b [8]byte
		_, _ = rand.Read(b[:])
		pc = &pooledConn[C]{c: c, fate: binary.BigEndian.Uint64(b[:])&varint.MaxVarint | 1, born: time.Now()}
		if conn, ok := any(c).(interface{ Context() context.Context }); ok {
			lifetime = conn.Context()
			if lifetime != nil {
				pc.ended = lifetime.Done()
				err = context.Cause(lifetime)
			}
		}
	}
	p.mu.Lock()
	p.dropDial(pd)
	switch {
	case p.closed:
		pd.err = errPoolClosed
	case pd.cancelled || len(pd.waiters) == 0:
	case err != nil:
		p.failures++
		pd.err = err
	default:
		for r := range pd.waiters {
			select {
			case <-r.done:
			default:
				r.lease = p.leaseLocked(pc)
				pc.active++
			}
		}
		if pc.active != 0 {
			pc.total = pc.active
			p.failures = 0
			p.retireLocked(pc)
			p.conns = append(p.conns, pc)
			p.unlockChanged()
			if pc.ended != nil {
				context.AfterFunc(lifetime, func() { p.retire(pc) })
			}
			return
		}
	}
	p.unlockChanged()
	if pc != nil && p.Close != nil {
		p.Close(c)
	}
}

func (p *ConnPool[C]) dropDial(pd *poolDial[C]) {
	if i := slices.Index(p.dials, pd); i >= 0 {
		p.dials = slices.Delete(p.dials, i, i+1)
	}
}

func (p *ConnPool[C]) maxActive() int {
	if p.MaxPipesPerConnection > 0 {
		return p.MaxPipesPerConnection
	}
	return 8
}

// take leases the open connection with the most room, if any, unless the
// policy asks for a new connection first.
func (p *ConnPool[C]) take(ctx context.Context, mode takeMode) (*Lease[C], *reservation[C], error) {
	done := ctx.Done()
	for {
		p.mu.Lock()
		open := 0
		if p.closed {
			p.mu.Unlock()
			return nil, nil, errPoolClosed
		}
		var best *pooledConn[C]
		var idle []C
		live := p.conns[:0]
		for _, pc := range p.conns {
			p.retireLocked(pc)
			if pc.retired && pc.active == 0 {
				idle = append(idle, pc.c)
				continue
			}
			live = append(live, pc)
			if pc.retired {
				continue
			}
			open++
			if p.room(pc) <= 0 {
				continue
			}
			if best == nil || p.room(pc) > p.room(best) {
				best = pc
			}
		}
		clear(p.conns[len(live):])
		p.conns = live
		// Closing expired members can reenter Get. Publish no reservation
		// until the dial can start, and recheck room after callbacks.
		if len(idle) == 0 || p.Close == nil {
			l, r := p.takeLocked(ctx, done, best, open, mode)
			return l, r, nil
		}
		p.mu.Unlock()
		for _, c := range idle {
			p.Close(c)
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
}

func (p *ConnPool[C]) takeLocked(ctx context.Context, done <-chan struct{}, best *pooledConn[C], open int, mode takeMode) (*Lease[C], *reservation[C]) {
	var lease *Lease[C]
	var r *reservation[C]
	var start func()
	// Pending demand counts only for spreading reservations. Policy
	// accounting and shrink decisions still exclude it.
	spread := mode == takeByPolicy && p.Policy != nil && p.dueLocked(time.Now(), open+len(p.dials))
	if best != nil && !spread {
		best.active++
		best.total++
		p.retireLocked(best)
		lease = p.leaseLocked(best)
	} else if mode != takeRoomOnly {
		var pd *poolDial[C]
		if best == nil && !spread {
			capacity := p.room(&pooledConn[C]{})
			for _, pending := range p.dials {
				if pending.demand && len(pending.waiters) < capacity {
					pd = pending
					capacity = len(pd.waiters)
				}
			}
		}
		if pd == nil {
			if best == nil {
				// Each reservation withdraws independently, including the first.
				ctx = context.WithoutCancel(ctx)
			}
			dialCtx, cancel := context.WithCancel(ctx)
			pd = &poolDial[C]{
				cancel: cancel, demand: best == nil,
				done: make(chan struct{}), waiters: make(map[*reservation[C]]struct{}),
			}
			p.dials = append(p.dials, pd)
			p.lastDial = time.Now()
			start = func() { defer cancel(); p.dial(dialCtx, pd) }
		}
		r = &reservation[C]{done: done, dial: pd}
		pd.waiters[r] = struct{}{}
	}
	p.unlockChanged()
	if start != nil {
		go start()
	}
	return lease, r
}

func (p *ConnPool[C]) room(pc *pooledConn[C]) int {
	r := p.maxActive() - pc.active
	if m := p.MaxPipesPerConnectionLifetime; m > 0 {
		r = min(r, m-pc.total)
	}
	return r
}

// retireLocked also observes an end whose callback has not run yet.
func (p *ConnPool[C]) retireLocked(pc *pooledConn[C]) {
	select {
	case <-pc.ended:
		pc.retired = true
	default:
	}
	if m := p.MaxPipesPerConnectionLifetime; m > 0 && pc.total >= m {
		pc.retired = true
	}
	if a := p.MaxConnectionAge; a > 0 && time.Since(pc.born) >= a {
		pc.retired = true
	}
}

func (p *ConnPool[C]) release(pc *pooledConn[C]) {
	p.mu.Lock()
	pc.active--
	if pc.active == 0 {
		pc.idle = time.Now()
	}
	p.retireLocked(pc)
	var idle []C
	for _, x := range slices.Backward(p.conns) {
		if (x.retired || p.closed) && x.active == 0 && p.drop(x) {
			idle = append(idle, x.c)
		}
	}
	p.unlockChanged()
	if p.Close != nil {
		for _, c := range idle {
			p.Close(c)
		}
	}
}

// RetireConn retires connection c (for example when it failed): it takes
// no new pipe and closes once its pipes are released.
func (p *ConnPool[C]) RetireConn(c C) {
	p.mu.Lock()
	var pc *pooledConn[C]
	for _, x := range p.conns {
		if x.c == c {
			pc = x
		}
	}
	p.mu.Unlock()
	if pc != nil {
		p.retire(pc)
	}
}

func (p *ConnPool[C]) retire(pc *pooledConn[C]) {
	p.mu.Lock()
	if !pc.retired {
		p.askSoonLocked()
	}
	pc.retired = true
	done := pc.active == 0
	if done {
		done = p.drop(pc)
	}
	p.mu.Unlock()
	if done && p.Close != nil {
		p.Close(pc.c)
	}
}

func (p *ConnPool[C]) drop(pc *pooledConn[C]) bool {
	for i, x := range p.conns {
		if x == pc {
			copy(p.conns[i:], p.conns[i+1:])
			p.conns[len(p.conns)-1] = nil
			p.conns = p.conns[:len(p.conns)-1]
			return true
		}
	}
	return false
}

// Shutdown retires every connection: idle ones close now, the others when
// their last pipe ends; Get fails afterwards. It also waits for a look
// of Policy under way, so that neither Policy.Decide nor DecisionRejected
// is called after it returns; a pool must be shut down when it is no
// longer used, or its connections and the recheck timer outlive it.
// Shutdown must not be called from Policy.Decide, DecisionRejected, or a
// Close the pool calls for a connection a decision retired, which it
// would wait for: start it on its own goroutine there.
func (p *ConnPool[C]) Shutdown() {
	p.mu.Lock()
	p.closed = true
	for _, pd := range p.dials {
		pd.cancel()
	}
	if p.recheck != nil {
		p.recheck.Stop()
	}
	p.awaitIdleLocked()
	var idle []C
	for _, pc := range p.conns {
		pc.retired = true
		if pc.active == 0 {
			idle = append(idle, pc.c)
		}
	}
	p.conns = keepActive(p.conns)
	p.mu.Unlock()
	if p.Close != nil {
		for _, c := range idle {
			p.Close(c)
		}
	}
}

func keepActive[C comparable](cs []*pooledConn[C]) []*pooledConn[C] {
	out := cs[:0]
	for _, pc := range cs {
		if pc.active > 0 {
			out = append(out, pc)
		}
	}
	clear(cs[len(out):])
	return out
}

// recheckNow asks the policy again when nothing else did within the last
// decision's Recheck; the decide goroutine applies the answer.
func (p *ConnPool[C]) recheckNow() {
	p.mu.Lock()
	p.unlockChanged()
}

// awaitIdleLocked waits until the decide goroutine has ended; under mu,
// which the wait releases meanwhile.
func (p *ConnPool[C]) awaitIdleLocked() {
	if p.ended.L == nil {
		p.ended.L = &p.mu
	}
	for p.asking {
		p.ended.Wait()
	}
}

// askSoonLocked asks the policy for another decision on the decide
// goroutine, started when none runs; events that come while a decision is
// under way coalesce into one more look. Under mu.
func (p *ConnPool[C]) askSoonLocked() {
	if p.Policy == nil || p.closed {
		return
	}
	p.pending = true
	if !p.asking {
		p.asking = true
		go p.decideLoop()
	}
}

// decideLoop asks the policy while events are pending, one decision at a
// time and outside mu (the policy is host code and may call back into the
// pool), applies each decision, closes the idle connections it retired
// and ends when nothing is pending, so that an idle pool holds no
// goroutine.
func (p *ConnPool[C]) decideLoop() {
	for {
		p.mu.Lock()
		if !p.pending || p.closed {
			p.asking = false
			p.ended.Broadcast()
			p.mu.Unlock()
			return
		}
		err := p.askLocked()
		var idle []C
		for _, x := range slices.Backward(p.conns) {
			p.retireLocked(x)
			if x.retired && x.active == 0 && p.drop(x) {
				idle = append(idle, x.c)
			}
		}
		p.mu.Unlock()
		if err != nil {
			poolhost.ReportRejected(p.Logger, p.DecisionRejected, err)
		}
		if p.Close != nil {
			for _, c := range idle {
				p.Close(c)
			}
		}
	}
}

// askLocked asks the policy, outside mu, and applies its decision; on the
// decide goroutine, under mu.
func (p *ConnPool[C]) askLocked() error {
	p.pending = false
	now := time.Now()
	v := &p.view
	v.Failures, v.Members, v.Dialing = p.failures, v.Members[:0], p.growthDialsLocked()
	v.SinceLastDial = -1
	if !p.lastDial.IsZero() {
		v.SinceLastDial = now.Sub(p.lastDial)
	}
	for _, pc := range p.conns {
		// A retired connection is reported, not usable, until it closes.
		p.retireLocked(pc)
		m := ConnectionMember{FateGroup: pc.fate, Age: now.Sub(pc.born), Pipes: pc.active,
			Usable: !pc.retired && p.room(pc) > 0}
		m.Idle = p.idleLocked(pc, now)
		v.Members = append(v.Members, m)
		if p.Traffic != nil {
			p.observed = append(p.observed, pc.c)
		}
	}
	p.mu.Unlock()
	for i, conn := range p.observed {
		poolhost.Safe(p.Logger, "ConnPool.Traffic", func() {
			v.Members[i].BytesSent, v.Members[i].BytesReceived = p.Traffic(conn)
		})
	}
	clear(p.observed)
	p.observed = p.observed[:0]
	err := p.next.ask(p.Policy, v)
	p.mu.Lock()
	if err != nil {
		p.next = ConnectionDecision{RetireConnections: p.next.RetireConnections[:0]}
	}
	p.dec, p.next = p.next, p.dec
	if r := p.dec.recheckAfter(); !p.closed {
		if p.recheck == nil {
			p.recheck = time.AfterFunc(r, p.recheckNow)
		} else {
			p.recheck.Reset(r)
		}
	}
	for _, id := range p.dec.RetireConnections {
		for _, pc := range p.conns {
			if pc.fate == id && !pc.retired {
				pc.retired = true
			}
		}
	}
	p.trimLocked(now)
	return err
}

// trimLocked shrinks the pool to the decision's Count, the connections
// not retired and the growth dials under way together: it cancels the
// growth dials first, the most recently started first, then retires connections, the
// longest idle first (one carrying pipes is idle 0), ties broken by the
// fewest pipes, the least age, then the highest fate group. A retired
// connection takes no new pipe, no longer counts and closes once its last
// pipe ends. The connections RetireConnections names are retired already.
func (p *ConnPool[C]) trimLocked(now time.Time) {
	if p.dec.Count <= 0 {
		return
	}
	var live []*pooledConn[C]
	var ms []poolhost.Member
	for _, pc := range p.conns {
		p.retireLocked(pc)
		if !pc.retired {
			live = append(live, pc)
			ms = append(ms, poolhost.Member{Key: pc.fate, Idle: p.idleLocked(pc, now), Pipes: pc.active, Age: now.Sub(pc.born)})
		}
	}
	cancel, retire := poolhost.Plan(p.growthDialsLocked(), ms, p.dec.Count)
	for i := len(p.dials) - 1; i >= 0 && cancel > 0; i-- {
		if pd := p.dials[i]; !pd.demand {
			p.dials = slices.Delete(p.dials, i, i+1)
			pd.cancelled = true
			pd.cancel()
			cancel--
		}
	}
	for _, i := range retire {
		live[i].retired = true
	}
}

// idleLocked is PoolMember.Idle of a connection.
func (p *ConnPool[C]) idleLocked(pc *pooledConn[C], now time.Time) time.Duration {
	if pc.active > 0 {
		return 0
	}
	since := pc.idle
	if since.IsZero() {
		since = pc.born
	}
	return now.Sub(since)
}

// growthDialsLocked counts the growth dials under way.
func (p *ConnPool[C]) growthDialsLocked() int {
	n := 0
	for _, pd := range p.dials {
		if !pd.demand {
			n++
		}
	}
	return n
}

// dueLocked reports whether the decision asks for another connection now.
func (p *ConnPool[C]) dueLocked(now time.Time, open int) bool {
	return open < p.dec.Count && (p.lastDial.IsZero() || now.Sub(p.lastDial) >= p.dec.DialAfter)
}

// unlockChanged schedules a policy look for the change just made.
func (p *ConnPool[C]) unlockChanged() {
	p.askSoonLocked()
	p.mu.Unlock()
}
