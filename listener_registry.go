package zmux

import (
	"context"
	"hash/maphash"
	"slices"
	"sync"
	"time"
)

// Session IDs remain stable over locator rotations. Each locator has its
// own index shard so a lookup needs only the locator on the wire.
const registryShards = 64

type sessionRegistry struct {
	live [registryShards]liveShard
	loc  [registryShards]locatorShard
	seed maphash.Seed
}

type liveShard struct {
	sessions map[*Conn]*sessionTicket // under mu
	mu       sync.Mutex
}

type locatorShard struct {
	// Every locator names the ticket of its session. An offer enters its
	// locator before a peer can see it; the session takes it over when it
	// registers.
	tickets map[string]*sessionTicket // under mu
	mu      sync.RWMutex
}

// A sessionTicket is a new session's one place in the registry, from the
// offer that presents its locator (or its registration, without one) to
// publication or refusal. Join and lane waiters wait on it once and take
// the session with the result.
type sessionTicket struct {
	sh   *locatorShard // the presented locator's shard; nil without one
	key  string
	done chan struct{} // closed once resolved
	mu   sync.Mutex
	c    *Conn // the session, once registered (mu)
	err  error // a registered session's refusal (mu, final once done)
	over bool  // resolved (mu)
}

// ticketState is what a waiter reads of a ticket.
type ticketState uint8

const (
	ticketPending   ticketState = iota // presenting or registered, unpublished
	ticketPublished                    // c is published
	ticketRefused                      // c refused itself (err)
	ticketDropped                      // the presentation ended without a session
)

// ticketView is one read of a ticket: conn is the session for
// ticketPublished and ticketRefused, err the refusal for ticketRefused.
type ticketView struct {
	conn  *Conn
	err   error
	state ticketState
}

// presented enters the ticket of the locator k, which an offer is about
// to present.
func (r *sessionRegistry) presented(k string) *sessionTicket {
	t := &sessionTicket{key: k, done: make(chan struct{})}
	if k == "" {
		return t
	}
	sh := r.index(k)
	t.sh = sh
	sh.mu.Lock()
	if sh.tickets == nil {
		sh.tickets = make(map[string]*sessionTicket)
	}
	sh.tickets[k] = t
	sh.mu.Unlock()
	return t
}

func (t *sessionTicket) conn() *Conn {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.c
}

// state reads the ticket with the session it names.
func (t *sessionTicket) state() ticketView {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case !t.over:
		return ticketView{conn: t.c, state: ticketPending}
	case t.c == nil:
		return ticketView{state: ticketDropped}
	case t.err != nil:
		return ticketView{conn: t.c, err: t.err, state: ticketRefused}
	}
	return ticketView{conn: t.c, state: ticketPublished}
}

// drop ends a presentation that no session registered; a registered
// session's ticket is resolved by its publication or refusal.
func (t *sessionTicket) drop() {
	if t.resolve(nil, false) && t.sh != nil {
		t.sh.mu.Lock()
		if t.sh.tickets[t.key] == t {
			delete(t.sh.tickets, t.key)
		}
		t.sh.mu.Unlock()
	}
}

// reject resolves a registered session's ticket as refused.
func (t *sessionTicket) reject() {
	if t != nil {
		t.resolve(errRefused, true)
	}
}

// resolve ends the ticket once: registered says whether it is the
// session's (publication or refusal) or the presentation's to end.
func (t *sessionTicket) resolve(err error, registered bool) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.over || (t.c != nil) != registered {
		return false
	}
	t.over, t.err = true, err
	close(t.done)
	return true
}

// wait waits once for the ticket's resolution, up to timer, ctx, stop or
// end (nil: none).
func (t *sessionTicket) wait(ctx context.Context, timer <-chan time.Time, stop, end <-chan struct{}) ticketView {
	select {
	case <-t.done:
		return t.state()
	case <-timer:
	case <-ctx.Done():
	case <-stop:
	case <-end:
	}
	return ticketView{state: ticketPending}
}

// joinTarget is the ticket a Join's locator names, nil if none.
func (r *sessionRegistry) joinTarget(k string) *sessionTicket {
	sh := r.index(k)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.tickets[k]
}

func (r *sessionRegistry) owner(c *Conn) *liveShard {
	return &r.live[uint64(c.id)%registryShards]
}

func (r *sessionRegistry) index(k string) *locatorShard {
	return &r.loc[maphash.String(r.seed, k)%registryShards]
}

// lookup is the registered session k names, nil if none.
func (r *sessionRegistry) lookup(k string) *Conn {
	if t := r.joinTarget(k); t != nil {
		return t.conn()
	}
	return nil
}

// bind points k at the ticket of its registered session c.
func (r *sessionRegistry) bind(c *Conn, t *sessionTicket, k string) {
	sh := r.index(k)
	sh.mu.Lock()
	if sh.tickets == nil {
		sh.tickets = make(map[string]*sessionTicket)
	}
	sh.tickets[k] = t
	sh.mu.Unlock()
	if !slices.Contains(c.lstLocs, k) {
		c.lstLocs = append(c.lstLocs, k)
	}
}

func (r *sessionRegistry) unbind(c *Conn, k string) {
	sh := r.index(k)
	sh.mu.Lock()
	if t := sh.tickets[k]; t != nil && t.conn() == c {
		delete(sh.tickets, k)
	}
	sh.mu.Unlock()
}

// register makes c the session of t, the ticket its bootstrap presented
// (nil: none), and returns the ticket. Publication or refusal resolves
// it; Join and lane waiters take c with that result.
func (l *Listener) register(c *Conn, t *sessionTicket, locator []byte) *sessionTicket {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.stopCtx.Err() != nil {
		return nil
	}
	if t == nil {
		t = &sessionTicket{done: make(chan struct{})}
	}
	r := &l.registry
	sh := r.owner(c)
	sh.mu.Lock()
	if sh.sessions == nil {
		sh.sessions = make(map[*Conn]*sessionTicket)
	}
	t.mu.Lock()
	t.c = c
	t.mu.Unlock()
	sh.sessions[c] = t
	if len(locator) > 0 {
		r.bind(c, t, string(locator))
	}
	sh.mu.Unlock()
	return t
}

// publish resolves the ticket of c and makes the session eligible for
// Shutdown in the same transition. Writers hold both the session lock
// and the live shard.
func (r *sessionRegistry) publish(c *Conn) bool {
	sh := r.owner(c)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	t, ok := sh.sessions[c]
	return ok && t.resolve(nil, true)
}

func (r *sessionRegistry) snapshot(publishedOnly bool) (cs []*Conn) {
	for i := range r.live {
		sh := &r.live[i]
		sh.mu.Lock()
		for c, t := range sh.sessions {
			if !publishedOnly || t.state().state == ticketPublished {
				cs = append(cs, c)
			}
		}
		sh.mu.Unlock()
	}
	return cs
}

// sessionClosed detaches the membership under its shard, then drops epoch
// locators independently.
func (l *Listener) sessionClosed(c *Conn) {
	c.unregister.Do(func() {
		r := &l.registry
		locs := r.detach(c)
		for _, k := range locs {
			r.unbind(c, k)
		}
		if c.inSusp.Load() {
			l.suspMu.Lock()
			l.dropSuspended(c)
			l.suspMu.Unlock()
		}
	})
}

func (l *Listener) addLocator(c *Conn, loc []byte) {
	r := &l.registry
	sh := r.owner(c)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if t, ok := sh.sessions[c]; ok && l.stopCtx.Err() == nil {
		r.bind(c, t, string(loc))
	}
}

func (l *Listener) removeLocator(c *Conn, loc []byte) {
	r := &l.registry
	sh := r.owner(c)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	k := string(loc)
	r.unbind(c, k)
	c.lstLocs = slices.DeleteFunc(c.lstLocs, func(x string) bool { return x == k })
}

// detach removes membership before index cleanup. A later binding of a
// locator can safely race its former owner's unbind.
func (r *sessionRegistry) detach(c *Conn) []string {
	sh := r.owner(c)
	sh.mu.Lock()
	delete(sh.sessions, c)
	locs := c.lstLocs
	c.lstLocs = nil
	sh.mu.Unlock()
	return locs
}
