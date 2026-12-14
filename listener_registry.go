package zmux

import (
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
	sessions map[*Conn]bool // under mu
	mu       sync.Mutex
}

type pendingLocator struct {
	done        chan struct{}
	joinTimeout time.Duration
}

type locatorShard struct {
	sessions map[string]*Conn // under mu
	// pending: the Locators of sessions whose parameters went out before
	// they were registered (Listener.present); closed once registered or
	// dropped (under mu).
	pending map[string]pendingLocator
	mu      sync.RWMutex
}

// presented records k as the Locator of a session whose parameters go out
// before it is registered: a peer that read them may join before the
// session is registered, and its join waits (awaitPresented). The
// returned end, called once the session is registered or dropped, ends
// the wait; it is idempotent.
func (r *sessionRegistry) presented(k string, timeout time.Duration) func() {
	if k == "" {
		return func() {}
	}
	sh := r.index(k)
	done := make(chan struct{})
	sh.mu.Lock()
	if sh.pending == nil {
		sh.pending = make(map[string]pendingLocator)
	}
	sh.pending[k] = pendingLocator{done, timeout}
	sh.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			sh.mu.Lock()
			if sh.pending[k].done == done {
				delete(sh.pending, k)
			}
			sh.mu.Unlock()
			close(done)
		})
	}
}

// joinTarget snapshots the session and any pending registration together.
// Even before publication the target's join timeout is already known.
func (r *sessionRegistry) joinTarget(k string) (*Conn, pendingLocator) {
	sh := r.index(k)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.sessions[k], sh.pending[k]
}

func (r *sessionRegistry) owner(c *Conn) *liveShard {
	return &r.live[uint64(c.id)%registryShards]
}

func (r *sessionRegistry) index(k string) *locatorShard {
	return &r.loc[maphash.String(r.seed, k)%registryShards]
}

func (r *sessionRegistry) lookup(k string) *Conn {
	sh := r.index(k)
	sh.mu.RLock()
	defer sh.mu.RUnlock()
	return sh.sessions[k]
}

func (r *sessionRegistry) bind(c *Conn, k string) {
	sh := r.index(k)
	sh.mu.Lock()
	if sh.sessions == nil {
		sh.sessions = make(map[string]*Conn)
	}
	sh.sessions[k] = c
	sh.mu.Unlock()
	if !slices.Contains(c.lstLocs, k) {
		c.lstLocs = append(c.lstLocs, k)
	}
}

func (r *sessionRegistry) unbind(c *Conn, k string) {
	sh := r.index(k)
	sh.mu.Lock()
	if sh.sessions[k] == c {
		delete(sh.sessions, k)
	}
	sh.mu.Unlock()
}

func (l *Listener) register(c *Conn, locator []byte) bool {
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.stopCtx.Err() != nil {
		return false
	}
	r := &l.registry
	sh := r.owner(c)
	sh.mu.Lock()
	if sh.sessions == nil {
		sh.sessions = make(map[*Conn]bool)
	}
	sh.sessions[c] = false // provisional until backlog publication
	if len(locator) > 0 {
		r.bind(c, string(locator))
	}
	sh.mu.Unlock()
	return true
}

// publish marks an established bootstrap eligible for the Shutdown snapshot.
func (r *sessionRegistry) publish(c *Conn) bool {
	sh := r.owner(c)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if _, ok := sh.sessions[c]; !ok {
		return false
	}
	sh.sessions[c] = true
	return true
}
func (r *sessionRegistry) snapshot(publishedOnly bool) (cs []*Conn) {
	for i := range r.live {
		sh := &r.live[i]
		sh.mu.Lock()
		for c, published := range sh.sessions {
			if published || !publishedOnly {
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
	if _, ok := sh.sessions[c]; ok && l.stopCtx.Err() == nil {
		r.bind(c, string(loc))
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
