package seal

import (
	"container/list"
	"context"
	"fmt"
	"runtime"
	"sync"

	"github.com/zmuxio/zmux-go/seal/proto"
)

// HandshakeLimits bounds how many Establish replies compute at the same
// time: their key agreement, encryption and a KeySigner's signature. A
// reply holds a permit only for that computation, never while it waits for
// the host: the Gate, the AppDataSource, a Signer of the host's own, which
// bounds its own work, or a shaped delay. A reply without a permit waits
// for one in arrival order, as long as its handshake may last. Several
// servers in one process can share one limit.
type HandshakeLimits struct {
	mu                    sync.Mutex
	totalLimit, anonLimit int
	total, anon           int
	arrivals              uint64
	psk, anonymous        list.List // of *permitWait, in arrival order
}

type permitWait struct {
	granted chan struct{}
	arrival uint64
}

// NewHandshakeLimits sets the maximum number of concurrent replies and the
// share available for anonymous Hellos. It requires 0 <= anonymous < total.
func NewHandshakeLimits(total, anonymous int) (*HandshakeLimits, error) {
	if anonymous < 0 || anonymous >= total {
		return nil, fmt.Errorf("%w: NewHandshakeLimits(%d, %d): want 0 <= anonymous < total", proto.ErrInvalidConfig, total, anonymous)
	}
	return &HandshakeLimits{totalLimit: total, anonLimit: anonymous}, nil
}

// Protects only lazy initialization of each configuration's default limits.
var defaultHandshakeLimitsMu sync.Mutex

func (l *HandshakeLimits) queue(anonymous bool) *list.List {
	if anonymous {
		return &l.anonymous
	}
	return &l.psk
}

// acquire waits for a permit until ctx ends.
func (l *HandshakeLimits) acquire(ctx context.Context, anonymous bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w := &permitWait{granted: make(chan struct{})}
	l.mu.Lock()
	l.arrivals++
	w.arrival = l.arrivals
	q := l.queue(anonymous)
	e := q.PushBack(w)
	l.grantLocked()
	l.mu.Unlock()
	select {
	case <-w.granted:
		return nil
	case <-ctx.Done():
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	select {
	case <-w.granted:
		l.releaseLocked(anonymous)
	default:
		q.Remove(e)
	}
	return ctx.Err()
}

func (l *HandshakeLimits) release(anonymous bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.releaseLocked(anonymous)
}

func (l *HandshakeLimits) releaseLocked(anonymous bool) {
	l.total--
	if anonymous {
		l.anon--
	}
	l.grantLocked()
}

// grantLocked gives the free permits to the longest waiting replies.
// Anonymous ones beyond their share do not hold up the others.
func (l *HandshakeLimits) grantLocked() {
	for l.total < l.totalLimit {
		q, first := &l.psk, l.psk.Front()
		if e := l.anonymous.Front(); e != nil && l.anon < l.anonLimit &&
			(first == nil || e.Value.(*permitWait).arrival < first.Value.(*permitWait).arrival) {
			q, first = &l.anonymous, e
			l.anon++
		}
		if first == nil {
			return
		}
		l.total++
		close(q.Remove(first).(*permitWait).granted)
	}
}

func (c *ServerConfig) handshakeLimits() *HandshakeLimits {
	if c.HandshakeLimits != nil {
		return c.HandshakeLimits
	}
	defaultHandshakeLimitsMu.Lock()
	defer defaultHandshakeLimitsMu.Unlock()
	if c.defaultHandshakeLimits == nil {
		total := max(2, runtime.GOMAXPROCS(0))
		c.defaultHandshakeLimits = &HandshakeLimits{totalLimit: total, anonLimit: total/2 + total%2}
	}
	return c.defaultHandshakeLimits
}
