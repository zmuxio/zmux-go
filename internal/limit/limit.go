// Package limit guards host reservations and refunds.
package limit

import (
	"context"
	"errors"
)

// Limiter is the reservation contract shared by datagrams and relays.
type Limiter interface {
	// Acquire waits until it can grant. When ctx ends it returns the
	// cancellation and nothing is taken in net; an error takes nothing
	// and fails the operation that asked.
	Acquire(ctx context.Context, minBytes, maxBytes int64) (int64, error)
	// TryAcquire grants without blocking, or returns 0 with the reason
	// and nothing taken.
	TryAcquire(minBytes, maxBytes int64) (int64, error)
	// Refund gives back n granted bytes that were not used. It is
	// best-effort, never blocks and is called from any goroutine; n <= 0
	// does nothing.
	Refund(n int64)
}

// Guard runs a host Limiter on the package's goroutines: a panic
// or an invalid grant (outside [minBytes, maxBytes]) in Acquire fails the
// operation (ErrFailed), in TryAcquire counts as nothing taken, and
// a panic in Refund is ignored; none ends the process. A positive invalid
// grant is refunded.
type Guard struct{ L Limiter }

var ErrFailed = errors.New("zmux: the Limiter panicked or returned an invalid grant")

func Protect(l Limiter) Limiter {
	if l == nil {
		return nil
	}
	if _, ok := l.(Guard); ok {
		return l
	}
	return Guard{l}
}

// limitArgs normalizes a request: a positive maximum takes at least one
// byte and at most the maximum; ok is false when it takes nothing.
func limitArgs(minBytes, maxBytes int64) (int64, int64, bool) {
	if maxBytes <= 0 {
		return 0, 0, false
	}
	return min(max(minBytes, 1), maxBytes), maxBytes, true
}

func (g Guard) Acquire(ctx context.Context, minBytes, maxBytes int64) (n int64, err error) {
	minBytes, maxBytes, ok := limitArgs(minBytes, maxBytes)
	if !ok {
		return 0, nil
	}
	defer func() {
		if recover() != nil {
			n, err = 0, ErrFailed
		}
	}()
	n, err = g.L.Acquire(ctx, minBytes, maxBytes)
	if err != nil {
		if n > 0 {
			g.Refund(n)
			return 0, ErrFailed
		}
		return 0, err
	}
	if n < minBytes || n > maxBytes {
		g.Refund(n)
		return 0, ErrFailed
	}
	return n, nil
}

func (g Guard) TryAcquire(minBytes, maxBytes int64) (n int64, err error) {
	minBytes, maxBytes, ok := limitArgs(minBytes, maxBytes)
	if !ok {
		return 0, nil
	}
	defer func() {
		if recover() != nil {
			n, err = 0, ErrFailed
		}
	}()
	n, err = g.L.TryAcquire(minBytes, maxBytes)
	if n < 0 || n > 0 && (n < minBytes || n > maxBytes || err != nil) {
		g.Refund(n)
		return 0, ErrFailed
	}
	return n, err
}

func (g Guard) Refund(n int64) {
	if n <= 0 {
		return
	}
	defer func() { _ = recover() }()
	g.L.Refund(n)
}

// Police asks for n bytes all or nothing, without waiting: it reports
// whether the unit may pass and returns the grant to refund if it is then
// not used.
func (g Guard) Police(n int) (int64, bool) {
	if n <= 0 {
		return 0, true // an empty unit takes nothing
	}
	got, _ := g.TryAcquire(int64(n), int64(n))
	return got, got > 0
}
