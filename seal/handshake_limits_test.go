package seal

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"testing"
	"testing/synctest"
)

// HoldPermit takes a permit of l and returns its release, for the external tests.
func (l *HandshakeLimits) HoldPermit(anonymous bool) (release func()) {
	_ = l.acquire(context.Background(), anonymous)
	return func() { l.release(anonymous) }
}

func TestDefaultHandshakeLimitsReservePSK(t *testing.T) {
	prev := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(prev)
	a, b := new(ServerConfig), new(ServerConfig)
	first, second := a.handshakeLimits(), b.handshakeLimits()
	if first == second || first != a.handshakeLimits() {
		t.Fatal("default limits must belong to their configuration")
	}
	if first.totalLimit != 2 || first.anonLimit != 1 {
		t.Fatalf("one Go processor: %d permits, %d for anonymous Hellos, want 2 and 1", first.totalLimit, first.anonLimit)
	}
}

// Replies wait in arrival order; anonymous ones beyond their share let the
// others pass, and one that gives up leaves the queue.
func TestHandshakePermitQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l, err := NewHandshakeLimits(2, 1)
		if err != nil {
			t.Fatal(err)
		}
		var order []string
		wait := func(ctx context.Context, name string, anonymous bool) <-chan error {
			done := make(chan error, 1)
			go func() {
				err := l.acquire(ctx, anonymous)
				if err == nil {
					order = append(order, name)
				}
				done <- err
			}()
			synctest.Wait()
			return done
		}
		granted := func(done <-chan error) {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		background := context.Background()
		granted(wait(background, "anon 1", true))
		anon2 := wait(background, "anon 2", true)
		granted(wait(background, "psk 1", false)) // the anonymous share is taken, this permit is not
		ctx, cancel := context.WithCancel(background)
		gone := wait(ctx, "gone", false)
		psk2 := wait(background, "psk 2", false)
		cancel()
		if err := <-gone; !errors.Is(err, context.Canceled) {
			t.Fatalf("abandoned wait: %v", err)
		}
		l.release(true)
		granted(anon2)
		l.release(false)
		granted(psk2)
		l.release(false)
		l.release(true)
		if want := []string{"anon 1", "psk 1", "anon 2", "psk 2"}; !slices.Equal(order, want) {
			t.Fatalf("order %q, want %q", order, want)
		}
		if l.total != 0 || l.anon != 0 || l.psk.Len() != 0 || l.anonymous.Len() != 0 {
			t.Fatalf("left over: %d permits, %d anonymous, %d and %d waiting", l.total, l.anon, l.psk.Len(), l.anonymous.Len())
		}
		// A permit granted while its wait ends is given back.
		ended, end := context.WithCancel(background)
		end()
		if err := l.acquire(ended, false); err == nil || l.total != 0 {
			t.Fatalf("ended context: %v, %d permits", err, l.total)
		}
	})
}
