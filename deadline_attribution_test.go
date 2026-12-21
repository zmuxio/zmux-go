package zmux

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// startHeldAttempt starts an attempt whose opener returns the error sent on
// the returned channel, and waits until the opener runs.
func startHeldAttempt(t *testing.T, tx *CapacityChange) (*Attempt, chan<- error) {
	t.Helper()
	called := make(chan struct{})
	result := make(chan error, 1)
	a, err := tx.StartMember(0, func(context.Context, OpenRequest) ([]PipeIO, error) {
		close(called)
		return nil, <-result
	})
	if err != nil {
		t.Fatal(err)
	}
	<-called
	return a, result
}

// An ending applied before the deadline verdict keeps its own reason, even
// when the clock is already past the deadline as it is processed.
func TestRefusalBeforeDeadlineVerdictKeepsReasonAndRetryAfter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(*Config) {})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		tx := testChange(t, env.client, []MemberSpec{testMemberSpec("", Both)})
		a, result := startHeldAttempt(t, tx)
		// No verdict has run: hold the attempt and batch timers so the clock alone is
		// past the deadline when the refusal is applied.
		env.client.locked(func() { a.deadlineTimer.Stop(); tx.deadlineTimer.Stop() })
		advanceClock(clk, a.deadlineAt().Sub(clk.Now())+time.Second)
		const retry = 3 * time.Second
		result <- &CarrierRetryError{RetryAfter: retry}
		r, err := a.Wait(t.Context())
		if err != nil || r.Reason != ReasonDialFailed || peerRetryDelay(r.Err) != retry {
			t.Fatalf("result %+v, wait %v; want %s with retry-after %v", r, err, ReasonDialFailed, retry)
		}
	})
}

// An ending applied after the deadline verdict is attributed to the deadline.
func TestFailureAfterDeadlineVerdictIsDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(*Config) {})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		tx := testChange(t, env.client, []MemberSpec{testMemberSpec("", Both)})
		a, result := startHeldAttempt(t, tx)
		advanceClock(clk, a.deadlineAt().Sub(clk.Now()))
		result <- &CarrierRetryError{RetryAfter: 3 * time.Second}
		r, err := a.Wait(t.Context())
		if err != nil || r.Reason != ReasonDeadline || !errors.Is(r.Err, context.DeadlineExceeded) {
			t.Fatalf("result %+v, wait %v; want %s", r, err, ReasonDeadline)
		}
	})
}
