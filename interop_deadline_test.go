//go:build zmux_interop

package zmux

import (
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

// An opener refusal handed over before the deadline keeps its reason even
// when the attempt is delayed after the handover and the deadline
// verdicts run before it goes on.
func TestOpenerRefusalHandedOverBeforeDeadlineVerdict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, client, server := fakeConfigs(func(*Config) {})
		env := newMemMPEnv(t, client, server)
		cleanupFakeMPEnv(t, env, clk)
		tx := testChange(t, env.client, []MemberSpec{testMemberSpec("", Both)})
		handed, resume := make(chan struct{}), make(chan struct{})
		hook := func(c *Conn) {
			if c == env.client {
				close(handed)
				<-resume
			}
		}
		testHookOpenerHandedOver.Store(&hook)
		defer testHookOpenerHandedOver.Store(nil)
		a, result := startHeldAttempt(t, tx)
		result <- errors.New("refused")
		<-handed
		// Both deadline verdicts run while the attempt waits.
		advanceClock(clk, latest(a.deadlineAt(), tx.deadline).Sub(clk.Now())+time.Second)
		close(resume)
		r, err := a.Wait(t.Context())
		if err != nil || r.Reason != ReasonDialFailed {
			t.Fatalf("result %+v, wait %v; want %s", r, err, ReasonDialFailed)
		}
	})
}
