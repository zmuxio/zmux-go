package zmux

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

func TestCarrierLivenessDefaultsAreAppliedToJoin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		pio, err := e.pipeDialer()(ctx)
		if err != nil {
			t.Fatal(err)
		}
		pio.Liveness = PipeLiveness{ProbeInterval: 2 * time.Second, ProbeJitter: -1}
		p, err := e.client.AddPipe(ctx, pio, PipeOptions{Liveness: Set(PipeLiveness{ProbeInterval: 3 * time.Second})})
		if err != nil {
			t.Fatal(err)
		}
		got, _ := p.Options().Liveness.get()
		if want := (PipeLiveness{ProbeInterval: 3 * time.Second, ProbeJitter: -1}); got != want {
			t.Fatalf("pipe liveness %+v, want %+v", got, want)
		}
	})
}

func TestSplitReplacementRequiresCurrentReceiveRecord(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const hold = 5 * time.Second
		clk, cc, sc := fakeConfigs(func(c *Config) {
			c.Multipath.StabilityPolicy.HoldFor = Set(hold)
			c.Timeouts.JoinTimeout = time.Minute
			c.Multipath.SteadyAttachments = 6
			c.Scheduling.Liveness.ProbeInterval = -1
			c.Scheduling.Liveness.StandbyProbe = -1
			c.Scheduling.Liveness.ProbeJitter = -1
			c.Scheduling.Liveness.KeepAlivePeriod = -1
		})
		e := newMemMPEnv(t, cc, sc)
		cleanupFakeMPEnv(t, e, clk)
		old := testMember(t, e, "old", Send, Receive)
		tx := testChange(t, e.client, []MemberSpec{testMemberSpec("replacement", Send, Receive)}, old.Member)
		replacement := startTestMember(t, tx, testMemberOpener(e))
		rx, _ := e.client.Pipe(replacement.Pipes[1])
		txPeer, _ := e.server.Pipe(replacement.Pipes[1])
		// A pending commit probes the send half. Its redundant ACK can arrive
		// on rx, where any record after Revalidate would be fresh proof.
		// Exercise that route by ranking the old return path last.
		oldPeer, _ := e.server.Pipe(old.Pipes[1])
		if err := oldPeer.Update(PipeUpdate{SendPriority: Set(uint64(1))}); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Commit(); !errors.Is(err, ErrChangePending) || controllerReason(err) != BlockStability {
			t.Fatalf("before send proof: %v", err)
		}
		advanceClock(clk, hold/2)
		send, _ := e.client.Pipe(replacement.Pipes[0])
		if h, ok := send.Health(); !ok || h.Send.Proof != PipeHealthProofProbe {
			t.Fatalf("missing send proof before receive revalidation: %+v", h)
		}
		first, ok := rx.Health()
		if !ok || first.Receive.Proof != PipeHealthProofRecord || first.AttachedAt.IsZero() ||
			!first.Receive.StableSince.Equal(first.AttachedAt) || first.Receive.Settled {
			t.Fatalf("initial verified record: %+v", first)
		}
		if err := rx.Revalidate(); err != nil {
			t.Fatal(err)
		}
		// Confirmed but not yet stable: a stability wait, not a confirmation one.
		if _, err := tx.Commit(); !errors.Is(err, ErrChangePending) || controllerReason(err) != BlockStability {
			t.Fatalf("before settle: %v", err)
		}
		advanceClock(clk, hold)
		waiting, _ := rx.Health()
		if waiting.Receive.Proof != PipeHealthProofNone || waiting.Receive.Settled {
			t.Fatalf("prior receive proof survived revalidation: %+v", waiting)
		}
		if _, err := tx.Commit(); !errors.Is(err, ErrChangePending) {
			t.Fatalf("without current receive proof: %v", err)
		}
		if err := txPeer.Revalidate(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		proved, _ := rx.Health()
		// The record restores receive service after revalidation.
		if proved.Receive.Proof != PipeHealthProofRecord || !proved.Receive.StableSince.Equal(clk.Now()) || proved.Receive.Generation <= first.Receive.Generation || proved.Receive.Settled {
			t.Fatalf("fresh receive record: %+v", proved)
		}
		advanceClock(clk, hold-time.Microsecond)
		if _, err := tx.Commit(); !errors.Is(err, ErrChangePending) {
			t.Fatalf("before the recovered receive direction settles: %v", err)
		}
		advanceClock(clk, time.Microsecond)
		result, err := tx.Commit()
		if err != nil || len(result.Draining) != 1 || result.Draining[0] != old.Member || result.Capacity.Covered != Both {
			sendHealth, _ := send.Health()
			stats, _ := send.Stats()
			t.Fatalf("replacement commit: %+v, %v, send health %+v, probes %d/%d", result, err, sendHealth,
				stats.PingsAnswered, stats.PingsSent)
		}
	})
}

func TestAttemptIDExhaustionDoesNotCallOpener(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, sc := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		e := newMemMPEnv(t, cc, sc)
		cleanupFakeMPEnv(t, e, clk)
		tx := testChange(t, e.client, []MemberSpec{testMemberSpec("candidate", Both)})
		e.client.locked(func() { e.client.nextAttempt = ^AttemptID(0) })
		attempt, err := tx.StartMember(0, func(context.Context, OpenRequest) ([]PipeIO, error) {
			t.Error("exhausted ID space invoked the opener")
			return nil, ErrAttemptIDExhausted
		})
		if attempt != nil || !errors.Is(err, ErrAttemptIDExhausted) {
			t.Fatalf("attempt %v, error %v", attempt, err)
		}
	})
}

// A replacement batch whose drained member leaves the session on its own
// (its attachment aborts) before the commit still commits: the old member
// is already retired, and failing the batch would roll back and drain the
// confirmed replacement that fills its slot.
func TestReplacementCommitsWhenDrainedMemberAlreadyLeft(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const hold = 5 * time.Second
		clk, cc, sc := fakeConfigs(func(c *Config) {
			c.Multipath.StabilityPolicy.HoldFor = Set(hold)
			c.Timeouts.JoinTimeout = time.Minute
			c.Timeouts.MaxIdleTimeout = -1
		})
		e := newMemMPEnv(t, cc, sc)
		cleanupFakeMPEnv(t, e, clk)
		old := testMember(t, e, "old", Both)
		tx := testChange(t, e.client, []MemberSpec{testMemberSpec("replacement", Both)}, old.Member)
		replacement := startTestMember(t, tx, testMemberOpener(e))
		dead, _ := e.client.Pipe(old.Pipes[0])
		if err := dead.Abort(); err != nil {
			t.Fatal(err)
		}
		advanceClock(clk, hold)
		if _, err := e.client.Membership().MemberOf(old.Pipes[0]); !errors.Is(err, ErrUnknownMember) {
			t.Fatalf("aborted member still indexed: %v", err)
		}
		result, err := tx.Commit()
		if err != nil || len(result.Draining) != 0 {
			t.Fatalf("commit after the drained member left: %+v, %v", result, err)
		}
		for _, m := range result.Capacity.Members {
			if m.ID == replacement.Member && (m.Draining || !m.Complete) {
				t.Fatalf("replacement not kept: %+v", m)
			}
		}
		if !slices.ContainsFunc(result.Capacity.Members, func(m MemberSnapshot) bool { return m.ID == replacement.Member }) {
			t.Fatalf("replacement gone: %+v", result.Capacity.Members)
		}
	})
}
