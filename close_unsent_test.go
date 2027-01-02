package zmux

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// A close that gives up written data says how much, within its usual bound;
// one that sends everything returns nil.
func TestCloseReportsUnsent(t *testing.T) {
	queued := []byte("still queued")
	for _, tc := range []struct {
		name    string
		blocked bool // the carrier takes nothing
		write   bool
		finish  bool
		close   func(*Conn) error
		lost    bool
	}{
		{"blocked data", true, true, false, (*Conn).Close, true},
		{"blocked finish", true, false, true, (*Conn).Close, true},
		{"expired shutdown", true, true, true, func(c *Conn) error {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return c.Shutdown(ctx, 0, "")
		}, true},
		{"sent", false, true, true, (*Conn).Close, false},
		{"open stream, all sent", false, true, false, (*Conn).Close, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, b := net.Pipe()
				c, _ := pair(t, a, b, bubbleConfig(), bubbleConfig())
				synctest.Wait()
				st, err := c.OpenUni(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if tc.blocked {
					c.locked(func() { c.s.SetWritable(0, 0, false, c.clk.now()) })
				}
				want := uint64(0)
				if tc.write {
					if _, err = st.Write(queued); err != nil {
						t.Fatal(err)
					}
					if tc.lost {
						want = uint64(len(queued))
					}
				}
				if tc.finish {
					if err = st.Close(); err != nil {
						t.Fatal(err)
					}
				}
				synctest.Wait()
				start := time.Now()
				err = tc.close(c)
				if took := time.Since(start); took > closeLimit {
					t.Errorf("the close took %v", took)
				}
				for _, err := range []error{err, c.Close()} {
					e, ok := errors.AsType[*DrainError](err)
					if ok != tc.lost || errors.Is(err, ErrDrainIncomplete) != tc.lost || !tc.lost && err != nil {
						t.Fatalf("close: %v", err)
					}
					if ok && e.UnsentBytes != want {
						t.Errorf("%d bytes unsent, want %d", e.UnsentBytes, want)
					}
				}
				if n := c.Stats().UnsentBytes; n != want {
					t.Errorf("UnsentBytes %d, want %d", n, want)
				}
			})
		})
	}
}

// What the setters change or refuse is visible to the caller.
func TestEffectiveSettings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := bubbleConfig()
		cfg.Timeouts.MaxIdleTimeout = 20 * time.Second
		cfg.Scheduling.Liveness.KeepAlivePeriod = time.Minute
		a, b := net.Pipe()
		c, _ := pair(t, a, b, cfg, bubbleConfig())
		if got := c.Info().KeepAlivePeriod; got != 10*time.Second {
			t.Errorf("keep-alive period %v, want half the idle timeout", got)
		}
		if err := c.Tuning().SetLiveness(Liveness{KeepAlivePeriod: -1}); err != nil {
			t.Fatal(err)
		}
		if got := c.Info().KeepAlivePeriod; got != 0 {
			t.Errorf("keep-alive period %v when off", got)
		}
		st, err := c.OpenUni(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if err = st.SetScheduler(struct{ Scheduler }{}); !errors.Is(err, ErrInvalidConfig) || st.Scheduler() != nil {
			t.Errorf("invalid scheduler: %v, now %v", err, st.Scheduler())
		}
	})
}
