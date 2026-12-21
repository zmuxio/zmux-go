package zmux

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/core"
)

const defaultHandshake = time.Duration(core.DefaultHandshakeTimeout)

// Inbound setup durations have one source, the listener limits: a session
// Config that sets HandshakeTimeout is refused where an inbound session
// would take it.
func TestInboundHandshakeTimeoutIsListeners(t *testing.T) {
	if _, err := NewListener(&ListenerConfig{Config: &Config{Timeouts: Timeouts{HandshakeTimeout: time.Second}}}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("listener Config with HandshakeTimeout: %v", err)
	}
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}},
			SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
				return &Config{Timeouts: Timeouts{HandshakeTimeout: time.Minute}}, nil
			}})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
		go func() { _, _ = a.Write(peerParameters(t)) }()
		if err := <-done; !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("SessionConfig with HandshakeTimeout: %v", err)
		}
		synctest.Wait()
		if l.Stats().Sessions != 0 {
			t.Fatal("refused selection started a session")
		}
		checkPendingEmpty(t, l)
	})
}

// SetLimits retimes carriers that arrive after it; a carrier keeps the
// limits it arrived under.
func TestSetLimitsTimesNewCarriers(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1, 0))
	l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(clk)}}})
	defer func() { _ = l.Close() }()
	if got := l.Limits(); got.HandshakeTimeout != defaultHandshake || got.FirstRecordTimeout != DefaultFirstRecordTimeout || got.PendingJoinTimeout != DefaultJoinTimeout {
		t.Fatalf("defaults %+v", got)
	}
	start := clk.Now()
	before := newAttachment(l, false)
	defer before.release()
	lim := l.Limits()
	lim.HandshakeTimeout, lim.FirstRecordTimeout, lim.PendingJoinTimeout = 3*time.Second, 4*time.Second, 5*time.Second
	if err := l.SetLimits(lim); err != nil {
		t.Fatal(err)
	}
	after := newAttachment(l, false)
	defer after.release()
	for _, tc := range []struct {
		a                      *attachment
		handshake, first, join time.Duration
	}{
		{before, defaultHandshake, DefaultFirstRecordTimeout, DefaultJoinTimeout},
		{after, 3 * time.Second, 4 * time.Second, 5 * time.Second},
	} {
		c := &tc.a.clock
		if got := c.carrierDeadline(); !got.Equal(start.Add(tc.handshake)) {
			t.Errorf("carrier bound %v, want %v", got.Sub(start), tc.handshake)
		}
		c.outerComplete(start)
		if d, bound := c.Deadline(); bound != boundFirst || !d.Equal(start.Add(tc.first)) {
			t.Errorf("first-record bound %v %v, want %v", bound, d.Sub(start), tc.first)
		}
		if got := tc.a.lim.pendingJoin(); got != tc.join {
			t.Errorf("pending join %v, want %v", got, tc.join)
		}
	}
	lim.PendingJoinTimeout = time.Hour
	if err := l.SetLimits(lim); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("pending join beyond the Join bound: %v", err)
	}
}
