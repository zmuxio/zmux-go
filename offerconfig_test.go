package zmux

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"

	"github.com/djylb/timeshim"
)

// SessionConfig sees the parameters OfferConfig had sent, and may raise
// the stream limit they granted.
func TestSessionConfigSeesOffered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		offered := make(chan *Config, 1)
		l := mustNewListener(&ListenerConfig{Config: &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, MaxIncomingStreams: 16},
			OfferConfig: func(context.Context, *OfferRequest) *Config { return &Config{MaxIncomingStreams: 5} },
			SessionConfig: func(_ context.Context, r *SessionRequest) (*Config, error) {
				offered <- r.Offered
				if r.Offered == nil {
					return nil, errors.New("no offered parameters")
				}
				c := r.Offered.Clone()
				c.MaxIncomingStreams = 50
				return c, nil
			}})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
		sent := decodeParamsRecord(t, readParamsRecord(t, a))
		go func() { _, _ = io.Copy(io.Discard, a) }()
		if _, err := a.Write(peerParameters(t)); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		cfg := <-offered
		if cfg == nil || cfg.MaxIncomingStreams != 5 || sent.MaxStreamsBidi != 5 {
			t.Fatalf("offered %+v, sent initial_max_streams_bidi %d", cfg, sent.MaxStreamsBidi)
		}
		s, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		s.Abort(0, "")
		<-s.Done()
	})
}

// An OfferConfig result the listener cannot use closes the carrier without
// a byte, counted as rejected; no session is selected.
func TestInvalidOfferConfigClosesCarrier(t *testing.T) {
	for _, bad := range []func() *Config{
		func() *Config { return &Config{Timeouts: Timeouts{HandshakeTimeout: 1}} },
		func() *Config { return &Config{Scheduling: Scheduling{QueueDelayWindow: -1}} },
		func() *Config { panic("offer") },
	} {
		synctest.Test(t, func(t *testing.T) {
			calls := 0
			l := mustNewListener(&ListenerConfig{
				OfferConfig: func(context.Context, *OfferRequest) *Config { return bad() },
				SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
					calls++
					return &Config{}, nil
				}})
			defer func() { _ = l.Close() }()
			raw := newCountingCarrier()
			err := l.HandlePipe(t.Context(), raw.pipe(), PipeHint{})
			if !errors.Is(err, errOfferSelection) || raw.writes.Load() != 0 || calls != 0 || l.Stats().Rejected != 1 {
				t.Fatalf("setup %v, writes %d, selections %d, rejected %d", err, raw.writes.Load(), calls, l.Stats().Rejected)
			}
			raw.checkOnce(t)
		})
	}
}
