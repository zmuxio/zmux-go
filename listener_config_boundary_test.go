package zmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"testing"
	"testing/synctest"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/varint"
)

func TestSharedOfferRequiresFirstPipeAuth(t *testing.T) {
	for name, auth := range map[string]PipeAuth{
		"no source":        {},
		"declaration only": {EndToEnd: true},
		"no exporter":      {Exporter: true},
		"short key":        {PSK: make([]byte, 15)},
		"conflicting keys": {PSK: make([]byte, 16), DeferredPSK: true},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := mpConfig()
				cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
				cfg.Multipath.PipeAuth = auth
				l := mustNewListener(&ListenerConfig{Config: cfg})
				defer func() { _ = l.Close() }()
				raw := newCountingCarrier()
				p := PipeIO{R: io.NopCloser(bytes.NewReader(peerParameters(t))), W: raw}
				err := l.HandlePipe(t.Context(), p, PipeHint{})
				synctest.Wait()
				if !errors.Is(err, ErrInvalidConfig) || raw.writes.Load() != 0 || l.Stats() != (ListenerStats{Rejected: 1, PeakPending: 1}) || l.budget.Used() != 0 {
					t.Errorf("error %v, writes %d, stats %+v, memory %d", err, raw.writes.Load(), l.Stats(), l.budget.Used())
				}
				raw.checkOnce(t)
			})
		})
	}
}

func TestInvalidOfferAllowsSessionSelection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := mpConfig()
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		cfg.Multipath.PipeAuth = PipeAuth{}
		l := mustNewListener(&ListenerConfig{Config: cfg, SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
			return &Config{}, nil
		}})
		defer func() { _ = l.Close() }()
		peer, raw := net.Pipe()
		defer func() { _ = peer.Close() }()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), NetPipe(raw), PipeHint{}) }()
		if _, err := peer.Write(peerParameters(t)); err != nil {
			t.Fatal(err)
		}
		readParamsRecord(t, peer)
		go func() { _, _ = io.Copy(io.Discard, peer) }()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		c, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		c.Abort(0, "")
	})
}

func TestListenerConfigEncodingBoundaries(t *testing.T) {
	const overflow = varint.MaxVarint + 1
	invalid := map[string]*Config{
		"stream window":     {Windows: Windows{InitialStreamReceiveWindow: overflow}},
		"connection window": {Windows: Windows{InitialConnectionReceiveWindow: overflow}},
		"send policy":       {Scheduling: Scheduling{Scheduler: struct{ Scheduler }{}}},
		"receive policy":    {Scheduling: Scheduling{ReceiveScheduler: struct{ Scheduler }{}}},
	}
	valid := &Config{Windows: Windows{InitialStreamReceiveWindow: varint.MaxVarint, InitialConnectionReceiveWindow: varint.MaxVarint}}
	if strconv.IntSize == 64 {
		limit := int64(varint.MaxVarint)
		invalid["lanes"] = &Config{Multipath: MultipathConfig{MaxLanes: int(limit + 1)}}
		valid.Multipath.MaxLanes = int(limit)
	}
	for name, cfg := range invalid {
		t.Run(name, func(t *testing.T) {
			l, err := NewListener(&ListenerConfig{Config: cfg})
			if l != nil {
				_ = l.Close()
			}
			if l != nil || !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("invalid config accepted: %v", err)
			}
		})
	}
	l, err := NewListener(&ListenerConfig{Config: valid})
	if err != nil {
		t.Fatal(err)
	}
	_ = l.Close()
}
