package seal_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
	"github.com/zmuxio/zmux-go/shaping"
)

type failingGate struct {
	seal.Gate
	at string
}

func (g failingGate) Credential(ctx context.Context, r seal.CredentialRequest) (*proto.Credential, error) {
	if g.at == "credential" {
		return nil, fmt.Errorf("credential: %w", seal.ErrUnknownHandle)
	}
	return g.Gate.Credential(ctx, r)
}
func (g failingGate) Commit(context.Context, seal.CommitRequest) (any, error) {
	return nil, fmt.Errorf("commit: %w", proto.ErrMalformed)
}

func TestBootstrapGateReasons(t *testing.T) {
	for _, at := range []string{"credential", "commit"} {
		f := newFixture(t)
		f.server.Gate = failingGate{f.server.Gate, at}
		a, b := net.Pipe()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		_, _, _, err := establishPair(t, ctx, &f.client, &f.server, zmux.NetPipe(a), zmux.NetPipe(b))
		_ = a.Close()
		_ = b.Close()
		cancel()
		want, cause := "gate_error", seal.ErrUnknownHandle
		if at == "commit" {
			want, cause = "commit", proto.ErrMalformed
		}
		if rej, ok := errors.AsType[*zmux.RejectError](err); !ok || rej.Reason != want || !errors.Is(err, cause) {
			t.Errorf("%s: got %v, want %s retaining %v", at, err, want, cause)
		}
	}
}

func TestBootstrapClassificationClock(t *testing.T) {
	for _, tc := range []struct {
		name   string
		prefix byte
		want   time.Duration
	}{
		{"silent", 0, time.Second},
		{"join", 2, time.Second},
		{"establish", 1, 5 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newFixture(t)
				l, err := zmux.NewListener(&zmux.ListenerConfig{Limits: zmux.ListenerLimits{HandshakeTimeout: 5 * time.Second, FirstRecordTimeout: time.Second}, WrapPipe: &f.server, Config: &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(timeshim.Real)}}})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = l.Close() }()
				a, b := net.Pipe()
				defer func() { _ = a.Close() }()
				start := time.Now()
				done := make(chan error, 1)
				go func() { done <- l.HandlePipe(t.Context(), zmux.NetPipe(b), zmux.PipeHint{}) }()
				if tc.prefix != 0 {
					time.Sleep(500 * time.Millisecond)
					if _, err := a.Write([]byte{tc.prefix}); err != nil {
						t.Fatal(err)
					}
				}
				if err := <-done; err == nil || time.Since(start) != tc.want {
					t.Errorf("carrier waited %v, err %v", time.Since(start), err)
				}
			})
		})
	}
}

func TestBootstrapReplyClock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newFixture(t)
		clk := timeshim.NewFake(time.Unix(1, 0))
		f.server.ShapingBudget = establishBudget()
		f.server.ShapingBudget.MaxAddedDelay = time.Millisecond
		f.server.Shaper = func(_ *shaping.HandshakeView, p *shaping.UnitPlan) bool { p.Delay = time.Millisecond; return true }
		l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: &f.server, Config: &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(clk)}}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), zmux.NetPipe(b), zmux.PipeHint{}) }()
		client := make(chan error, 1)
		go func() { _, err := seal.Establish(t.Context(), zmux.NetPipe(a), &f.client); client <- err }()
		synctest.Wait()
		if len(client) != 0 {
			t.Error("Reply skipped delay")
		}
		clk.Advance(time.Millisecond)
		synctest.Wait()
		if len(client) != 1 {
			t.Error("Reply did not follow listener clock")
		}
		_ = a.Close()
		_ = l.Close()
		synctest.Wait()
		clk.Advance(time.Minute)
		if err := <-client; err != nil {
			t.Error(err)
		}
		if err := <-done; err == nil {
			t.Error("server accepted a missing first record")
		}
	})
}
