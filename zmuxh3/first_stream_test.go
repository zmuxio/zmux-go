package zmuxh3

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go"
)

func TestWebTransportFirstStreamDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	clk := timeshim.NewFake(time.Now())
	const wait = 5 * time.Second
	finished := make(chan struct{})
	l, tr, u := wtSetupConfig(t, &zmux.ListenerConfig{
		Config: &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(clk)}}, Limits: zmux.ListenerLimits{HandshakeTimeout: time.Second, FirstRecordTimeout: wait},
	}, func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer close(finished)
			h.ServeHTTP(w, r)
		})
	})
	sess, err := Dial(ctx, tr, u, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.CloseWithError(0, "") }()
	due := clk.Now().Add(wait)
	if err := clk.WaitDeadline(ctx, due); err != nil {
		t.Fatalf("no stream timer after CONNECT: %v, deadlines %v", err, clk.Deadlines())
	}
	clk.AdvanceTo(due)
	select {
	case <-sess.Context().Done():
	case <-ctx.Done():
		t.Fatal("expired first stream left WebTransport session open")
	}
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("CONNECT handler still running")
	}
	if st := l.Stats(); st.TimedOut != 1 || st.SetupFailures != 0 {
		t.Fatalf("stats %+v", st)
	}
}
