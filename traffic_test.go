package zmux

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

// LastTrafficAt stays while only probes and their answers flow and moves
// with stream data, on both endpoints.
func TestLastTrafficAt(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		cfg := func() *Config {
			c := mpConfig()
			c.Scheduling.Liveness.ProbeInterval = time.Second
			c.Scheduling.Liveness.ProbeJitter = -1
			return c
		}
		e := newMemMPEnv(t, cfg(), cfg())
		cp, _ := e.client.Pipe(0)
		sp, _ := e.server.Pipe(0)
		time.Sleep(2500 * time.Millisecond)
		synctest.Wait()
		if a, b := pipeDetails(t, cp).PingsSent, pipeDetails(t, sp).PingsSent; a+b < 2 {
			t.Fatalf("%d and %d probes in 2.5 s at a 1 s interval", a, b)
		}
		for _, p := range []*Pipe{cp, sp} {
			st := pipeStat(t, p)
			if !st.LastTrafficAt.IsZero() && st.At.Sub(st.LastTrafficAt) < 2*time.Second {
				t.Fatalf("idle pipe: last traffic %v ago", st.At.Sub(st.LastTrafficAt))
			}
			if !st.LastTrafficAt.Before(st.Receive.LastReceivedAt) {
				t.Fatalf("last traffic at %v not before the last receipt at %v", st.LastTrafficAt, st.Receive.LastReceivedAt)
			}
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		go func() {
			s, err := e.server.AcceptBi(ctx)
			if err == nil {
				_, _ = io.Copy(s, s)
				_ = s.Close()
			}
		}()
		s, err := e.client.OpenBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write([]byte("traffic")); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 7)
		if _, err := io.ReadFull(s, buf); err != nil {
			t.Fatal(err)
		}
		for _, p := range []*Pipe{cp, sp} {
			if st := pipeStat(t, p); !st.LastTrafficAt.Equal(st.At) {
				t.Fatalf("after stream data: last traffic %v ago", st.At.Sub(st.LastTrafficAt))
			}
		}
		_ = s.Close()
	})
}
