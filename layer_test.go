package zmux

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

func TestConcurrentShutdownVerdict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		c, _ := pair(t, a, b, bubbleConfig(), bubbleConfig())
		done := make(chan error, 2)
		for range 2 {
			go func() { done <- c.Shutdown(t.Context(), 0, "") }()
		}
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		if c.Stats().DrainOutcome != DrainHandedOff {
			t.Fatal("missing handoff")
		}
	})
}

func TestForcedShutdownVerdict(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		c, _ := pair(t, a, b, bubbleConfig(), bubbleConfig())
		st, err := c.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		defer st.Stop(0)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err = c.Shutdown(ctx, 0, ""); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		cause := c.Wait()
		err = c.Shutdown(t.Context(), 0, "")
		if !errors.Is(err, ErrDrainIncomplete) || !errors.Is(err, cause) || c.Stats().DrainOutcome == DrainHandedOff {
			t.Fatalf("forced shutdown: %v, cause %v", err, cause)
		}
	})
}

func TestRevisionSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		c, _ := pair(t, a, b, bubbleConfig(), bubbleConfig())
		membership := c.Membership()
		p := membership.SessionPolicy()
		p.Revision++
		p.Topology = []CandidateRule{{ID: "candidate", Allow: Both}}
		if err := membership.SetSessionPolicy(p); err != nil {
			t.Fatal(err)
		}
		p.Topology[0].Allow = 0
		got := membership.SessionPolicy()
		if got.Revision != p.Revision || len(got.Topology) != 1 || got.Topology[0].Allow != Both {
			t.Fatal(got)
		}
		*got.Limits.JoinHeadroom++
		if *membership.SessionPolicy().Limits.JoinHeadroom == *got.Limits.JoinHeadroom {
			t.Fatal("borrowed headroom")
		}
	})
}

func TestDialNameContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	deadline, stop := context.WithDeadline(t.Context(), time.Unix(0, 0))
	defer stop()
	addr := net.JoinHostPort("localhost", "0")
	for _, c := range []context.Context{ctx, deadline} {
		if _, err := Dial(c, "tcp", addr, DialOptions{}); !errors.Is(err, c.Err()) {
			t.Fatal(err)
		}
		if _, err := DialTLS(c, "tcp", addr, nil, DialOptions{}); !errors.Is(err, c.Err()) {
			t.Fatal(err)
		}
	}
}

func TestReplyThenPeerClose(t *testing.T) {
	for _, tc := range []struct {
		name string
		code ApplicationErrorCode
		wait bool
	}{
		{"shutdown after peer", 0, true},
		{"shutdown races peer", 0, false},
		{"peer error", 17, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, b := net.Pipe()
				client, server := pair(t, a, b, bubbleConfig(), bubbleConfig())
				ctx := t.Context()
				request, err := client.OpenBi(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = request.Write([]byte("request")); err != nil {
					t.Fatal(err)
				}
				if err = request.Close(); err != nil {
					t.Fatal(err)
				}
				reply, err := server.AcceptBi(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if data, err := io.ReadAll(reply); err != nil || string(data) != "request" {
					t.Fatal(string(data), err)
				}
				closed := make(chan error, 1)
				go func() {
					data, err := io.ReadAll(request)
					if err == nil && string(data) != "reply" {
						err = errors.New("bad reply")
					}
					if err == nil {
						err = client.CloseWithError(tc.code, "")
					}
					closed <- err
				}()
				if _, err = reply.Write([]byte("reply")); err != nil {
					t.Fatal(err)
				}
				if err = reply.Close(); err != nil {
					t.Fatal(err)
				}
				if tc.wait {
					_ = server.Wait()
				}
				for range 2 {
					err = server.Shutdown(ctx, 0, "")
					if tc.code == 0 {
						if err != nil {
							t.Fatal(err)
						}
					} else if e, ok := errors.AsType[*ApplicationError](err); !ok || !e.Remote || e.ErrorCode != tc.code || errors.Is(err, ErrDrainIncomplete) {
						t.Fatalf("peer error: %v", err)
					}
					_ = server.Wait()
					if got := server.Stats().DrainOutcome; got != DrainHandedOff {
						t.Fatal(got)
					}
				}
				if err = <-closed; err != nil {
					t.Fatal(err)
				}
				if err = client.Shutdown(ctx, 0, ""); err != nil {
					t.Fatal(err)
				}
			})
		})
	}
}

func TestBothShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		client, server := pair(t, a, b, bubbleConfig(), bubbleConfig())
		done := make(chan error, 2)
		for _, c := range []*Conn{client, server} {
			go func() { done <- c.Shutdown(t.Context(), 0, "") }()
		}
		for range 2 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
	})
}

func TestPeerCloseWithPendingReply(t *testing.T) {
	for _, code := range []ApplicationErrorCode{0, 17} {
		synctest.Test(t, func(t *testing.T) {
			a, b := net.Pipe()
			client, server := pair(t, a, b, bubbleConfig(), bubbleConfig())
			ctx := t.Context()
			synctest.Wait()
			server.locked(func() { server.s.SetWritable(0, 0, false, server.clk.now()) })
			st, err := server.OpenUni(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = st.Write([]byte("still queued")); err != nil {
				t.Fatal(err)
			}
			if err = st.Close(); err != nil {
				t.Fatal(err)
			}
			if err = client.CloseWithError(code, ""); err != nil {
				t.Fatal(err)
			}
			_ = server.Wait()
			err = server.Shutdown(ctx, 0, "")
			e, ok := errors.AsType[*ApplicationError](err)
			if !errors.Is(err, ErrDrainIncomplete) || !ok || !e.Remote || e.ErrorCode != code || server.Stats().DrainOutcome != DrainIncomplete {
				t.Fatalf("pending reply: %v, outcome %v", err, server.Stats().DrainOutcome)
			}
		})
	}
}

func TestShutdownSessionFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		_, server := pair(t, a, b, bubbleConfig(), bubbleConfig())
		if err := a.Close(); err != nil {
			t.Fatal(err)
		}
		cause := server.Wait()
		err := server.Shutdown(t.Context(), 0, "")
		if cause == nil || !errors.Is(err, cause) || errors.Is(err, ErrDrainIncomplete) || server.Stats().DrainOutcome != DrainHandedOff {
			t.Fatalf("shutdown %v, cause %v, outcome %v", err, cause, server.Stats().DrainOutcome)
		}
	})
}
