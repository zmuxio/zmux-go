package carrier

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

type lifetimeConn struct{ ctx context.Context }

func (c *lifetimeConn) Context() context.Context { return c.ctx }

func TestPoolLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		var calls, closed int
		first, end := context.WithCancel(ctx)
		defer end()
		p := &ConnPool[*lifetimeConn]{MaxPipesPerConnection: 2, Close: func(*lifetimeConn) { closed++ }}
		defer p.Shutdown()
		p.Dial = func(context.Context) (*lifetimeConn, error) {
			calls++
			if calls == 1 {
				c := &lifetimeConn{first}
				done := make(chan struct{})
				context.AfterFunc(first, func() { p.RetireConn(c); close(done) })
				end()
				<-done
				return c, nil
			}
			return &lifetimeConn{ctx}, nil
		}
		var dead int
		for range 10 {
			l, err := p.Get(ctx)
			if err != nil {
				continue
			}
			if l.Conn.ctx.Err() != nil {
				dead++
			}
			l.Release()
		}
		if calls != 2 || dead != 0 || closed != 1 {
			t.Fatalf("dials=%d dead leases=%d closes=%d", calls, dead, closed)
		}
		a, _ := p.Get(ctx)
		b, _ := p.Get(ctx)
		defer a.Release()
		defer b.Release()
		other, stop := context.WithCancel(ctx)
		defer stop()
		p.Dial = func(context.Context) (*lifetimeConn, error) { return &lifetimeConn{other}, nil }
		c, err := p.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		a.Release()
		stop()
		d, err := p.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Release()
		if d.Conn != b.Conn {
			t.Fatal("ended connection selected over healthy peer")
		}
		c.Release()
		synctest.Wait()
		if closed != 2 {
			t.Fatalf("closes=%d", closed)
		}
	})
}

func TestPoolDemandReservations(t *testing.T) {
	for _, tc := range []struct{ requests, lifetime, want int }{{8, 0, 1}, {9, 0, 2}, {24, 0, 3}, {8, 3, 3}} {
		t.Run(fmt.Sprintf("%d-%d", tc.requests, tc.lifetime), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				gate := make(chan struct{})
				p := &ConnPool[int]{MaxPipesPerConnectionLifetime: tc.lifetime, Dial: func(context.Context) (int, error) { n := calls.Add(1); <-gate; return int(n), nil }}
				defer p.Shutdown()
				results := make(chan *Lease[int], tc.requests)
				for range tc.requests {
					go func() { l, _ := p.Get(t.Context()); results <- l }()
				}
				synctest.Wait()
				started := int(calls.Load())
				close(gate)
				groups := map[int]uint64{}
				for range tc.requests {
					l := <-results
					if l == nil {
						t.Fatal("missing lease")
					}
					l.Release()
					if g, ok := groups[l.Conn]; ok && g != l.FateGroup {
						t.Fatal("inconsistent fate group")
					}
					groups[l.Conn] = l.FateGroup
				}
				if started != tc.want || len(groups) != tc.want {
					t.Errorf("%+v: dials=%d groups=%d", tc, started, len(groups))
				}
			})
		})
	}
}

func TestPoolDemandCancellationAndFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		fail := errors.New("dial failure")
		gate := make(chan struct{})
		p := &ConnPool[int]{Dial: func(ctx context.Context) (int, error) {
			if calls.Add(1) > 1 {
				return 2, nil
			}
			select {
			case <-gate:
				return 0, fail
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}}
		defer p.Shutdown()
		get := func(ctx context.Context) <-chan error {
			out := make(chan error, 1)
			go func() {
				l, err := p.Get(ctx)
				if l != nil {
					l.Release()
				}
				out <- err
			}()
			synctest.Wait()
			return out
		}
		short, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		a, b := get(short), get(t.Context())
		synctest.Sleep(time.Second)
		if !errors.Is(<-a, context.DeadlineExceeded) {
			t.Error("short waiter did not expire")
		}
		c := get(t.Context())
		close(gate)
		if !errors.Is(<-b, fail) || !errors.Is(<-c, fail) {
			t.Error("lost shared failure")
		}
		if err := <-get(t.Context()); err != nil || calls.Load() != 2 {
			t.Fatalf("recovery: dials=%d err=%v", calls.Load(), err)
		}
	})
}

func TestPoolShutdownCancelsDemand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		p := &ConnPool[int]{Dial: func(ctx context.Context) (int, error) { <-ctx.Done(); return 0, ctx.Err() }}
		out := make(chan error, 8)
		for range cap(out) {
			go func() { _, err := p.Get(ctx); out <- err }()
		}
		synctest.Wait()
		p.Shutdown()
		synctest.Wait()
		if len(out) != cap(out) {
			t.Errorf("shutdown woke %d/%d", len(out), cap(out))
		}
		cancel()
		for range cap(out) {
			if err := <-out; !errors.Is(err, errPoolClosed) {
				t.Errorf("shutdown: %v", err)
				break
			}
		}
	})
}

func TestPoolColdGrowth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		gate := make(chan struct{})
		p := &ConnPool[int]{
			Dial:   func(context.Context) (int, error) { id := calls.Add(1); <-gate; return int(id), nil },
			Policy: policyFunc(func(_ *ConnectionView, d *ConnectionDecision) { d.Count = 2; d.DialAfter = time.Nanosecond }),
		}
		defer p.Shutdown()
		leases := make(chan *Lease[int], 8)
		for range cap(leases) {
			go func() { l, _ := p.Get(t.Context()); leases <- l }()
			synctest.Wait()
			synctest.Sleep(time.Nanosecond)
		}
		close(gate)
		groups := map[uint64]int{}
		for range cap(leases) {
			l := <-leases
			if l == nil {
				t.Fatal("no lease")
			}
			l.Release()
			groups[l.FateGroup]++
		}
		if len(groups) != 2 || calls.Load() != 2 {
			t.Fatalf("growth: %v", groups)
		}
	})
}

func TestExpiredCloseCancelsDemand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		calls := 0
		p := &ConnPool[int]{Dial: func(context.Context) (int, error) { calls++; return calls, nil }, Close: func(int) { stop() }, MaxConnectionAge: time.Minute}
		defer p.Shutdown()
		l, err := p.Get(ctx)
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
		synctest.Sleep(time.Minute)
		l, err = p.Get(ctx)
		if l != nil || !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("lease %v, err %v, dials %d", l, err, calls)
		}
	})
}

func TestPoolCloseReentersGet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var n int
		p := &ConnPool[int]{MaxConnectionAge: time.Minute, Dial: func(context.Context) (int, error) { n++; return n, nil }}
		defer p.Shutdown()
		first, err := p.Get(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		first.Release()
		synctest.Sleep(time.Minute)
		p.Close = func(id int) {
			if id != 1 {
				return
			}
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			inner, e := p.Get(ctx)
			if e != nil {
				t.Errorf("nested Get blocked on its caller: %v", e)
				return
			}
			inner.Release()
		}
		l, err := p.Get(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		l.Release()
		if n != 2 {
			t.Errorf("dials: %d", n)
		}
	})
}
