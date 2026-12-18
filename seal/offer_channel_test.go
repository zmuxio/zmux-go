package seal_test

import (
	"bytes"
	"context"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/seal"
)

// The first server write is Reply. A raw carrier's receiver must be
// installed before the client can see its native datagram declaration.
type replyChannel struct {
	secureConn
	starts, stops, writes atomic.Int32
	ready                 atomic.Bool
	fail                  bool
}

func (*replyChannel) ChannelStreamID() (uint64, bool)     { return 0, false }
func (*replyChannel) ChannelDatagramCapacity() (int, int) { return 1200, 1200 }
func (*replyChannel) SendChannelDatagram([]byte) error    { return nil }
func (c *replyChannel) ReceiveChannelDatagrams(func([]byte)) func() {
	c.starts.Add(1)
	if c.fail {
		panic("channel registration")
	}
	return func() { c.stops.Add(1) }
}
func (c *replyChannel) Write(b []byte) (int, error) {
	if c.writes.Add(1) == 1 {
		c.ready.Store(c.starts.Load() == 1 && c.stops.Load() == 0)
	}
	return c.Conn.Write(b)
}

func TestReplyDatagramReadiness(t *testing.T) {
	for _, mode := range []zmux.RecordMode{zmux.RecordBound, zmux.RecordTrusted, zmux.RecordSealed} {
		t.Run(mode.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				f := newFixture(t)
				f.client.RecordMode, f.server.AllowRecordMode = mode, anyMode
				cfg := &zmux.Config{ClockDomain: zmux.NewClockDomain(timeshim.Real), SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}, EnableDatagrams: true}
				l, err := zmux.NewListener(&zmux.ListenerConfig{Config: cfg, WrapPipe: &f.server})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = l.Close() }()
				x, y := net.Pipe()
				exp := bytes.Repeat([]byte{1}, 32)
				ch := &replyChannel{}
				ch.Conn, ch.exp = y, exp
				done := make(chan error, 1)
				go func() { done <- l.HandlePipe(ctx, zmux.NetPipe(ch), zmux.PipeHint{}) }()
				p, err := seal.Establish(ctx, zmux.NetPipe(&secureConn{Conn: x, exp: exp}), &f.client)
				if err != nil {
					t.Fatal(err)
				}
				c, err := zmux.Start(ctx, p, zmux.RoleClient, cfg)
				if err != nil {
					t.Fatal(err)
				}
				defer c.Abort(0, "")
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				s, err := l.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				s.Abort(0, "")
				c.Abort(0, "")
				_ = s.Wait()
				_ = c.Wait()
				synctest.Wait()
				var want int32
				if mode != zmux.RecordSealed {
					want = 1
				}
				if ch.ready.Load() != (want == 1) || ch.starts.Load() != want || ch.stops.Load() != want {
					t.Errorf("ready at Reply %t, starts %d, stops %d", ch.ready.Load(), ch.starts.Load(), ch.stops.Load())
				}
			})
		})
	}
}

func TestReplyDatagramRegistrationFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		f := newFixture(t)
		f.client.RecordMode, f.server.AllowRecordMode = zmux.RecordTrusted, anyMode
		budget := new(zmux.MemoryBudget)
		cfg := &zmux.Config{ClockDomain: zmux.NewClockDomain(timeshim.Real), SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}, EnableDatagrams: true}
		l, err := zmux.NewListener(&zmux.ListenerConfig{Config: cfg, WrapPipe: &f.server, MemoryBudget: budget})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		x, y := net.Pipe()
		ch := &replyChannel{fail: true}
		ch.Conn = y
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(ctx, zmux.NetPipe(ch), zmux.PipeHint{}) }()
		p, clientErr := seal.Establish(ctx, zmux.NetPipe(x), &f.client)
		zmux.ClosePipeIO(p)
		serverErr := <-done
		synctest.Wait()
		if clientErr == nil || serverErr == nil || ch.writes.Load() != 0 || ch.starts.Load() != 1 || budget.Used() != 0 {
			t.Errorf("client %v, server %v, writes %d, starts %d, held %d", clientErr, serverErr, ch.writes.Load(), ch.starts.Load(), budget.Used())
		}
	})
}
