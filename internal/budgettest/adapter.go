// Package budgettest exercises the common admission contract at a carrier
// boundary. The caller supplies an in-memory pair inside a synctest bubble.
package budgettest

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go"
)

func Adapter(t *testing.T, client, server zmux.PipeIO) {
	t.Helper()
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	domain := zmux.NewClockDomain(timeshim.Real)
	b := zmux.NewMemoryBudget(16 << 20)
	listener, err := zmux.NewListener(&zmux.ListenerConfig{MemoryBudget: b})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	type result struct {
		c   *zmux.Conn
		err error
	}
	peer := make(chan result, 1)
	go func() {
		c, err := zmux.Start(ctx, server, zmux.RoleServer, &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: domain}, EnableDatagrams: true})
		peer <- result{c, err}
	}()
	c, err := zmux.Start(ctx, client, zmux.RoleClient, &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: domain}, MemoryBudget: b, EnableDatagrams: true})
	s := <-peer
	stopConn := func(conn *zmux.Conn) {
		if conn != nil {
			conn.Abort(0, "")
			_ = conn.Wait()
		}
	}
	defer stopConn(c)
	defer stopConn(s.c)
	if err != nil || s.err != nil {
		t.Fatal(err, s.err)
	}
	synctest.Wait()
	initial := b.Used()
	if err = b.SetLimit(initial); err != nil {
		t.Fatal(err)
	}
	// No other owner can release a byte. Sleeping here is self-dependence.
	if err = c.SendDatagramWait(ctx, []byte("never"), zmux.DatagramSendOptions{}); !errors.Is(err, zmux.ErrMemoryBudget) {
		t.Fatal("impossible", err, initial, b.Snapshot())
	}
	const spare = 4096
	if err = b.SetLimit(initial + spare); err != nil || !listener.Adapter().ChargeMemory(spare) {
		t.Fatal("competing allocation", err)
	}
	start := func(ctx context.Context, p string) <-chan error {
		out := make(chan error, 1)
		go func() { out <- c.SendDatagramWait(ctx, []byte(p), zmux.DatagramSendOptions{}) }()
		synctest.Wait()
		if len(out) != 0 {
			t.Fatal("early completion", <-out)
		}
		return out
	}
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	old := start(first, "cancelled")
	next := start(ctx, "ready")
	cancel()
	if err = <-old; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if !listener.Adapter().ChargeMemory(-1) {
		t.Fatal("refund")
	}
	synctest.Wait()
	if len(next) != 0 {
		t.Fatal("partial grant")
	}
	if !listener.Adapter().ChargeMemory(1 - spare) {
		t.Fatal("final refund")
	}
	if err = <-next; err != nil {
		t.Fatal(err)
	}
	data, err := s.c.ReceiveDatagram(ctx)
	if err != nil || string(data) != "ready" {
		t.Fatal(string(data), err)
	}
	synctest.Wait()
	if b.Used() != initial {
		t.Fatal("residual grant", initial, b.Snapshot())
	}
	c.Abort(0, "")
	if err = c.SendDatagramWait(ctx, []byte("closed"), zmux.DatagramSendOptions{}); err == nil {
		t.Fatal("terminal")
	}
}
