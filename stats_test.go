package zmux

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

// TestStreamAndSessionStats checks the application bytes, the stream
// snapshot (also once the stream is released), the datagram payload
// counts and the session gauges.
func TestStreamAndSessionStats(t *testing.T) {
	leakcheck.Check(t)
	a, b := tcpPair(t)
	cfg := &Config{EnableDatagrams: true}
	c, s := pair(t, a, b, cfg, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	cs, err := c.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := cs.SetPreamble([]byte("open info")); err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 10000)
	if _, err := cs.Write(payload); err != nil {
		t.Fatal(err)
	}
	ss, err := s.AcceptBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	half := make([]byte, 4000)
	if _, err := io.ReadFull(ss, half); err != nil {
		t.Fatal(err)
	}
	if err := cs.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := cs.TrySendDatagram(9, []byte("abcdef"), DatagramSendOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, p, err := ss.ReceiveDatagram(ctx); err != nil || string(p) != "abcdef" {
		t.Fatalf("stream datagram %q %v", p, err)
	}
	if err := c.TrySendDatagram([]byte("1234"), DatagramSendOptions{}); err != nil {
		t.Fatal(err)
	}
	if p, err := s.ReceiveDatagram(ctx); err != nil || string(p) != "1234" {
		t.Fatalf("session datagram %q %v", p, err)
	}
	// One writer serves this carrier. Its ping follows the datagram
	// handoffs and confirms that the send-side accounting has caught up.
	if _, err := c.Observation().Ping(ctx); err != nil {
		t.Fatal(err)
	}

	// The preamble is not payload: every count is in payload bytes.
	got := ss.Stats()
	if got.Receive.BytesRead != 4000 || got.Receive.BytesUnread != 6000 || got.Receive.Window == 0 || got.Send.BytesWritten != 0 ||
		got.Receive.DatagramsReceived != 1 || got.Receive.DatagramBytesRead != 6 || got.Send.BytesSent != 0 {
		t.Fatalf("receiver %+v", got)
	}
	if sent := cs.Stats(); sent.Send.BytesWritten != 10000 || sent.Send.BytesSent != 10000 || sent.Send.BytesAcked != 10000 ||
		sent.Send.BytesUnsent != 0 || sent.Send.DatagramsSent != 1 || sent.Send.DatagramBytesSent != 6 {
		t.Fatalf("sender %+v", sent)
	}
	st := s.Stats()
	if st.Streams.Active != 1 || st.Receive.BytesUnread != 6000 || st.Receive.BytesRead != 4000 ||
		st.Datagrams.BytesRead != 10 || st.Datagrams.Received != 2 {
		t.Fatalf("server session %+v", st)
	}
	if st := c.Stats(); st.Datagrams.BytesSent != 10 || st.Datagrams.Sent != 2 || st.Send.BytesWritten != 10000 ||
		st.Pipes.Active != 1 || st.Pipes.Added != 1 || st.Send.BytesUnsent != 0 {
		t.Fatalf("client session %+v", st)
	}

	// Released on both sides, the snapshots keep their final values.
	if _, err := io.ReadAll(io.LimitReader(ss, 6000)); err != nil {
		t.Fatal(err)
	}
	_ = cs.Close()
	cs.Stop(0)
	if _, err := io.ReadAll(ss); err != nil {
		t.Fatal(err)
	}
	_ = ss.Close()
	ss.Stop(0)
	// The peer processes the FIN and STOP before responding on its writer.
	if _, err := s.Observation().Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if n := s.Stats().Streams.Active; n != 0 {
		t.Fatalf("%d active streams after release", n)
	}
	if got := ss.Stats(); got.Receive.BytesRead != 10000 || got.Receive.BytesReceived != 10000 || got.Receive.BytesUnread != 0 {
		t.Fatalf("released receiver %+v", got)
	}
	if got := cs.Stats(); got.Send.BytesWritten != 10000 || got.Send.BytesSent != 10000 {
		t.Fatalf("released sender %+v", got)
	}

	// An RTT sample from a QX_PING.
	if _, err := c.Observation().Ping(ctx); err != nil {
		t.Fatal(err)
	}
	rtt := pipeStatsOf(t, c, 0).RTT
	for name, r := range map[string]Reading[time.Duration]{"smoothed": rtt.Smoothed, "latest": rtt.Latest, "base": rtt.Base} {
		if d, ok := r.Get(); !ok || d <= 0 {
			t.Fatalf("%s round trip %v", name, r)
		}
	}
}

// TestStreamCreditWaits counts an open that had to wait for stream credit.
func TestStreamCreditWaits(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		client, _ := bubblePair(t, func() *Config {
			return &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, MaxIncomingStreams: -1}
		})
		if _, err := client.TryOpenBi(); err == nil {
			t.Fatal("an open without credit succeeded")
		}
		if got := client.Stats().Streams.OpenWaits; got != 0 {
			t.Fatalf("StreamCreditWaits = %d after an open that did not wait", got)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		opened := make(chan error, 1)
		go func() { _, err := client.OpenBi(ctx); opened <- err }()
		synctest.Wait()
		select {
		case err := <-opened:
			t.Fatalf("an open without credit returned: %v", err)
		default:
		}
		if got := client.Stats().Streams.OpenWaits; got != 1 {
			t.Fatalf("StreamCreditWaits = %d, want 1", got)
		}
		cancel()
		if err := <-opened; !errors.Is(err, context.Canceled) {
			t.Fatalf("open without credit: %v", err)
		}
	})
}

// TestDirectionStateNames checks that the two direction state types name
// the specified direction states and nothing else: a retired
// attachment has no snapshot, so neither type has a retired value.
func TestDirectionStateNames(t *testing.T) {
	out := []string{"none", "joining", "active", "suspect", "draining", "failed", "closed"}
	for i, want := range out {
		if got := OutboundState(i).String(); got != want {
			t.Errorf("OutboundState(%d) = %q, want %q", i, got, want)
		}
	}
	if got := OutboundState(len(out)).String(); got != "OutboundState(?)" {
		t.Errorf("value past OutboundClosed = %q", got)
	}
	in := []string{"none", "joining", "open", "ended"}
	for i, want := range in {
		if got := InboundState(i).String(); got != want {
			t.Errorf("InboundState(%d) = %q, want %q", i, got, want)
		}
	}
	if got := InboundState(len(in)).String(); got != "InboundState(?)" {
		t.Errorf("value past InboundEnded = %q", got)
	}
	if OutboundNone != 0 || InboundNone != 0 {
		t.Error("the None values are not the zero values")
	}
}

// unsentConn is a carrier whose sending half reports an unsent count.
type unsentConn struct {
	net.Conn
	n atomic.Uint64
}

func (u *unsentConn) Unsent() (uint64, bool) { return u.n.Load(), true }

// TestCarrierUnsentCapability checks the optional unsent count of a
// sending half: the driver queries it and PipeSend.BytesQueued reports it.
func TestCarrierUnsentCapability(t *testing.T) {
	leakcheck.Check(t)
	a, b := tcpPair(t)
	ua := &unsentConn{Conn: a}
	ua.n.Store(777)
	c, _ := pair(t, ua, b, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := c.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.Write([]byte("x")); err != nil { // a write: the driver queries the count
		t.Fatal(err)
	}
	if _, err := c.Observation().Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if ps := allPipes(c); len(ps) != 1 || ps[0].Send.BytesQueued.value != 777 {
		t.Fatalf("pipe stats after write: %+v", ps)
	}
	st.Reset(0)
}
