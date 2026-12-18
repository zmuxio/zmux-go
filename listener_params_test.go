package zmux

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/netip"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// readParamsRecord reads the listener's leading parameters record.
func readParamsRecord(t *testing.T, r io.Reader) []byte {
	t.Helper()
	var b []byte
	buf := make([]byte, 512)
	for {
		n, err := r.Read(buf)
		b = append(b, buf[:n]...)
		if cl, rl := core.Classify(b, MaxRecordSize); cl == core.ClassSession && rl > 0 {
			return b[:rl]
		}
		if err != nil {
			t.Fatalf("no parameters record: %d bytes, %v", len(b), err)
		}
	}
}

// A listener writes its parameters on a new carrier before reading
// anything of it (SPEC.md Section 13.2 rule 7); shut down before a session
// exists, it follows them with CONNECTION_CLOSE(NO_ERROR) and closes.
func TestListenerParamsThenNoErrorClose(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	l := mustNewListener(&ListenerConfig{Config: mpConfig()})
	a, b := tcpPair(t)
	defer func() { _ = a.Close() }()
	done := make(chan error, 1)
	go func() { done <- l.HandlePipe(ctx, NetPipe(b), PipeHint{}) }()
	_ = a.SetReadDeadline(time.Now().Add(5 * time.Second))
	readParamsRecord(t, a)
	_ = l.Close()
	if err := <-done; err == nil {
		t.Fatal("the carrier was set up after the listener closed")
	}
	rest, _ := io.ReadAll(a)
	// One record, then the end: CONNECTION_CLOSE (transport, type 0x1c)
	// with error code NO_ERROR (0), frame type 0 and no reason.
	if !bytes.Equal(rest, []byte{0x04, 0x1c, 0x00, 0x00, 0x00}) {
		t.Fatalf("after the parameters: %x, want one CONNECTION_CLOSE(NO_ERROR)", rest)
	}
}

func TestListenerClosePreservesRefusalDuringFirstRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(&ListenerConfig{Config: mpConfig()})
		defer func() { _ = l.Close() }()
		peer, carrier := net.Pipe()
		defer func() { _ = peer.Close() }()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(t.Context(), NetPipe(carrier), PipeHint{}) }()
		readParamsRecord(t, peer)
		_ = l.Close()
		// The cancellation owns the carrier and its refusal write waits for
		// the peer to read. Complete the listener's first read in that window.
		synctest.Wait()
		params := core.DefaultConfig().Local
		first, frameErr := paramsRecordBytes(&params, core.FramingBytes)
		if frameErr != nil {
			t.Fatal(frameErr)
		}
		if _, err := peer.Write(first); err != nil {
			t.Fatalf("send first record during refusal: %v", err)
		}
		synctest.Wait()
		// The transport close carries error code zero and no reason.
		want := []byte{0x04, 0x1c, 0, 0, 0}
		got := make([]byte, len(want))
		if _, err := io.ReadFull(peer, got); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("read refusal: got %x, want %x, error %v", got, want, err)
		}
		if err := <-done; !errors.Is(err, net.ErrClosed) {
			t.Fatalf("HandlePipe = %v, want net.ErrClosed", err)
		}
	})
}

// A draining listener, which would refuse a new session, writes no
// parameters before the carrier's first record.
func TestDrainingListenerSendsNoParams(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	l := mustNewListener(&ListenerConfig{Config: mpConfig()})
	l.Drain("elsewhere")
	a, b := tcpPair(t)
	defer func() { _ = a.Close() }()
	w := &countedReply{Conn: b}
	done := make(chan error, 1)
	go func() { done <- l.HandlePipe(ctx, NetPipe(w), PipeHint{}) }()
	waitPending(t, l, 1)
	_ = l.Close()
	if err := <-done; err == nil {
		t.Fatal("the carrier was set up on a draining, closed listener")
	}
	if w.writes.Load() != 0 || len(w.head) != 0 {
		t.Fatalf("a draining listener wrote %d bytes", len(w.head))
	}
}

// waitPending waits until l holds n carriers being set up.
func waitPending(t *testing.T, l *Listener, n int) {
	t.Helper()
	for range 1000 {
		l.pmu.Lock()
		got := l.pending.Total()
		l.pmu.Unlock()
		if got >= n {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("the carrier never reached the listener")
}

// decodeParamsRecord decodes a byte-stream parameters record.
func decodeParamsRecord(t *testing.T, rec []byte) wire.Params {
	t.Helper()
	var p wire.Params
	_, n := varint.ConsumeVarint(rec)
	body := rec[n:]
	_, n = varint.ConsumeVarint(body)
	size, m := varint.ConsumeVarint(body[n:])
	if err := wire.DecodeParams(body[n+m:n+m+int(size)], &p); err != nil {
		t.Fatal(err)
	}
	return p
}

// OfferConfig selects the standalone record's parameters per carrier,
// by what is known before classification: the SNI and the Source.
func TestListenerParamsFollowOfferConfig(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srvTLS, cliTLS := selfSignedTLS(t)
	pick := func(n int64) *Config { c := mpConfig(); c.MaxIncomingStreams = n; return c }
	vip := netip.MustParseAddrPort("192.0.2.7:1")
	l := mustNewListener(&ListenerConfig{Config: mpConfig(), OfferConfig: func(_ context.Context, r *OfferRequest) *Config {
		switch {
		case r.Info.Source == vip:
			return pick(5)
		case r.Info.TLS != nil && r.Info.TLS.ServerName == "chosen.test":
			return pick(7)
		}
		return pick(9)
	}})
	defer func() { _ = l.Close() }()
	for _, tc := range []struct {
		sni  string
		src  netip.AddrPort
		want uint64
	}{{"chosen.test", netip.AddrPort{}, 7}, {"other.test", netip.AddrPort{}, 9}, {"chosen.test", vip, 5}} {
		sni := tc.sni
		a, b := tcpPair(t)
		go func() { _ = l.HandlePipe(ctx, NetPipe(tls.Server(b, srvTLS)), PipeHint{Source: tc.src}) }()
		cc := cliTLS.Clone()
		cc.ServerName, cc.InsecureSkipVerify = sni, true
		c := tls.Client(a, cc)
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		p := decodeParamsRecord(t, readParamsRecord(t, c))
		if p.MaxStreamsBidi != tc.want {
			t.Fatalf("SNI %s, source %v: initial_max_streams_bidi %d, want %d", sni, tc.src, p.MaxStreamsBidi, tc.want)
		}
		_ = c.Close()
	}
}
