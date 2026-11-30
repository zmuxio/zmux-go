package zmux

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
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

// A per-peer SessionConfig picks the configuration by SNI: the parameters
// the listener writes first are the chosen configuration's (crypto/tls
// writes nothing before completion, so they are its first bytes after it).
func TestListenerParamsFollowSNIConfig(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	srvTLS, cliTLS := selfSignedTLS(t)
	pick := func(n int64) *Config { c := mpConfig(); c.MaxIncomingStreams = n; return c }
	l := mustNewListener(&ListenerConfig{Config: mpConfig(), SessionConfig: func(_ context.Context, info *CarrierInfo, _ any) (*Config, error) {
		if info.TLS != nil && info.TLS.ServerName == "chosen.test" {
			return pick(7), nil
		}
		return pick(9), nil
	}})
	defer func() { _ = l.Close() }()
	for _, sni := range []string{"chosen.test", "other.test"} {
		a, b := tcpPair(t)
		go func() { _ = l.HandlePipe(ctx, NetPipe(tls.Server(b, srvTLS)), PipeHint{}) }()
		cc := cliTLS.Clone()
		cc.ServerName, cc.InsecureSkipVerify = sni, true
		c := tls.Client(a, cc)
		_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
		rec := readParamsRecord(t, c)
		var p wire.Params
		_, n := varint.ConsumeVarint(rec)
		body := rec[n:]
		_, n = varint.ConsumeVarint(body)
		size, m := varint.ConsumeVarint(body[n:])
		if err := wire.DecodeParams(body[n+m:n+m+int(size)], &p); err != nil {
			t.Fatal(err)
		}
		want := uint64(9)
		if sni == "chosen.test" {
			want = 7
		}
		if p.MaxStreamsBidi != want {
			t.Fatalf("SNI %s: initial_max_streams_bidi %d, want %d", sni, p.MaxStreamsBidi, want)
		}
		_ = c.Close()
	}
}
