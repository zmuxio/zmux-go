package zmuxquic

import (
	"context"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
)

// TestCloseInterruptsCreditWait: a graceful close of a pipe stream or a lane
// does not wait behind a write blocked on the peer's send credit.
func TestCloseInterruptsCreditWait(t *testing.T) {
	for _, kind := range []string{"pipe", "lane"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			srv, cli := tlsConfigs(t)
			small := &quic.Config{InitialStreamReceiveWindow: 1 << 10, MaxStreamReceiveWindow: 1 << 10}
			ln, err := quic.ListenAddr("127.0.0.1:0", srv, testQUIC(small))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = ln.Close() }()
			qc, err := dialLoopback(ctx, ln.Addr().String(), cli, testQUIC(nil), false)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = qc.CloseWithError(0, "") }()
			peer, err := ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = peer.CloseWithError(0, "") }()

			var w interface {
				Write([]byte) (int, error)
				Close() error
			}
			if kind == "pipe" {
				s, err := qc.OpenStreamSync(ctx)
				if err != nil {
					t.Fatal(err)
				}
				w = &qStream{qc: qc, s: s}
			} else {
				s, err := qc.OpenUniStreamSync(ctx)
				if err != nil {
					t.Fatal(err)
				}
				w = &laneWriter{s: s, qc: qc}
			}

			wrote := make(chan error, 1)
			go func() {
				// Far beyond the peer's 1 KiB window: blocks on credit.
				_, err := w.Write(make([]byte, 1<<20))
				wrote <- err
			}()
			select {
			case err := <-wrote:
				t.Fatalf("write returned before close: %v", err)
			case <-time.After(200 * time.Millisecond):
			}

			closed := make(chan error, 1)
			go func() { closed <- w.Close() }()
			select {
			case err := <-closed:
				if err != nil {
					t.Fatalf("close: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("Close waited behind a write blocked on send credit")
			}
			if err := <-wrote; err == nil {
				t.Fatal("interrupted write reported success")
			}
		})
	}
}
