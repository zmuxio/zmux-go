package zmuxquic

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
)

func TestConnectionFaultAcrossStreams(t *testing.T) {
	srv, cli := tlsConfigs(t)
	ln, err := quic.ListenAddr(net.JoinHostPort(net.IPv6loopback.String(), "0"), srv, testQUIC(nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var ids []zmux.CarrierID
	var calls []func() error
	for range 2 {
		qc, err := dialLoopback(ctx, ln.Addr().String(), cli, testQUIC(nil))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = qc.CloseWithError(0, "") })
		peer, err := ln.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = peer.CloseWithError(0, "") })
		id := zmux.CarrierID(carrierstats.Cached(ConnectionSampler(qc)).ID)
		ids = append(ids, id)
		var readers []io.Reader
		var writers []io.Writer
		for range 8 {
			p, err := openPipe(ctx, &qc)
			if err != nil {
				t.Fatal(err)
			}
			readers = append(readers, p.R)
			writers = append(writers, p.W)
			for range 2 {
				lane, err := p.W.(*qStream).OpenLane(ctx)
				if err != nil {
					t.Fatal(err)
				}
				writers = append(writers, lane)
			}
		}
		reset, err := openPipe(ctx, &qc)
		if err != nil {
			t.Fatal(err)
		}
		if err := reset.R.Close(); err != nil {
			t.Fatal(err)
		}
		calls = append(calls, func() error {
			if err := qc.CloseWithError(1, ""); err != nil {
				return err
			}
			_, err := reset.R.Read(make([]byte, 1))
			if _, ok := errors.AsType[*zmux.CarrierFaultError](err); ok || err == nil {
				t.Errorf("stream cancellation: %v", err)
			}
			check := func(err error) {
				fault, ok := errors.AsType[*zmux.CarrierFaultError](err)
				if !ok || fault.CarrierID != id || fault.Generation != 1 {
					t.Errorf("connection failure: %T %v", err, err)
				}
			}
			for _, r := range readers {
				_, err := r.Read(make([]byte, 1))
				check(err)
			}
			for _, w := range writers {
				_, err := w.Write([]byte{1})
				check(err)
			}
			return nil
		})
	}
	if ids[0] == ids[1] {
		t.Fatal("different connections share an identity")
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for _, call := range calls {
		wg.Go(func() {
			<-start
			if err := call(); err != nil {
				t.Error(err)
			}
		})
	}
	close(start)
	wg.Wait()
}
