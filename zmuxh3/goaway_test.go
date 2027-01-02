package zmuxh3

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

func TestOwnedClientGoAway(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	serverTLS, clientTLS := tlsConfigs(t)
	ln, err := quic.ListenAddr("127.0.0.1:0", http3.ConfigureTLSConfig(serverTLS), &quic.Config{MaxIncomingStreams: 1})
	if err != nil {
		t.Fatal(err)
	}
	finish := make(chan struct{})
	old := &http3.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		select {
		case <-finish:
			_, _ = w.Write([]byte("old"))
		case <-r.Context().Done():
		}
	})}
	next := &http3.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, e := io.ReadAll(io.LimitReader(r.Body, 4))
		if e != nil || string(data) != "new" {
			t.Error("request body lost")
		}
		_, _ = w.Write(data)
	})}
	var wg sync.WaitGroup
	wg.Go(func() {
		for _, srv := range []*http3.Server{old, next} {
			qc, e := ln.Accept(ctx)
			if e != nil {
				return
			}
			wg.Go(func() { defer func() { _ = qc.CloseWithError(0, "") }(); _ = srv.ServeQUICConn(qc) })
		}
	})
	client, tr := HTTPClient(clientTLS, nil)
	defer func() {
		cancel()
		_ = tr.Close()
		_ = ln.Close()
		_ = old.Close()
		_ = next.Close()
		wg.Wait()
	}()
	target := ln.Addr().String()
	get := func() *http.Response {
		req, e := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+target, http.NoBody)
		if e != nil {
			t.Fatal(e)
		}
		resp, e := client.Do(req)
		if e != nil {
			t.Fatal(e)
		}
		return resp
	}
	first := get()
	defer func() { _ = first.Body.Close() }()
	tr.mu.Lock()
	c := tr.conn[target].c
	tr.mu.Unlock()
	wg.Go(func() { _ = old.Shutdown(ctx) })
	// The first request holds all stream credit. GOAWAY unblocks this open.
	if _, err = c.client.OpenRequestStream(ctx); err == nil || ctx.Err() != nil || c.state.qc.Context().Err() != nil {
		t.Fatalf("GOAWAY barrier: %v", err)
	}

	check := func(resp *http.Response, want string) {
		data, e := io.ReadAll(resp.Body)
		if e != nil || string(data) != want {
			t.Fatalf("got %q, %v; want %q", data, e, want)
		}
	}
	failed := 0
	for range 100 {
		req, e := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+target, io.NopCloser(strings.NewReader("new")))
		if e != nil {
			t.Fatal(e)
		}
		resp, e := client.Do(req)
		if e != nil {
			failed++
			continue
		}
		check(resp, "new")
		_ = resp.Body.Close()
	}
	if failed != 0 {
		t.Errorf("failed requests after GOAWAY: %d", failed)
	}
	tr.CloseIdleConnections()
	close(finish)
	check(first, "old")
}

func TestSharedDialDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, tr := HTTPClient(nil, nil)
		defer func() { _ = tr.Close() }()
		shared, stop := context.WithCancel(tr.ctx)
		defer stop()
		d := &clientDial{done: make(chan struct{}), cancel: stop}
		tr.conn["target"] = d
		wait := func(timeout time.Duration) <-chan error {
			result := make(chan error, 1)
			go func() {
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				_, err := tr.acquire(ctx, "target")
				result <- err
			}()
			synctest.Wait()
			return result
		}
		state := func() (waiters, dials int) {
			tr.mu.Lock()
			defer tr.mu.Unlock()
			return d.waiters, len(tr.conn)
		}
		short, long := wait(time.Second), wait(2*time.Second)
		synctest.Sleep(time.Second)
		err := <-short
		if waiters, _ := state(); !errors.Is(err, context.DeadlineExceeded) || shared.Err() != nil || waiters != 1 {
			t.Fatal("first deadline cancelled another waiter")
		}
		synctest.Sleep(time.Second)
		err = <-long
		if _, dials := state(); !errors.Is(err, context.DeadlineExceeded) || shared.Err() == nil || dials != 0 {
			t.Fatal("last deadline left shared dial running")
		}
	})
}
