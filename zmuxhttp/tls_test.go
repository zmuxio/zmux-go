package zmuxhttp

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/testcert"
)

func TestServeTLSListeners(t *testing.T) {
	cert, roots := testcert.Local(t)
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}}
	type hostKey struct{}
	var calls atomic.Int32
	srv := &http.Server{TLSConfig: cfg, ConnContext: func(ctx context.Context, c net.Conn) context.Context {
		calls.Add(1)
		return context.WithValue(ctx, hostKey{}, c)
	}, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := r.Context().Value(carrierConnKey{})
		if c == nil || c != r.Context().Value(hostKey{}) || carrierio.InputOf(c) == nil || r.ProtoMajor != 2 {
			t.Errorf("connection %T, protocol %s", c, r.Proto)
		}
		w.WriteHeader(http.StatusNoContent)
	})}
	tr := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, ServerName: testcert.LocalName}, ForceAttemptHTTP2: true}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr}
	var listeners []net.Listener
	done := make(chan error, 2)
	defer func() {
		_ = srv.Close()
		for range listeners {
			if err := <-done; !errors.Is(err, http.ErrServerClosed) {
				t.Errorf("ServeTLS: %v", err)
			}
		}
	}()
	for range cap(done) {
		ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, ln)
		go func() { done <- ServeTLS(srv, ln, "", "") }()
	}
	for _, ln := range listeners {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+ln.Addr().String(), http.NoBody)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatal(resp.Status)
		}
	}
	if err := srv.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 2 || srv.TLSConfig != cfg {
		t.Fatalf("host calls %d, config retained %t", calls.Load(), srv.TLSConfig == cfg)
	}
}
