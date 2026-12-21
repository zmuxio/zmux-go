package zmuxquic

import (
	"context"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
)

func TestAdoptedALPN(t *testing.T) {
	for _, actual := range []string{"host-quic-protocol", ""} {
		t.Run("ALPN="+actual, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			serverTLS, clientTLS := tlsConfigs(t)
			serverTLS.NextProtos, clientTLS.NextProtos = nil, nil
			if actual != "" {
				serverTLS.NextProtos, clientTLS.NextProtos = []string{actual}, []string{actual}
			}
			ln, err := quic.ListenAddr("127.0.0.1:0", serverTLS, QUICConfig(nil))
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = ln.Close() }()
			client, err := dialLoopback(ctx, ln.Addr().String(), clientTLS, QUICConfig(nil), false)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = client.CloseWithError(0, "") }()
			server, err := ln.Accept(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = server.CloseWithError(0, "") }()
			listener := mustNewListener(&zmux.ListenerConfig{})
			defer func() { _ = listener.Close() }()

			serveErr := ServeConn(ctx, listener, server)
			pipe, pipeErr := OpenPipe(ctx, client, zmux.OpenRequest{})
			if serveErr != nil || pipeErr != nil {
				t.Fatalf("ServeConn: %v, OpenPipe: %v", serveErr, pipeErr)
			}
			_ = pipe.W.Close()
			_ = pipe.R.Close()
		})
	}
}
