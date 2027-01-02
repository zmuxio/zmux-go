package zmuxquic

import (
	"context"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
)

// OnPipeAttached runs once for each pipe that ServeConn hands to a listener.
func TestServeConnPipeAttached(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	srv, cli := tlsConfigs(t)
	ql, err := quic.ListenAddr("127.0.0.1:0", srv, QUICConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ql.Close() }()
	type attached struct {
		session *zmux.Conn
		pipe    *zmux.Pipe
	}
	started := make(chan attached, 3)
	listener := mustNewListener(&zmux.ListenerConfig{Config: mpConfig(), OnPipeAttached: func(s *zmux.Conn, p *zmux.Pipe) {
		started <- attached{s, p}
	}})
	defer func() { _ = listener.Close() }()
	clientCarrier, err := dialLoopback(ctx, ql.Addr().String(), cli, QUICConfig(nil))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = clientCarrier.CloseWithError(0, "") }()
	serverCarrier, err := ql.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = serverCarrier.CloseWithError(0, "") }()
	if err := ServeConn(ctx, listener, serverCarrier); err != nil {
		t.Fatal(err)
	}
	open := func() zmux.PipeIO {
		t.Helper()
		p, err := OpenPipe(ctx, clientCarrier, zmux.OpenRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	client, err := zmux.Start(ctx, open(), zmux.RoleClient, mpConfig())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Abort(0, "")
	server, err := listener.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Abort(0, "")
	check := func(id zmux.PipeID) {
		t.Helper()
		select {
		case a := <-started:
			if _, ok := server.Pipe(id); a.session != server || a.pipe.ID() != id || !ok {
				t.Fatalf("callback for pipe %v, want pipe %v on the accepted session", a.pipe.ID(), id)
			}
		case <-ctx.Done():
			t.Fatal("missing callback", ctx.Err())
		}
		if n := len(started); n != 0 {
			t.Fatalf("%d extra callbacks", n)
		}
	}
	check(0)
	p, err := client.AddPipe(ctx, open(), zmux.PipeOptions{ReturnOnReply: true})
	if err != nil {
		t.Fatal(err)
	}
	check(p.ID())
}
