package zmuxquic

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
)

// lossyConn drops every eighth full-sized packet it sends.
type lossyConn struct {
	net.PacketConn
	full atomic.Uint64
}

func (c *lossyConn) WriteTo(b []byte, to net.Addr) (int, error) {
	if len(b) >= 1200 && c.full.Add(1)%8 == 0 {
		return len(b), nil
	}
	return c.PacketConn.WriteTo(b, to)
}

// A server that only sends a download reports the loss of its carrier to the
// client, although nobody reads the server's statistics. Bursts too far apart
// for a delivery window are reported like a steady download.
func TestPeerReportsDownloadLoss(t *testing.T) {
	t.Run("intermittent", func(t *testing.T) { testPeerDownloadLoss(t, 50*time.Millisecond) })
	t.Run("continuous", func(t *testing.T) { testPeerDownloadLoss(t, 0) })
}

// testPeerDownloadLoss downloads 16 KB chunks with pause after each.
func testPeerDownloadLoss(t *testing.T, pause time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	udp, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	transport := &quic.Transport{Conn: &lossyConn{PacketConn: udp}}
	srv, cli := tlsConfigs(t)
	ln, err := transport.ListenEarly(srv, testQUIC(nil))
	if err != nil {
		t.Fatal(err)
	}
	cfg := &zmux.Config{Scheduling: zmux.Scheduling{PeerQuality: true}}
	l := mustNewListener(&zmux.ListenerConfig{Config: cfg})
	served, sent := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(served)
		_ = Serve(ctx, l, ln)
	}()
	client, err := Connect(ctx, udp.LocalAddr().String(), cli, testQUIC(nil), zmux.DialOptions{}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(sent)
		server, err := l.Accept(ctx)
		if err != nil {
			return
		}
		st, err := server.OpenUni(ctx)
		if err != nil {
			return
		}
		chunk := make([]byte, 16<<10)
		for ctx.Err() == nil {
			if _, err := st.Write(chunk); err != nil {
				return
			}
			time.Sleep(pause)
		}
	}()
	defer func() {
		cancel()
		_ = client.Close()
		_ = l.Close()
		_ = ln.Close()
		_ = transport.Close()
		_ = udp.Close()
		<-served
		<-sent
	}()

	log, err := client.Observation().EnableDirectionObservations(256)
	if err != nil {
		t.Fatal(err)
	}
	st, err := client.AcceptUni(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = io.Copy(io.Discard, st) }()
	var dst [32]zmux.DirectionObservation
	for {
		read, err := client.Observation().ReadDirectionObservations(log.Cursor, dst[:])
		if err != nil {
			t.Fatal(err)
		}
		for _, o := range dst[:read.Count] {
			loss := o.PhysicalLoss
			if loss == nil || loss.Lost == 0 {
				continue
			}
			if o.Source != zmux.QualityPeer || o.Direction != zmux.Receive || loss.EvidenceSource != zmux.QualityPeer {
				t.Fatalf("loss observation = %+v", o)
			}
			rate, ok := loss.Rate()
			if !ok || rate > 0.5 || loss.Interval < 900*time.Millisecond || loss.SampledAt.After(time.Now()) {
				t.Fatalf("peer loss = %+v", loss)
			}
			return
		}
		log = read
		select {
		case <-read.Changed:
		case <-ctx.Done():
			t.Fatal("the client saw no peer loss")
		}
	}
}
