package zmux

import (
	"context"
	"crypto/tls"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

// ConnectionState reports the QMux version, the TLS state and ALPN of the
// bootstrap carrier, suspension, and the datagram limits of the session and
// of a stream.
func TestSessionInfoNegotiation(t *testing.T) {
	leakcheck.Check(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	scfg, ccfg := selfSignedTLS(t)
	scfg.NextProtos, ccfg.NextProtos = []string{DefaultALPN}, []string{DefaultALPN}
	a, b := tcpPair(t)
	cfg := &Config{EnableDatagrams: true}
	type res struct {
		c   *Conn
		err error
	}
	ch := make(chan res, 1)
	go func() { c, err := Start(ctx, NetPipe(tls.Server(a, scfg)), RoleServer, cfg); ch <- res{c, err} }()
	cc, err := Start(ctx, NetPipe(tls.Client(b, ccfg)), RoleClient, cfg)
	if err != nil {
		t.Fatal(err)
	}
	r := <-ch
	if r.err != nil {
		t.Fatal(r.err)
	}
	sc := r.c
	defer func() { _ = cc.Close(); _ = sc.Close(); waitDone(t, cc); waitDone(t, sc) }()
	echoOnce(t, ctx, cc, sc)
	st := cc.Info()
	if st.QMuxVersion != "draft-02" || st.TLS == nil || !st.TLS.HandshakeComplete || st.ApplicationProtocol != DefaultALPN || st.Suspended {
		t.Fatalf("state %+v", st)
	}
	if cc.MaxDatagramPayload() <= 0 {
		t.Fatalf("session datagram limit %d", cc.MaxDatagramPayload())
	}
	s, err := cc.TryOpenBi()
	if err != nil {
		t.Fatal(err)
	}
	before := s.MaxDatagramPayload(0)
	if before <= 0 || before >= cc.MaxDatagramPayload() {
		t.Fatalf("stream datagram limit %d, session %d", before, cc.MaxDatagramPayload())
	}
	if err := s.TrySendDatagram(0, make([]byte, before), DatagramSendOptions{}); err != nil {
		t.Fatalf("a datagram of the reported size: %v", err)
	}
	if after := s.MaxDatagramPayload(0); after < before || after+1 != cc.MaxDatagramPayload() {
		t.Fatalf("stream datagram limit %d after the identifier, session %d", after, cc.MaxDatagramPayload())
	}
	if s.MaxDatagramPayload(1<<20) >= s.MaxDatagramPayload(0) {
		t.Fatal("context identifier not counted")
	}
	// A plain carrier: no TLS, no application protocol.
	p, q := tcpPair(t)
	go func() { c, err := Start(ctx, NetPipe(p), RoleServer, nil); ch <- res{c, err} }()
	pc, err := Start(ctx, NetPipe(q), RoleClient, nil)
	if err != nil {
		t.Fatal(err)
	}
	r = <-ch
	if r.err != nil {
		t.Fatal(r.err)
	}
	defer func() { _ = pc.Close(); _ = r.c.Close(); waitDone(t, pc); waitDone(t, r.c) }()
	if st := pc.Info(); st.TLS != nil || st.ApplicationProtocol != "" || st.QMuxVersion != QMuxVersion || pc.MaxDatagramPayload() != 0 {
		t.Fatalf("plain state %+v", st)
	}
}
