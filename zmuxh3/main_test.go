package zmuxh3

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"syscall"
	"testing"

	"github.com/quic-go/quic-go"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

// TestMain fails the binary on goroutines the tests leave behind.
func TestMain(m *testing.M) { leakcheck.Main(m) }

// mustNewListener is zmux.NewListener for a configuration the test knows
// valid.
func mustNewListener(cfg *zmux.ListenerConfig) *zmux.Listener {
	l, err := zmux.NewListener(cfg)
	if err != nil {
		panic(err)
	}
	return l
}

// dialLoopback is quic.DialAddr through the package's own dial, whose
// socket is bound to the loopback address for a loopback server (see
// carrierio.DialPacket). tlsConf is not modified.
func dialLoopback(ctx context.Context, addr string, tlsConf *tls.Config, conf *quic.Config) (*quic.Conn, error) {
	return dialQUIC(ctx, addr, tlsConf.Clone(), conf, nil)
}

func TestTransportCongestionControl(t *testing.T) {
	conf := &quic.Config{CongestionControl: quic.CongestionControlPrague}
	_, transport := HTTPClient(nil, conf)
	defer func() { _ = transport.Close() }()
	if transport.quic.CongestionControl != conf.CongestionControl || wtQUICConfig(conf).CongestionControl != conf.CongestionControl {
		t.Fatal("lost QUIC congestion controller")
	}
}

func TestClientSocketSetup(t *testing.T) {
	denied := errors.New("denied")
	d := &net.Dialer{Control: func(_, _ string, _ syscall.RawConn) error { return denied }}
	const target = "https://127.0.0.1:9/"
	_, transport := HTTPClient(nil, nil)
	transport.Dialer = d
	defer func() { _ = transport.Close() }()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, target, http.NoBody)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := transport.RoundTrip(req)
	if err == nil {
		_ = resp.Body.Close()
	}
	if !errors.Is(err, denied) {
		t.Fatalf("HTTP/3 setup: %v", err)
	}
	wt := &Transport{Dialer: d}
	defer func() { _ = wt.Close() }()
	if _, err = Dial(t.Context(), wt, target, nil, nil); !errors.Is(err, denied) {
		t.Fatalf("WebTransport setup: %v", err)
	}
}
