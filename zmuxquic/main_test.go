package zmuxquic

import (
	"context"
	"crypto/tls"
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

// dialLoopback is quic.DialAddr (quic.DialAddrEarly when early) through
// the package's own dial, whose socket is bound to the loopback address
// for a loopback server (see carrierio.DialPacket).
func dialLoopback(ctx context.Context, addr string, tlsConf *tls.Config, conf *quic.Config, early bool) (*quic.Conn, error) {
	qc, _, err := dialNative(ctx, addr, tlsConf, conf, early)
	return qc, err
}

// dialNative lets transport tests observe the early connection directly.
func dialNative(ctx context.Context, addr string, tlsConf *tls.Config, conf *quic.Config, early bool) (*quic.Conn, <-chan struct{}, error) {
	dial := quic.Dial
	if early {
		dial = quic.DialEarly
	}
	return dialConnection(ctx, addr, tlsConf, conf, dial)
}
