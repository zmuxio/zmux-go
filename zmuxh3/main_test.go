package zmuxh3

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

// dialLoopback is quic.DialAddr through the package's own dial, whose
// socket is bound to the loopback address for a loopback server (see
// carrierio.DialPacket). tlsConf is not modified.
func dialLoopback(ctx context.Context, addr string, tlsConf *tls.Config, conf *quic.Config) (*quic.Conn, error) {
	return dialQUIC(ctx, addr, tlsConf.Clone(), conf)
}
