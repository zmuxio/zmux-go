package zmux_test

import (
	"net"
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/budgettest"
)

// TestNetPipeGrants runs the shared carrier admission contract on the plain
// byte-stream carrier that the adapter modules build on.
func TestNetPipeGrants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		defer func() { _ = a.Close(); _ = b.Close() }()
		budgettest.Adapter(t, zmux.NetPipe(a), zmux.NetPipe(b))
	})
}
