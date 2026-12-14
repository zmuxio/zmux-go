package zmuxh3

import (
	"net"
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/budgettest"
)

type grantStream struct{ net.Conn }

func (s grantStream) CancelWrite(StreamErrorCode) { _ = s.Close() }
func TestAdapterGrants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		defer func() { _ = a.Close(); _ = b.Close() }()
		c := zmux.NetPipe(a)
		c.W = &wtWriter[grantStream]{s: grantStream{a}}
		budgettest.Adapter(t, c, zmux.NetPipe(b))
	})
}
