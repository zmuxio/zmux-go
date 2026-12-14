package streamio

import (
	"net"
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/budgettest"
)

type grantWriter struct {
	stream net.Conn
	writer Writer
}

func (w *grantWriter) Write(p []byte) (int, error) { return w.writer.Write(w.stream, p) }
func (w *grantWriter) Close() error                { return w.writer.Close(w.stream) }
func TestAdapterGrants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		defer func() { _ = a.Close(); _ = b.Close() }()
		c := zmux.NetPipe(a)
		c.W = &grantWriter{stream: a}
		budgettest.Adapter(t, c, zmux.NetPipe(b))
	})
}
