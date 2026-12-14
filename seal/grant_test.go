package seal_test

import (
	"net"
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/budgettest"
)

func TestAdapterGrants(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		defer func() { _ = a.Close(); _ = b.Close() }()
		f := newFixture(t)
		c, s, err, serr := establishPair(t, t.Context(), &f.client, &f.server, zmux.NetPipe(a), zmux.NetPipe(b))
		if err != nil || serr != nil {
			t.Fatal(err, serr)
		}
		budgettest.Adapter(t, c, s)
	})
}
