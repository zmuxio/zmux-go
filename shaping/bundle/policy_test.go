package bundle

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/shaping/machine"
)

// A bundle's policy without an explicit budget gives a session the
// session_budget of the direction its role sends: a client up (23), a
// server down (29). An explicit budget (41) wins at both ends.
func TestBundleWithoutBudgetTakesTheDirectionOfTheRole(t *testing.T) {
	raw := `{"session_budget":{"up":{"wire":{"ceiling":23,"initial":23}},` +
		`"down":{"wire":{"ceiling":29,"initial":29}}},"kinds":{"default":[{}]}}`
	b, err := Parse([]byte(raw), ParseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	implied := b.Policy(machine.Options{})
	explicit := b.Policy(machine.Options{})
	explicit.Budget = func() shaping.Budget { return shaping.Budget{Wire: &shaping.Account{Ceiling: 41, Initial: 41}} }
	for _, c := range []struct {
		policy       *zmux.ShapingPolicy
		client, serv uint64
	}{{implied, 23, 29}, {explicit, 41, 41}} {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		a, s := net.Pipe()
		done := make(chan *zmux.Conn, 1)
		go func() {
			sc, err := zmux.Server(ctx, s, &zmux.Config{Shaping: c.policy})
			if err != nil {
				t.Error(err)
			}
			done <- sc
		}()
		cc, err := zmux.Client(ctx, a, &zmux.Config{Shaping: c.policy})
		if err != nil {
			t.Fatal(err)
		}
		sc := <-done
		if sc == nil {
			t.FailNow()
		}
		if got := cc.ShapingMeters().WireLeft; got != c.client {
			t.Errorf("client (up) wire left %d, want %d", got, c.client)
		}
		if got := sc.ShapingMeters().WireLeft; got != c.serv {
			t.Errorf("server (down) wire left %d, want %d", got, c.serv)
		}
		_ = cc.Close()
		_ = sc.Close()
		cancel()
	}
}
