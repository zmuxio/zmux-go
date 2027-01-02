package zmuxh3

import (
	"context"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/carrier"
)

func TestWebTransportPoolLifetime(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	tr, url := draft16Server(t, nil, func(s *Server, w http.ResponseWriter, r *http.Request) {
		peer, err := s.Upgrade(w, r)
		if err == nil {
			<-peer.Context().Done()
		}
	})
	pool := NewConnPool(tr, url, nil, nil, carrier.PoolLimits{})
	defer pool.Shutdown()
	dial := pool.pool.Dial
	calls := 0
	pool.pool.Dial = func(ctx context.Context) (*wtPooled, error) {
		calls++
		wp, err := dial(ctx)
		if err == nil && calls == 1 {
			_ = wp.sess.CloseWithError(0, "")
			<-wp.sess.Context().Done()
			pool.pool.RetireConn(wp)
		}
		return wp, err
	}
	if pipe, err := pool.OpenPipe(ctx); err == nil {
		pipe.W.(*wtStream).Abort(nil)
		t.Fatal("opened on an ended session")
	}
	var group uint64
	var physical any
	var pipes []*wtStream
	defer func() {
		for _, w := range pipes {
			w.Abort(nil)
		}
	}()
	for range 2 {
		pipe, err := pool.OpenPipe(ctx)
		if err != nil {
			t.Fatal(err)
		}
		w := pipe.W.(*wtStream)
		pipes = append(pipes, w)
		if group == 0 {
			group = pipe.FateGroup
			physical = w.PhysicalCarrier()
		}
		if pipe.FateGroup != group || w.PhysicalCarrier() != physical || calls != 2 {
			t.Fatal("did not share replacement")
		}
	}
	pool.Shutdown()
	for _, w := range pipes {
		for range 2 {
			lane, err := w.OpenLane(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_, err = io.WriteString(lane, "a")
			closeErr := lane.Close()
			if err != nil || closeErr != nil {
				t.Fatalf("lane write %v, close %v", err, closeErr)
			}
		}
	}
}
