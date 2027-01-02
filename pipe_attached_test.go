package zmux

import (
	"testing"
	"testing/synctest"
)

// OnPipeAttached runs once for each pipe, with handles of the accepted session.
func TestListenerPipeAttached(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		type callback struct {
			conn *Conn
			pipe *Pipe
		}
		started := make(chan callback, 4)
		e := newMemMPEnvOn(t, mpConfig(), &ListenerConfig{Config: mpConfig(), OnPipeAttached: func(c *Conn, p *Pipe) {
			started <- callback{c, p}
		}})
		check := func(id PipeID) {
			t.Helper()
			synctest.Wait()
			if len(started) != 1 {
				t.Fatalf("%d callbacks for pipe %d, want 1", len(started), id)
			}
			cb := <-started
			if p, ok := e.server.Pipe(id); cb.conn != e.server || !ok || cb.pipe.end != p.end {
				t.Fatalf("callback = %+v, want session %p and pipe %d", cb, e.server, id)
			}
		}
		check(0)
		check(e.addPipe(t, PipeOptions{}).ID())
	})
}
