package zmux

import (
	"net"
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

func TestClassifiedReaderUsesNetBudget(t *testing.T) {
	for _, kind := range []string{"join", "lane"} {
		for _, room := range []string{"reserved", "one reader"} {
			t.Run(kind+"/"+room, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					e := newMemMPEnv(t, mpConfig(), mpConfig())
					synctest.Wait()
					b := e.lst.cfg.MemoryBudget
					var extra int64
					if room == "one reader" {
						held, err := e.server.reserveReceiveFlight(newCountingCarrier())
						if err != nil {
							t.Fatal(err)
						}
						defer held.Release()
						extra = receiveFlightSize(nil)
					}
					if err := b.SetLimit(b.Used() + extra); err != nil {
						t.Fatal(err)
					}
					before := e.server.ConnectionStats().Memory.CarrierCommitted
					x, y := net.Pipe()
					defer func() { _ = x.Close() }()
					done := make(chan error, 1)
					var err error
					if kind == "join" {
						go func() { done <- e.lst.HandlePipe(t.Context(), NetPipe(y), PipeHint{}) }()
						_, err = e.client.AddPipe(t.Context(), NetPipe(x), PipeOptions{})
					} else {
						key := new(int)
						var laneKey [16]byte
						e.server.locked(func() { e.server.s.SetCarrierConn(0, key); laneKey, _ = e.server.s.LaneKey() })
						p := PipeIO{R: keyedReader{y, key}}
						go func() { done <- e.lst.HandlePipe(t.Context(), p, PipeHint{}) }()
						body := wire.AppendPipeLane(nil, laneKey[:], 0, 1)
						_, err = x.Write(append(varint.AppendVarint(nil, uint64(len(body))), body...))
					}
					setup := <-done
					if err != nil || setup != nil {
						t.Fatalf("send %v, setup %v, stats %+v", err, setup, e.lst.Stats())
					}
					synctest.Wait()
					after := e.server.ConnectionStats().Memory.CarrierCommitted
					if after != before+uint64(receiveFlightSize(y)) || b.Used() > b.Limit() || e.lst.Stats().Joins != 1 {
						t.Errorf("carrier bytes %d -> %d, used %d of %d, stats %+v", before, after, b.Used(), b.Limit(), e.lst.Stats())
					}
					checkPendingEmpty(t, e.lst)
				})
			})
		}
	}
}
