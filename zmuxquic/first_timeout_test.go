package zmuxquic

import (
	"testing"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go"
)

func TestServeClosesMissingFirstStream(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1, 0))
	cfg := &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(clk)}} // the default 10s handshake
	l, addr, client, ctx := serveAdmissionFixture(t, cfg, nil)
	qc, err := dialLoopback(ctx, addr, client, QUICConfig(nil), false)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = qc.CloseWithError(0, "") }()
	due := clk.Now().Add(l.Adapter().FirstRecordTimeout())
	if err := clk.WaitDeadline(ctx, due); err != nil {
		t.Fatal(err)
	}
	clk.AdvanceTo(due)
	select {
	case <-qc.Context().Done():
	case <-ctx.Done():
		t.Fatalf("unclaimed QUIC connection survived the first stream deadline, stats %+v", l.Stats())
	}
	if got := l.Stats(); got.TimedOut != 1 || got.SetupFailures != 0 {
		t.Errorf("timeout counted as %+v", got)
	}
}
