package zmux

import (
	"errors"
	"io"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/shaping"
)

// A normal message error carries no proof of the accepted prefix. An
// encoder may instead have an exact result from a lower byte writer.
type terminalMessageWriter struct {
	*msgCarrier
	err     error
	partial bool
	release chan struct{}
}

func (w *terminalMessageWriter) WriteMessage(m []byte) error {
	<-w.release
	if w.partial {
		return &recordWriteError{cause: w.err, bytes: uint64(len(m) - 1)}
	}
	return w.err
}

func TestMessageProgressSettlement(t *testing.T) {
	for _, path := range []string{"record", "join", "shared"} {
		for _, name := range []string{"unknown", "zero", "partial", "lost suffix"} {
			failure := io.ErrClosedPipe
			switch name {
			case "zero":
				failure = &recordWriteError{cause: failure}
			case "lost suffix":
				failure = &unknownWriteError{cause: failure}
			}
			t.Run(path+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					x, y := msgCarriers()
					defer func() { _ = y.Close() }()
					w := &terminalMessageWriter{msgCarrier: x, err: failure, partial: name == "partial" || name == "lost suffix", release: make(chan struct{})}
					release := sync.OnceFunc(func() { close(w.release) })
					defer release()
					p := PipeIO{R: w, W: w, Framing: FramingRecords}
					cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real), Accounting: AccountingPolicy{Enabled: true}}, Security: SecurityConfig{EarlyData: EarlyData{ReturnBeforeEstablished: true}}, Shaping: ShapingConfig{Shaper: &ShapingPolicy{Factory: (&kindRecorder{padTo: 300}).factory}}}
					var c *Conn
					var finish func()
					account := "ongoing"
					switch path {
					case "shared":
						l := mustNewListener(&ListenerConfig{Config: cfg})
						defer func() { _ = l.Close() }()
						a := newAttachment(l, true)
						a.clock.outerComplete(l.clk.Now()) // the carrier handshake completed
						defer a.release()
						a.pipe = owned(p)
						bp := l.newBootstrap(a)
						defer bp.discardTest()
						if err := bp.sendShared(t.Context(), a); err != nil {
							t.Fatal(err)
						}
						if err := bp.establish(t.Context(), a, CarrierIdentity{}); err != nil {
							t.Fatal(err)
						}
						c = bp.driver.c
						finish = func() { <-bp.offer.write.done }
					case "record":
						var err error
						c, err = Start(t.Context(), p, RoleClient, cfg)
						if err != nil {
							t.Fatal(err)
						}
						defer c.Abort(0, "")
						finish = func() { <-c.Done() }
					case "join":
						account = "handshake"
						client := mpConfig()
						client.Shaping.Shaper = &ShapingPolicy{Handshake: func(_ *shaping.HandshakeView, u *shaping.UnitPlan) bool { u.Pad = 80; return true }}
						e := newMemMPEnv(t, client, mpConfig())
						c = e.client
						done := make(chan error, 1)
						go func() { _, err := c.AddPipe(t.Context(), p, PipeOptions{}); done <- err }()
						finish = func() {
							if err := <-done; err == nil {
								t.Fatal("failed message attached")
							}
						}
					}
					synctest.Wait()
					reserved := c.Shaping().Readings().Accounts[account].ReservedBytes
					if reserved == 0 {
						t.Fatal("no increment pending")
					}
					release()
					finish()
					synctest.Wait()
					r := c.Shaping().Readings().Accounts[account]
					var unresolved uint64
					switch name {
					case "unknown":
						unresolved = reserved
					case "lost suffix":
						unresolved = reserved - r.ConsumedBytes
					}
					if w.partial && (r.ConsumedBytes < reserved-1 || r.ConsumedBytes > reserved) || !w.partial && r.ConsumedBytes != 0 ||
						r.ReservedBytes != 0 || r.UnresolvedBytes != unresolved {
						t.Errorf("settled %+v for %d reserved, want %d unresolved", r, reserved, unresolved)
					}
				})
			})
		}
	}
}

func TestMessageProgressEvidence(t *testing.T) {
	for _, kind := range []string{"complete", "partial", "unknown", "lost suffix"} {
		t.Run(kind, func(t *testing.T) {
			x, y := msgCarriers()
			defer func() { _ = y.Close() }()
			w := &terminalMessageWriter{msgCarrier: x, release: make(chan struct{})}
			close(w.release)
			var want RecordTotals
			switch kind {
			case "complete":
				w.err = &recordWriteError{cause: io.ErrClosedPipe, complete: true}
				want = RecordTotals{Bytes: 5, Records: 1}
			case "partial":
				w.err = &recordWriteError{cause: io.ErrClosedPipe, bytes: 2}
				want = RecordTotals{PartialBytes: 2}
			case "unknown":
				w.err = io.ErrClosedPipe
				want = RecordTotals{Imprecise: true}
			case "lost suffix":
				w.err = &recordWriteError{cause: &unknownWriteError{cause: io.ErrClosedPipe}, bytes: 2}
				want = RecordTotals{PartialBytes: 2, Imprecise: true}
			}
			var receipt core.OfferedRecord
			got, err := writeOffered(PipeIO{W: w, Framing: FramingRecords}, []byte("data"), &receipt)
			prefix := int(want.PartialBytes + 4*want.Records)
			if !errors.Is(err, io.ErrClosedPipe) || got != want || receipt.Unknown != want.Imprecise || receipt.Written != prefix {
				t.Errorf("totals %+v, proved %d, unknown %v, err %v", got, receipt.Written, receipt.Unknown, err)
			}
		})
	}
}
