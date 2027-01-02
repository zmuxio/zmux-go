package carrierio

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestDatagramSizeConcurrentRefusal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d DatagramSize
		started, resume := make(chan struct{}), make(chan struct{})
		done := make(chan int, 1)
		go func() {
			done <- d.Get(func() (int64, bool) {
				close(started)
				<-resume
				return 1200, true
			})
		}()
		<-started
		d.Set(900)
		close(resume)
		if got := <-done; got != 900 {
			t.Errorf("old probe replaced refusal: %d", got)
		}
		changed := d.Changed()
		time.Sleep(DatagramSizeRefresh)
		if got := d.Get(func() (int64, bool) { return 1350, true }); got != 1350 {
			t.Fatalf("refreshed room %d", got)
		}
		select {
		case <-changed:
		default:
			t.Fatal("growth did not notify")
		}
	})
}
