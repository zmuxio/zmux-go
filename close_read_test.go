package zmux

import (
	"bytes"
	"io"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// slowCloser takes a second to close.
type slowCloser struct {
	io.Reader
	closed atomic.Int32
}

func (r *slowCloser) Close() error {
	time.Sleep(time.Second)
	r.closed.Add(1)
	return nil
}

// A reader that ends while its half is being closed does not wait for that.
func TestCloseReadDoesNotWaitForAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := &slowCloser{Reader: new(bytes.Reader)}
		h := newHalfCloser(PipeIO{R: r})
		h.take(func() {})
		go h.closeRead()
		synctest.Wait()
		start := time.Now()
		h.closeRead()
		if d := time.Since(start); d != 0 {
			t.Errorf("the second close waited %v", d)
		}
		time.Sleep(time.Second)
		h.closeAll(false, nil)
		if n := r.closed.Load(); n != 1 {
			t.Errorf("closed %d times, want 1", n)
		}
	})
}
