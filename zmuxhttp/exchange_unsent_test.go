package zmuxhttp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/adapter"
)

// unsentOf is w's reported count; w must report one.
func unsentOf(t *testing.T, w any) uint64 {
	t.Helper()
	r, ok := w.(adapter.UnsentReporter)
	if !ok {
		t.Fatalf("%T is no UnsentReporter", w)
	}
	n, ok := r.Unsent()
	if !ok {
		t.Fatalf("%T cannot tell its count", w)
	}
	return n
}

// The client's uplink counts the bytes no request carries yet: the open
// piece and the sealed pieces not handed to the transport. A held request
// keeps its piece out of the count.
func TestExchangeClientUnsent(t *testing.T) {
	got := make(chan error, 1)
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		var header [exAuthLen]byte
		_, err := io.ReadFull(r.Body, header[:])
		if err != nil || parseExAuth(&header).kind == exKindUp {
			select {
			case got <- err:
			case <-r.Context().Done():
			case <-release:
			}
		}
		select { // held until the carrier ends
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer srv.Close()
	defer close(release) // first: the held handlers return
	const piece = 64
	x := &exCfg{AllowInsecure: true, UpPieceSize: piece, Deadline: -1}
	e := x.exchange(srv.Client(), srv.URL)
	e.UpRequests = 1 // one piece in flight
	p, err := e.Dial(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		p.W.(adapter.Aborter).Abort(nil) // ends the carrier and cancels the held requests
		_ = p.R.Close()
	}()
	if n := unsentOf(t, p.W); n != 0 {
		t.Fatalf("empty: %d", n)
	}
	if _, err := p.W.Write(make([]byte, piece)); err != nil { // sealed at once
		t.Fatal(err)
	}
	if err := <-got; err != nil {
		t.Fatal(err)
	}
	if n := unsentOf(t, p.W); n != 0 {
		t.Fatalf("handed off: %d", n)
	}
	// A sealed piece is counted until it is handed over.
	c := p.W.(*exClientWriter).c
	c.mu.Lock()
	c.ups = append(c.ups, &exUp{data: make([]byte, 7)})
	n := c.unsentLocked()
	c.ups[len(c.ups)-1].sent = true
	m := c.unsentLocked()
	c.ups = c.ups[:len(c.ups)-1]
	c.mu.Unlock()
	if n != 7 || m != 0 {
		t.Fatalf("sealed piece: %d, handed: %d", n, m)
	}
}

// The server's downlink counts the bytes no response carried yet: the open
// piece and the assigned pieces not taken by a response; a piece sent again
// is not counted again, and the count ends with the carrier.
func TestExchangeServerUnsent(t *testing.T) {
	p, err := (&exCfg{AllowInsecure: true, DownPieceSize: 64, DownWindow: 4}).config().resolve(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	p.downPiece = 64
	h := &ExchangeHandler{p: p}
	var cid [exCIDLen]byte
	key := newExKey(nil, cid[:])
	c := newExServer(h, cid, key)
	defer c.idle.Stop()
	w := &exServerWriter{c}
	if n := unsentOf(t, w); n != 0 {
		t.Fatalf("empty: %d", n)
	}
	if _, err := w.Write(make([]byte, 64)); err != nil { // piece 0 full and assigned
		t.Fatal(err)
	}
	if n := unsentOf(t, w); n != 64 {
		t.Fatalf("queued: %d", n)
	}
	take := func(seq uint64) {
		c.mu.Lock()
		c.down(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", http.NoBody),
			&exReq{kind: exKindDown, seq: seq}, true) // unlocks
	}
	take(0)
	if _, err := w.Write(make([]byte, 36)); err != nil {
		t.Fatal(err)
	}
	if n := unsentOf(t, w); n != 36 {
		t.Fatalf("piece 0 taken: %d", n)
	}
	take(0) // sent again
	if n := unsentOf(t, w); n != 36 {
		t.Fatalf("piece 0 again: %d", n)
	}
	take(1) // expired hold: the open piece goes out
	if n := unsentOf(t, w); n != 0 {
		t.Fatalf("all taken: %d", n)
	}
	if _, err := w.Write(make([]byte, 5)); err != nil {
		t.Fatal(err)
	}
	if n := unsentOf(t, w); n != 5 {
		t.Fatalf("again: %d", n)
	}
	w.Abort(nil)
	if n := unsentOf(t, w); n != 0 {
		t.Fatalf("ended: %d", n)
	}
}

var (
	_ adapter.UnsentReporter = (*exClientWriter)(nil)
	_ adapter.UnsentReporter = (*exServerWriter)(nil)
	_ adapter.BoundedSender  = (*exClientWriter)(nil)
	_ adapter.BoundedSender  = (*exServerWriter)(nil)
)

// Every response releases exactly one slot. No writer can prefill an extra
// request behind it, even past the deadline of the first piece.
func TestExchangeSlotBackpressure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &exClient{upLimit: 1, wake: make(chan struct{}, 1)}
		c.p.upPiece, c.p.coalesce = 64, 2*time.Millisecond
		c.wc.L = &c.mu
		w := &exClientWriter{c}
		if _, err := w.Write(make([]byte, 40)); err != nil {
			t.Fatal(err)
		}
		c.sealLocked(time.Now())
		if n := unsentOf(t, w); n != 40 || len(c.ups) != 0 {
			t.Fatal("partial piece sent")
		}
		done := make(chan error, 1)
		go func() { _, err := w.Write(make([]byte, 25)); done <- err }()
		synctest.Wait()
		if len(done) != 0 || c.openLen != 0 || len(c.ups) != 1 {
			t.Fatal("writer bypassed occupied slot")
		}
		c.mu.Lock()
		c.ups[0].buf.unref()
		c.ups = nil
		c.wc.Broadcast()
		c.mu.Unlock()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		time.Sleep(c.p.coalesce)
		c.sealLocked(time.Now())
		if len(c.ups) != 1 || len(c.ups[0].data) != 1 {
			t.Fatal("tail did not seal at the deadline")
		}
		c.ups[0].buf.unref()
	})
}

func TestExchangeSlotIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := &exClient{upLimit: 2, wake: make(chan struct{}, 1)}
		c.p.upPiece, c.p.coalesce = 64, time.Second
		c.wc.L = &c.mu
		w := &exClientWriter{c}
		if _, err := w.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		c.sealLocked(time.Now())
		if len(c.ups) != 1 {
			t.Fatal("idle request waited for coalescing")
		}
		if _, err := w.Write([]byte{2}); err != nil {
			t.Fatal(err)
		}
		c.sealLocked(time.Now())
		if len(c.ups) != 1 || c.openLen != 1 {
			t.Fatal("second request did not coalesce")
		}
		c.ups[0].buf.unref()
		c.open.unref()
	})
}

func TestExchangeSlotSingle(t *testing.T) {
	var s pieceSizing
	now := time.Now()
	s.delivered(1, 1, 999918, now.Add(-time.Millisecond), now)
	s.delivered(999918, 1, 999918, now, now.Add(801*time.Millisecond))
	if s.size(999918, now.Add(time.Second)) > 128<<10 {
		t.Fatal("one slot held a whole piece on a short slow link")
	}
}

func TestExchangeSlotDownIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, err := (&exCfg{AllowInsecure: true, Coalesce: time.Second}).config().resolve(nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		var cid [exCIDLen]byte
		c := newExServer(&ExchangeHandler{p: p}, cid, newExKey(nil, cid[:]))
		w := &exServerWriter{c}
		defer w.Abort(nil)
		c.slots, c.nheld = 2, 2
		write := func() {
			if _, err := w.Write([]byte{1}); err != nil {
				t.Fatal(err)
			}
		}
		write()
		if c.pieces[0] == nil {
			t.Fatal("idle response held")
		}
		c.pieces[0].sent = true
		write()
		assigned := func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.pieces[1] != nil
		}
		if assigned() {
			t.Fatal("second response skipped coalescing")
		}
		time.Sleep(p.coalesce)
		synctest.Wait()
		if !assigned() {
			t.Fatal("coalescing deadline missed")
		}
		c.pieces[1].sent = true
		write()
		// An UP can carry the last Down Ack while a DOWN is held.
		c.serveRequest(httptest.NewRecorder(), nil, &exReq{kind: exKindUp, ack: 2}, getExBuf(1), false)
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.pieces[2] == nil {
			t.Fatal("last acknowledgement left an idle response waiting")
		}
	})
}
