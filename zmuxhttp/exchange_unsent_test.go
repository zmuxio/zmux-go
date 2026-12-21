package zmuxhttp

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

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
	e.UpRequests = 1 // one piece in flight: the next stays queued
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
	if _, err := p.W.Write(make([]byte, 40)); err != nil { // the open piece, no slot to seal into
		t.Fatal(err)
	}
	if n := unsentOf(t, p.W); n != 40 {
		t.Fatalf("open piece: %d", n)
	}
	if _, err := p.W.Write(make([]byte, piece-40)); err != nil { // full, still queued
		t.Fatal(err)
	}
	if n := unsentOf(t, p.W); n != piece {
		t.Fatalf("full piece: %d", n)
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
	if n != piece+7 || m != piece {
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
	if _, err := w.Write(make([]byte, 100)); err != nil { // piece 0 full and assigned, 36 open
		t.Fatal(err)
	}
	if n := unsentOf(t, w); n != 100 {
		t.Fatalf("queued: %d", n)
	}
	take := func(seq uint64) {
		c.mu.Lock()
		c.down(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/", http.NoBody),
			&exReq{kind: exKindDown, seq: seq}, true) // unlocks
	}
	take(0)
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

// Both exchange writers report a count, which is what makes a pipe on an
// exchange carrier backlog-bound (TestPreparePipeBacklogOnly in the root
// package).
var (
	_ adapter.UnsentReporter = (*exClientWriter)(nil)
	_ adapter.UnsentReporter = (*exServerWriter)(nil)
)
