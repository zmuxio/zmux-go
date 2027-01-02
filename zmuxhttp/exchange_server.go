package zmuxhttp

import (
	"bytes"
	"context"
	"crypto/hmac"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/admit"
	"github.com/zmuxio/zmux-go/internal/httpx"
	"github.com/zmuxio/zmux-go/internal/labels"
)

// ExchangeHandler serves HTTP exchange carriers (see
// ExchangeConfig) into a Listener: every carrier is handed to
// zmux.Listener.HandlePipe as a bidirectional carrier that starts or joins a
// session. Mount it at the path (or path prefix) that the clients' URL
// template points to; the request target and headers are otherwise
// ignored. The bytes it holds for its carriers count against the
// listener's memory budget.
//
// Once the listener is closed (zmux.Listener.Close or Shutdown) or the handler
// is, a request for a new carrier is answered with GONE, so the client
// fails it at once. Carriers already serving sessions continue: they end
// with their sessions, as other carriers do, or all at once with Close.
type ExchangeHandler struct {
	ctx      context.Context
	l        *zmux.Listener
	cancel   context.CancelFunc
	nonces   *admit.ReplayFilter
	carriers map[[exCIDLen]byte]*exServer
	gone     map[[exCIDLen]byte]*exKey
	o        Options
	goneQ    []exGone // in expiry order
	p        exParams
	wg       sync.WaitGroup // HandlePipe goroutines
	mu       sync.Mutex
	closed   bool
}

type exGone struct {
	until time.Time
	cid   [exCIDLen]byte
}

// NewExchangeHandler returns a handler that serves exchange carriers
// into l. o (nil: the defaults) holds the endpoint's HTTP options, the same
// as NewHandler's, and the server's own settings: Options.Next serves the
// requests that are not authenticated exchange requests and
// zmux.VerdictFallback, Options.Trusted resolves a request's source, and
// Options.PairField tells a split half from an exchange request. cfg is what
// the clients' Exchange values agree on. The listener's admission decides on
// the request that creates a carrier, on its head (zmux.CarrierInfo.Stage StageHead):
// Peek does not apply. An invalid o or cfg (without a PSK and AllowInsecure,
// a negative field) is a zmux.ErrInvalidConfig error.
func NewExchangeHandler(l *zmux.Listener, o *ExchangeOptions, cfg ExchangeConfig) (*ExchangeHandler, error) {
	var ho *Options
	if o != nil {
		ho = &o.Options
	}
	if err := ho.Validate(); err != nil {
		return nil, err
	}
	p, err := cfg.resolve(nil, o)
	if err != nil {
		return nil, err
	}
	h := &ExchangeHandler{l: l, p: p,
		carriers: map[[exCIDLen]byte]*exServer{}, gone: map[[exCIDLen]byte]*exKey{}}
	if ho != nil {
		h.o = *ho
	}
	// Stamps are whole seconds, checked against MaxClockSkew first: the
	// window takes the second of rounding.
	if h.nonces, err = admit.NewReplayFilter(admit.ReplayConfig{Window: p.skew.Truncate(time.Second) + time.Second, Max: p.nonceCache}); err != nil {
		return nil, err
	}
	h.ctx, h.cancel = context.WithCancel(context.Background())
	return h, nil
}

// Close fails every carrier, refuses new requests and returns once the
// carriers' pipes have ended.
func (h *ExchangeHandler) Close() error {
	h.mu.Lock()
	h.closed = true
	cs := make([]*exServer, 0, len(h.carriers))
	for _, c := range h.carriers {
		cs = append(cs, c)
	}
	h.mu.Unlock()
	for _, c := range cs {
		c.fail(net.ErrClosed)
	}
	h.cancel()
	h.wg.Wait()
	return nil
}

// ServeHTTP answers one exchange request. Every request holds a slot of
// the listener (zmux.ListenerConfig.Limits.MaxPending) from its arrival until its authentication header has been
// authenticated (one that creates a carrier keeps them until the carrier
// enters a session); a request without a free slot is answered 503. The
// server reads the 66-byte authentication header within the listener's
// FirstRecordTimeout and authenticates it before it reads anything else; a
// request that is not an authenticated, fresh exchange request is served
// by the fallback (Options.Next) with the bytes read replayed, and
// changes nothing. The rest of the body is read within the handshake
// timeout, into a buffer that grows with the bytes that arrive, and its
// Data MAC verified before the request is acted on; a body that ends
// early, arrives late or does not verify is answered 400 and changes
// nothing.
func (h *ExchangeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.serveClass(w, r, h.o.Classify(r), &h.o)
}

func (h *ExchangeHandler) serveClass(w http.ResponseWriter, r *http.Request, class Class, o *Options) {
	if class != ClassExchange {
		o.Fallback(w, r)
		return
	}
	if zmux.EarlyRequest(r) {
		w.WriteHeader(http.StatusTooEarly)
		h.l.Adapter().CountSetupFailure() // it needs the handshake: no pipe input
		return
	}
	arrived := h.l.Adapter().Clock().Now()
	a, err := h.l.Adapter().Arrive(o.Trusted.RequestSource(r))
	switch {
	case errors.Is(err, net.ErrClosed):
		// A closed listener takes no carrier and holds nothing: its
		// requests are authenticated to answer GONE.
	case err != nil:
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer a.Release() // nothing once a carrier took the slots
	authLen, minLen := exAuthLen, exReqOverhead
	limit := exReqOverhead + h.p.upLimit
	if h.p.b64 {
		authLen, minLen, limit = b64Len(exAuthLen), b64Len(exReqOverhead), b64Len(limit)
	}
	if r.ContentLength < int64(minLen) || r.ContentLength > int64(limit) {
		a.Release()
		o.Fallback(w, r)
		return
	}
	cl := int(r.ContentLength)
	// The authentication header, within the first-record timeout.
	var raw [b64AuthLen]byte
	n, err := h.readBounded(r.Context(), a, w, r.Body, raw[:authLen], arrived.Add(h.l.Adapter().FirstRecordTimeout()))
	if err != nil {
		a.Release()
		// The body ended early or late: the fallback gets what arrived and
		// then the same error, as it would have read it.
		r.Body = httpx.ReplayBody(bytes.Clone(raw[:n]), httpx.ErrReader(err), r.Body)
		o.Fallback(w, r)
		return
	}
	var bin [exAuthLen]byte
	if h.p.b64 {
		if m, err := base64.StdEncoding.Strict().Decode(bin[:], raw[:authLen]); err != nil || m != exAuthLen {
			a.Release()
			o.exchangeFallback(w, r, bytes.Clone(raw[:authLen]))
			return
		}
	} else {
		copy(bin[:], raw[:exAuthLen])
	}
	q := parseExAuth(&bin)
	body := exReqOverhead + int(q.dlen)
	if h.p.b64 {
		body = b64Len(body)
	}
	if body != cl || int(q.dlen) > exDataLimit(q.kind, h.p.upLimit) {
		a.Release()
		o.exchangeFallback(w, r, bytes.Clone(raw[:authLen]))
		return
	}
	c, key, gone := h.authenticate(&q, bin[:exFieldsLen])
	if key == nil {
		a.Release()
		o.exchangeFallback(w, r, bytes.Clone(raw[:authLen]))
		return
	}
	if c != nil || gone {
		a.Release() // established traffic uses only the request lifetime
		a = nil
	}
	// Data and the Data MAC, within the handshake timeout.
	buf, rest, err := h.readBody(r.Context(), a, w, r.Body, cl-authLen, h.l.Adapter().Clock().Now().Add(h.l.Adapter().HandshakeTimeout()))
	if err != nil {
		if errors.Is(err, zmux.ErrMemoryBudget) {
			w.WriteHeader(http.StatusServiceUnavailable)
		} else {
			w.WriteHeader(http.StatusBadRequest)
		}
		return
	}
	defer buf.unref()
	q.data = rest[:q.dlen]
	if m := key.dataMAC(q.hmac, q.data); !hmac.Equal(m[:], rest[q.dlen:]) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	switch {
	case !q.valid():
		// Authenticated, but its fields are malformed.
		if c != nil {
			c.fail(errExchangeProtocol)
		}
		h.respond(w, key, &q, exFlagGone, nil)
	case c != nil:
		buf.ref() // serve's own reference: an UP piece keeps it
		c.serve(w, r, &q, buf)
	case gone:
		h.respond(w, key, &q, exFlagGone, nil)
	default:
		c, flags := h.create(o, w, r, a, &q, key, raw, authLen, rest, buf)
		if flags == exAnswered {
			return
		}
		if c == nil {
			h.respond(w, key, &q, flags, nil)
			return
		}
		buf.ref()
		c.serve(w, r, &q, buf)
	}
}

// errReadTimedOut is a request body that did not arrive by its deadline.
var errReadTimedOut = errors.New("zmuxhttp: request body timed out")

// b64AuthLen is the length of the authentication header in the base64
// body encoding.
const b64AuthLen = (exAuthLen + 2) / 3 * 4

// A request still acquiring a carrier can be interrupted at listener
// stop. Once authenticated as traffic for an existing carrier it follows
// only the request and its normal protocol deadline.
func watchExchangeRead(ctx context.Context, a *zmux.Arrival, w http.ResponseWriter) func() {
	if a == nil {
		return func() {}
	}
	bound, cancel := a.SetupContext(ctx)
	ended := make(chan struct{})
	rc := http.NewResponseController(w)
	stop := context.AfterFunc(bound, func() { defer close(ended); _ = rc.SetReadDeadline(time.Now()) })
	return func() {
		if !stop() {
			<-ended
		}
		cancel()
	}
}

// readBounded reads len(b) bytes of body by deadline; n is what it read.
func (h *ExchangeHandler) readBounded(ctx context.Context, a *zmux.Arrival, w http.ResponseWriter, body io.Reader, b []byte, deadline time.Time) (n int, err error) {
	unlink := watchExchangeRead(ctx, a, w)
	defer unlink()
	stop := h.readDeadline(w, deadline)
	n, err = io.ReadFull(body, b)
	if !stop() && err == nil {
		err = errReadTimedOut
	}
	return n, err
}

// readBody reads the n bytes of a request body after the authentication
// header by deadline, into a buffer that grows with what arrives, and
// decodes them when the body is base64: the result is Data followed by
// the Data MAC.
func (h *ExchangeHandler) readBody(ctx context.Context, a *zmux.Arrival, w http.ResponseWriter, body io.Reader, n int, deadline time.Time) (*exBuf, []byte, error) {
	unlink := watchExchangeRead(ctx, a, w)
	defer unlink()
	stop := h.readDeadline(w, deadline)
	buf, b, err := readExBody(body, n, h.p.b64, h.l.Adapter())
	if !stop() && err == nil {
		buf.unref()
		err = errReadTimedOut
	}
	if err == nil && len(b) < exMACLen {
		buf.unref()
		err = errExchangeProtocol
	}
	return buf, b, err
}

// readDeadline ends the reads of the request at deadline, on the
// listener's clock. A delayed timer cannot extend the read interval.
func (h *ExchangeHandler) readDeadline(w http.ResponseWriter, deadline time.Time) (stop func() bool) {
	rc := http.NewResponseController(w)
	done := make(chan struct{})
	clk := h.l.Adapter().Clock()
	t := timeshim.AfterFuncAt(clk, deadline, func() {
		defer close(done)
		_ = rc.SetReadDeadline(time.Now())
	})
	return func() bool {
		if t.Stop() {
			return clk.Now().Before(deadline)
		}
		<-done // the deadline it set is cleared after it, not before
		_ = rc.SetReadDeadline(time.Time{})
		return false
	}
}

// exAnswered is create's flags for a request the admission answered.
const exAnswered = 0xff

// fallback serves a request that is not authenticated with the fallback,
// the bytes read from its body put back in front of the rest.
func (o *Options) exchangeFallback(w http.ResponseWriter, r *http.Request, read []byte) {
	if len(read) > 0 {
		r.Body = httpx.ReplayBody(read, r.Body, r.Body)
	}
	o.Fallback(w, r)
}

// replayed is the body of an authenticated request as it was read: the
// authentication header auth as read, then Data and the Data MAC rest,
// encoded again when the body is base64 (the strict decoding they passed
// makes the encoding the bytes that arrived).
func (h *ExchangeHandler) replayed(auth, rest []byte) []byte {
	if !h.p.b64 {
		return append(append(make([]byte, 0, len(auth)+len(rest)), auth...), rest...)
	}
	b := make([]byte, 0, len(auth)+base64.StdEncoding.EncodedLen(len(rest)))
	return base64.StdEncoding.AppendEncode(append(b, auth...), rest)
}

// authenticate verifies q's Header MAC over fields with the key of its
// carrier (live c, remembered as gone, or new), then its freshness: its
// Time within MaxClockSkew of the clock and its (Carrier ID, Nonce) not
// seen before, which it records. key is nil when q is not authenticated.
func (h *ExchangeHandler) authenticate(q *exReq, fields []byte) (c *exServer, key *exKey, gone bool) {
	h.mu.Lock()
	c = h.carriers[q.cid]
	g, gone := h.goneLocked(q.cid)
	h.mu.Unlock()
	switch {
	case c != nil:
		key, gone = c.key, false
	case gone:
		key = g
	default:
		key = newExKey(h.p.psk, q.cid[:])
	}
	if m := key.headerMAC(fields); !hmac.Equal(m[:], q.hmac) {
		return nil, nil, false
	}
	now := time.Now().Unix()
	skew := int64(h.p.skew / time.Second)
	d := int64(int32(q.ts - uint32(now))) // the difference, modulo 2^32
	if d < -skew || d > skew {
		return nil, nil, false
	}
	var k [exCIDLen + exNonceLen]byte
	copy(k[:], q.cid[:])
	copy(k[exCIDLen:], q.nonce)
	if h.nonces.Check(k[:], (now+d)*1000) != admit.ReplayFresh {
		return nil, nil, false
	}
	return c, key, gone
}

// create creates the carrier of an authenticated request for an unknown
// Carrier ID. Without a carrier, flags is the answer: GONE when the
// handler or its listener is closed, BUSY under memory pressure or when the
// listener refuses the carrier (no pending slot,
// zmux.ListenerConfig.Limits.MaxPending), processed
// for a CLOSE (which creates none and remembers the carrier as gone).
//
// The request that creates a carrier keeps the slots of its arrival a and
// passes the listener's admission, decided on its head; one that is not
// accepted has been answered (the fallback, or the request aborted) and
// create returns exAnswered. The fallback gets the request with its body
// as it arrived: raw[:authLen], the authentication header as read, and
// rest, the decoded Data and Data MAC, encoded back as they were read.
func (h *ExchangeHandler) create(o *Options, w http.ResponseWriter, r *http.Request, a *zmux.Arrival, q *exReq, key *exKey, raw [b64AuthLen]byte, authLen int, rest []byte, buf *exBuf) (*exServer, byte) {
	if q.kind == exKindClose {
		h.mu.Lock()
		h.forgetLocked(q.cid, key)
		h.mu.Unlock()
		return nil, 0
	}
	h.mu.Lock()
	closed := h.closed
	h.mu.Unlock()
	switch {
	case closed || a == nil: // a nil arrival: the listener is closed
		return nil, exFlagGone
	case h.l.Adapter().MemoryPressure():
		return nil, exFlagBusy
	}
	fallback := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		o.exchangeFallback(w, r, h.replayed(raw[:authLen], rest))
	})
	if len(h.p.psk) != 0 {
		r = httpx.WithAuthenticatedEnvelope(r)
	}
	if !a.DecideRequest(w, r, fallback) {
		return nil, exAnswered
	}
	nc := newExServer(h, q.cid, key)
	h.mu.Lock()
	if old := h.carriers[q.cid]; old != nil {
		h.mu.Unlock()
		nc.idle.Stop()
		a.Release()
		return old, 0 // created concurrently
	}
	if _, gone := h.goneLocked(q.cid); gone || h.closed {
		h.mu.Unlock()
		nc.idle.Stop()
		a.Release()
		return nil, exFlagGone
	}
	h.carriers[q.cid] = nc
	h.wg.Add(1)
	h.mu.Unlock()
	// The listener takes or refuses the carrier now, before it waits for
	// anything: one it refuses is answered BUSY and leaves no state, live
	// or gone.
	var run func(context.Context) error
	accepted := a.Admitted()
	// After acceptance the exchange is independent of its creating
	// request. The peer can retry on another connection.
	setup := h.ctx
	if !accepted {
		// Takeover requires the success response to be committed. The
		// request and the handler both bound that handoff.
		var cancel context.CancelFunc
		setup, cancel = context.WithCancel(r.Context())
		stop := context.AfterFunc(h.ctx, cancel)
		defer stop()
		defer cancel()
	}
	var responseErr error
	err := a.PrepareCarrier(setup, func(ctx context.Context) error {
		var err error
		run, err = a.Take(ctx, zmux.PipeIO{R: &exServerReader{nc}, W: &exServerWriter{nc}, Carrier: zmux.CarrierExchange}, zmux.PipeHint{})
		if err != nil {
			return err
		}
		// The first UP is retained before the host can close the carrier.
		// A first DOWN can acknowledge creation with an empty assigned piece.
		responseCtx, cancelResponse := context.WithCancel(ctx)
		defer cancelResponse()
		stopResponse := context.AfterFunc(r.Context(), cancelResponse)
		defer stopResponse()
		if r.Context().Err() != nil {
			cancelResponse()
		}
		writer := &exchangeSetupWriter{ResponseWriter: w}
		responseErr = commitResponse(responseCtx, w, func() error {
			buf.ref()
			nc.serveRequest(writer, r.WithContext(responseCtx), q, buf, true)
			return writer.err
		})
		if accepted {
			// A failed response is a lost attempt, not a failed carrier.
			return nil
		}
		return responseErr
	})
	if run != nil {
		lifetime := h.ctx
		if err != nil {
			nc.fail(err)
			// Let run release the setup it took without starting a carrier.
			canceled, cancel := context.WithCancel(setup)
			cancel()
			lifetime = canceled
		}
		labels.Go(context.Background(), "exchange-server", func() { defer h.wg.Done(); _ = run(lifetime) })
		if err != nil || responseErr != nil {
			panic(http.ErrAbortHandler)
		}
		return nil, exAnswered
	}
	a.Release()
	h.mu.Lock()
	if h.carriers[q.cid] == nc {
		delete(h.carriers, q.cid)
	}
	// The refused pipe's close may have remembered it meanwhile, with
	// other carriers forgotten after it: no Carrier ID but this one's
	// was free of state when it was created, so any record of it is
	// this carrier's.
	h.unforgetLocked(q.cid)
	h.mu.Unlock()
	nc.idle.Stop()
	h.wg.Done()
	return nil, exFlagBusy
}

// exchangeSetupWriter remembers body write failures in the first response.
type exchangeSetupWriter struct {
	http.ResponseWriter
	err error
}

func (w *exchangeSetupWriter) Write(b []byte) (int, error) {
	n, err := w.ResponseWriter.Write(b)
	if err == nil && n != len(b) {
		err = io.ErrShortWrite
	}
	if err != nil {
		w.err = err
	}
	return n, err
}

// goneLocked looks a remembered carrier up, forgetting the expired ones.
func (h *ExchangeHandler) goneLocked(cid [exCIDLen]byte) (*exKey, bool) {
	now := time.Now()
	for len(h.goneQ) > 0 && now.After(h.goneQ[0].until) {
		delete(h.gone, h.goneQ[0].cid)
		h.goneQ[0] = exGone{}
		h.goneQ = h.goneQ[1:]
	}
	k, ok := h.gone[cid]
	return k, ok
}

// forgetLocked removes a carrier and remembers it for GoneMemory.
func (h *ExchangeHandler) forgetLocked(cid [exCIDLen]byte, key *exKey) {
	delete(h.carriers, cid)
	if _, ok := h.gone[cid]; !ok {
		h.gone[cid] = key
		h.goneQ = append(h.goneQ, exGone{cid: cid, until: time.Now().Add(h.p.goneFor)})
	}
}

// unforgetLocked drops what forgetLocked remembered of cid.
func (h *ExchangeHandler) unforgetLocked(cid [exCIDLen]byte) {
	if _, ok := h.gone[cid]; !ok {
		return
	}
	delete(h.gone, cid)
	for i, g := range slices.Backward(h.goneQ) {
		if g.cid == cid {
			h.goneQ = slices.Delete(h.goneQ, i, i+1)
			break
		}
	}
}

// respond writes a response with flags and data to q. held: a write of
// data itself failed, so the transport may still read it (an HTTP/2 write
// returns early when its stream is reset while its frame is in flight).
func (h *ExchangeHandler) respond(w http.ResponseWriter, key *exKey, q *exReq, flags byte, data []byte) (held bool) {
	mac := key.responseMAC(q.cid[:], q.kind, q.seq, q.nonce, flags, data)
	var hdr [exRespHdr]byte
	copy(hdr[:], mac[:])
	hdr[exMACLen] = flags
	hh := w.Header()
	hh.Set("Content-Type", "application/octet-stream")
	hh.Set("Cache-Control", "no-store")
	n := exRespHdr + len(data)
	if h.p.b64 {
		bin := takeExBuf(n, h.l.Adapter())
		if bin == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return false
		}
		copy(bin.b, hdr[:])
		copy(bin.b[exRespHdr:], data)
		enc := takeExBuf(b64Len(n), h.l.Adapter())
		if enc == nil {
			bin.unref()
			w.WriteHeader(http.StatusServiceUnavailable)
			return false
		}
		base64.StdEncoding.Encode(enc.b, bin.b[:n])
		bin.unref()
		hh.Set("Content-Length", strconv.Itoa(b64Len(n)))
		w.WriteHeader(http.StatusOK)
		if _, err := w.Write(enc.b[:b64Len(n)]); err != nil { // the client repeats what it lacks
			enc.keep()
		}
		enc.unref()
		return false
	}
	hh.Set("Content-Length", strconv.Itoa(n))
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(hdr[:]); err != nil || len(data) == 0 { //nolint:gosec // G705: octet-stream body, not HTML
		return false
	}
	_, err := w.Write(data) //nolint:gosec // G705: octet-stream body, not HTML
	return err != nil
}

// exServer is the server end of one exchange carrier. Every field below mu
// is owned by mu. Held DOWN requests wait in their HTTP handlers, each
// bounded by the hold time; zmux reads and writes through the halves.
type exServer struct {
	last     time.Time
	curAt    time.Time
	err      error // failure seen by zmux (nil: completed)
	h        *ExchangeHandler
	key      *exKey
	assigned chan struct{} // closed and replaced when a piece is assigned
	dead     chan struct{} // closed when the carrier ends
	idle     *time.Timer
	coal     *time.Timer
	upOOO    map[uint64]*exPiece  // received above upNext
	pieces   map[uint64]*exAssign // assigned, not yet released
	cur      *exBuf               // bytes of piece fill
	rc, wc   sync.Cond            // uplink reader, downlink writer
	upQ      []*exPiece           // contiguous, not yet read by zmux
	// uplink
	upNext uint64 // lowest number not received
	upMax  uint64 // highest number received plus one
	upLen  int    // bytes in upOOO and upQ, and exPieceCost per piece in upOOO
	upFin  uint64
	// downlink
	ack      uint64 // highest Down Ack received
	asgEnd   uint64 // highest assigned number plus one
	fill     uint64 // lowest unassigned number: the piece bytes go to
	curLen   int
	curLimit int
	slots    int
	sizing   pieceSizing
	nheld    int    // held DOWN requests
	finLow   uint64 // lowest FIN piece, when finOK
	mu       sync.Mutex
	cid      [exCIDLen]byte
	ended    bool
	// The flags of the uplink and the downlink, kept with ended.
	upFinOK bool // uplink: upFin is set
	rclosed bool // uplink: zmux closed the read side
	wclosed bool // downlink: zmux closed the write side
	finOK   bool // downlink: finLow is set
}

// exAssign is an assigned downlink piece. pieces holds one reference to
// buf (nil: an empty piece); every response written from it holds its own,
// and whoever drops the last returns the piece's memory charge.
type exAssign struct {
	buf     *exBuf
	data    []byte
	sentAt  time.Time
	fin     bool
	partial bool
	sent    bool // a response took it at least once
}

func newExServer(h *ExchangeHandler, cid [exCIDLen]byte, key *exKey) *exServer {
	c := &exServer{h: h, cid: cid, key: key, assigned: make(chan struct{}), dead: make(chan struct{}),
		upOOO: map[uint64]*exPiece{}, pieces: map[uint64]*exAssign{}, last: time.Now()}
	c.rc.L, c.wc.L = &c.mu, &c.mu
	c.idle = time.AfterFunc(h.p.idle, c.onIdle)
	return c
}

func (c *exServer) onIdle() {
	c.mu.Lock()
	if c.ended {
		c.mu.Unlock()
		return
	}
	if c.nheld == 0 {
		if rest := c.h.p.idle - time.Since(c.last); rest <= 0 {
			// Both FINs on their way: released as complete.
			err := errExchangeIdle
			if c.upFinOK && c.upNext > c.upFin && c.finOK {
				err = nil
			}
			c.endLocked(err)
			c.mu.Unlock()
			c.forget()
			return
		}
	}
	c.idle.Reset(max(c.h.p.idle-time.Since(c.last), time.Millisecond))
	c.mu.Unlock()
}

// fail ends the carrier with err.
func (c *exServer) fail(err error) {
	c.mu.Lock()
	ended := c.endLocked(err)
	c.mu.Unlock()
	if ended {
		c.forget()
	}
}

func (c *exServer) forget() {
	c.h.mu.Lock()
	if c.h.carriers[c.cid] == c {
		c.h.forgetLocked(c.cid, c.key)
	}
	c.h.mu.Unlock()
}

// endLocked ends the carrier (err nil: completed) and releases what it
// holds, except uplink bytes zmux may still read after a completion. The
// caller then calls forget.
func (c *exServer) endLocked(err error) bool {
	if c.ended {
		return false
	}
	c.ended = true
	c.err = err
	close(c.dead)
	c.idle.Stop()
	if c.coal != nil {
		c.coal.Stop()
	}
	for n, a := range c.pieces {
		c.releaseLocked(a)
		delete(c.pieces, n)
	}
	if c.cur != nil {
		c.cur.unref()
		c.cur, c.curLen = nil, 0
	}
	if err != nil {
		c.dropUplinkLocked()
	}
	c.rc.Broadcast()
	c.wc.Broadcast()
	return true
}

func (c *exServer) dropUplinkLocked() {
	for _, p := range c.upQ {
		c.freePieceLocked(p)
	}
	c.upQ = nil
	for n, p := range c.upOOO {
		c.freePieceLocked(p)
		delete(c.upOOO, n)
	}
	c.upLen = 0
}

func (c *exServer) freePieceLocked(p *exPiece) {
	if p.buf != nil {
		p.buf.unref()
		p.buf = nil
	}
}

// releaseLocked drops the reference pieces holds to a, which the caller
// removes from pieces.
func (c *exServer) releaseLocked(a *exAssign) { c.dropPieceLocked(a.buf) }

// dropPieceLocked drops one reference to a piece's buffer and returns its
// memory charge with the last.
func (c *exServer) dropPieceLocked(b *exBuf) {
	if b == nil {
		return
	}
	b.unref()
}

// completeLocked ends a completed carrier.
func (c *exServer) completeLocked() bool {
	if c.upFinOK && c.upNext > c.upFin && c.finOK && c.ack > c.finLow {
		return c.endLocked(nil)
	}
	return false
}

// serve processes a request whose MAC verified. buf holds q's body.
func (c *exServer) serve(w http.ResponseWriter, r *http.Request, q *exReq, buf *exBuf) {
	c.serveRequest(w, r, q, buf, false)
}

func (c *exServer) serveRequest(w http.ResponseWriter, r *http.Request, q *exReq, buf *exBuf, first bool) {
	h := c.h
	c.mu.Lock()
	c.last = time.Now()
	if c.ended {
		c.mu.Unlock()
		buf.unref()
		h.respond(w, c.key, q, exFlagGone, nil)
		return
	}
	if q.ack > c.ack && q.ack > c.asgEnd {
		c.endLocked(errExchangeProtocol)
		c.mu.Unlock()
		c.forget()
		buf.unref()
		h.respond(w, c.key, q, exFlagGone, nil)
		return
	}
	// Slide the observed DOWN request span with the cumulative ack.
	ack := max(c.ack, q.ack)
	c.slots -= int(min(ack-c.ack, uint64(c.slots)))
	if q.kind == exKindDown && q.seq >= ack && q.seq-ack < uint64(h.p.window) {
		c.slots = max(c.slots, int(q.seq-ack)+1)
	}
	if q.ack > c.ack {
		for n := c.ack; n < q.ack; n++ {
			if a := c.pieces[n]; a != nil {
				if !a.sentAt.IsZero() {
					if a.partial {
						c.sizing.partial(a.sentAt, c.last)
					} else {
						c.sizing.delivered(len(a.data), max(1, c.slots), h.p.downPiece, a.sentAt, c.last)
					}
				}
				c.releaseLocked(a)
				delete(c.pieces, n)
			}
		}
		c.ack = q.ack
		if len(c.pieces) == 0 {
			c.coalesceLocked(c.last)
		}
		c.wc.Broadcast()
	}
	c.completeLocked()
	var flags byte
	switch {
	case c.ended:
		// Completed by this acknowledgement: the request is a repetition.
		buf.unref()
		buf = nil
		if q.kind == exKindDown {
			flags = exFlagGone
		}
	case q.kind == exKindUp:
		flags = c.upLocked(q, buf)
		buf = nil
	case q.kind == exKindClose:
		c.endLocked(errExchangeClosed)
	default:
		buf.unref()
		c.down(w, r, q, first) // unlocks
		return
	}
	ended := c.completeLocked() || c.ended
	gone := c.ended && c.err != nil && q.kind != exKindClose
	c.mu.Unlock()
	if buf != nil {
		buf.unref()
	}
	if ended {
		c.forget()
	}
	if gone {
		flags = exFlagGone
	}
	h.respond(w, c.key, q, flags, nil)
}

// exPieceCost is what an UP piece held out of order counts against the
// uplink store besides its bytes.
const exPieceCost = 64

// upLocked stores an UP piece; it owns buf and returns the
// response flags.
func (c *exServer) upLocked(q *exReq, buf *exBuf) byte {
	n, fin := q.seq, q.flags&exFlagFin != 0
	switch {
	case fin && (c.upFinOK && c.upFin != n || c.upMax > n+1),
		!fin && c.upFinOK && n > c.upFin:
		buf.unref()
		c.endLocked(errExchangeProtocol)
		return exFlagGone
	}
	if _, dup := c.upOOO[n]; n < c.upNext || dup {
		buf.unref()
		return 0
	}
	p := &exPiece{fin: fin}
	keep := len(q.data) > 0 && !c.rclosed
	need := 0
	if keep {
		need = len(q.data)
	}
	room := c.h.p.upStore
	if n != c.upNext {
		// Out of order: leave room for the piece zmux waits for, and count
		// a fixed cost per held piece, empty ones too, so that their
		// number is bounded.
		room -= c.h.p.upLimit
		if c.h.l.Adapter().MemoryPressure() {
			room = 0
		}
		need += exPieceCost
	}
	if need > 0 && c.upLen+need > room {
		buf.unref()
		return exFlagBusy
	}
	if keep {
		p.buf, p.data = buf, q.data
	} else {
		buf.unref()
	}
	c.upLen += need
	if fin {
		c.upFin, c.upFinOK = n, true
	}
	c.upMax = max(c.upMax, n+1)
	if n != c.upNext {
		c.upOOO[n] = p
		return 0
	}
	c.upQ = append(c.upQ, p)
	c.upNext++
	for {
		x, ok := c.upOOO[c.upNext]
		if !ok {
			break
		}
		delete(c.upOOO, c.upNext)
		c.upLen -= exPieceCost
		c.upQ = append(c.upQ, x)
		c.upNext++
	}
	c.rc.Broadcast()
	return 0
}

// down answers a DOWN request; it is called locked and
// unlocks.
func (c *exServer) down(w http.ResponseWriter, r *http.Request, q *exReq, expired bool) {
	h := c.h
	n := q.seq
	var hold *time.Timer
	defer func() {
		if hold != nil {
			hold.Stop()
		}
	}()
	held := false
	for {
		a := c.pieces[n]
		var flags byte
		switch {
		case c.ended:
			flags = exFlagGone
		case n < c.ack:
			flags = exFlagBusy
		case a != nil:
		case n >= c.ack+uint64(h.p.window):
			flags = exFlagBusy
		case c.wclosed && c.curLen == 0:
			a = c.assignLocked(n, nil, 0, true)
		case expired:
			// The hold time ran out: the open piece, or an empty one.
			if n == c.fill && c.curLen > 0 {
				a = c.assignCurLocked()
			} else {
				a = c.assignLocked(n, nil, 0, false)
			}
		default:
			if !held {
				held = true
				c.nheld++
				hold = time.NewTimer(h.p.hold)
				c.coalesceLocked(time.Now())
				continue // coalescing may have assigned it
			}
			ch := c.assigned
			c.mu.Unlock()
			select {
			case <-ch:
			case <-hold.C:
				expired = true
			case <-c.dead:
			case <-r.Context().Done():
				c.mu.Lock()
				c.nheld--
				c.mu.Unlock()
				return
			}
			c.mu.Lock()
			continue
		}
		if held {
			c.nheld--
		}
		if a != nil {
			if !a.sent {
				c.wc.Broadcast()
				a.sent = true
				a.sentAt = time.Now()
			} else {
				a.sentAt = time.Time{}
			}
		}
		if a != nil && a.buf != nil {
			a.buf.ref() // the response's own: the piece may be released meanwhile
		}
		c.last = time.Now()
		c.mu.Unlock()
		if a == nil {
			h.respond(w, c.key, q, flags, nil)
			return
		}
		if a.fin {
			flags = exFlagFin
		}
		if h.respond(w, c.key, q, flags, a.data) && a.buf != nil {
			a.buf.keep()
		}
		c.mu.Lock()
		c.dropPieceLocked(a.buf)
		c.mu.Unlock()
		return
	}
}

// assignLocked assigns piece n and wakes the held requests.
func (c *exServer) assignLocked(n uint64, buf *exBuf, l int, fin bool) *exAssign {
	a := &exAssign{buf: buf, fin: fin}
	if buf != nil {
		a.data = buf.b[:l]
	}
	c.pieces[n] = a
	c.asgEnd = max(c.asgEnd, n+1)
	if fin && (!c.finOK || n < c.finLow) {
		c.finLow, c.finOK = n, true
	}
	for c.pieces[c.fill] != nil {
		c.fill++
	}
	close(c.assigned)
	c.assigned = make(chan struct{})
	c.wc.Broadcast()
	return a
}

// assignCurLocked assigns the bytes of piece fill (FIN once zmux closed
// the write side).
func (c *exServer) assignCurLocked() *exAssign {
	buf, l := c.cur, c.curLen
	c.cur, c.curLen = nil, 0
	a := c.assignLocked(c.fill, buf, l, c.wclosed)
	a.partial = l < c.curLimit
	return a
}

// An idle direction with multiple slots can send a partial piece now.
func (c *exServer) coalesceLocked(now time.Time) {
	if c.curLen == 0 || c.ended {
		return
	}
	if c.curLen >= c.curLimit || c.wclosed {
		c.assignCurLocked()
		return
	}
	if c.nheld == 0 {
		return
	}
	due := c.curAt.Add(c.h.p.coalesce)
	if max(c.slots, c.nheld) > 1 && len(c.pieces) == 0 || !now.Before(due) {
		c.assignCurLocked()
		return
	}
	if c.coal == nil {
		c.coal = time.AfterFunc(due.Sub(now), c.onCoalesce)
	} else {
		c.coal.Reset(due.Sub(now))
	}
}

func (c *exServer) onCoalesce() {
	c.mu.Lock()
	c.coalesceLocked(time.Now())
	c.mu.Unlock()
}

// exServerReader is the uplink half.
type exServerReader struct{ c *exServer }

func (r *exServerReader) Read(p []byte) (int, error) {
	c := r.c
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		if c.rclosed {
			return 0, net.ErrClosed
		}
		for len(c.upQ) > 0 {
			x := c.upQ[0]
			if len(x.data) == 0 {
				c.freePieceLocked(x)
				c.upQ[0] = nil
				c.upQ = c.upQ[1:]
				continue
			}
			n := copy(p, x.data)
			x.data = x.data[n:]
			c.upLen -= n
			if len(x.data) == 0 {
				c.freePieceLocked(x)
				c.upQ[0] = nil
				c.upQ = c.upQ[1:]
			}
			return n, nil
		}
		if c.err != nil {
			return 0, c.err
		}
		if c.upFinOK && c.upNext > c.upFin {
			return 0, io.EOF
		}
		c.rc.Wait()
	}
}

func (r *exServerReader) Close() error {
	c := r.c
	c.mu.Lock()
	c.rclosed = true
	c.dropUplinkLocked()
	c.rc.Broadcast()
	c.mu.Unlock()
	return nil
}

// exServerWriter is the downlink half.
type exServerWriter struct{ c *exServer }

func (*exServerWriter) BoundsUnsent() bool { return true }

func (w *exServerWriter) Write(p []byte) (int, error) {
	c := w.c
	c.mu.Lock()
	c.sizing.offered(len(p))
	defer c.mu.Unlock()
	total := 0
	for len(p) > 0 {
		switch {
		case c.err != nil:
			return total, c.err
		case c.wclosed || c.ended:
			return total, net.ErrClosed
		case c.fill >= c.ack+uint64(c.h.p.window) || c.unsentLocked() > uint64(c.curLen):
			// One piece may wait for its request. The replay window
			// is not a queue of additional unsent pieces.
			c.wc.Wait()
			continue
		}
		if c.curLen == 0 {
			c.curLimit = c.sizing.size(c.h.p.downPiece, time.Now())
		}
		lim := c.curLimit
		n := min(lim-c.curLen, len(p))
		next := exGrow(c.cur, c.curLen, c.curLen+n, lim, c.h.l.Adapter())
		if next == nil {
			return total, zmux.ErrMemoryBudget
		}
		c.cur = next
		copy(c.cur.b[c.curLen:], p[:n])
		if c.curLen == 0 {
			c.curAt = time.Now()
		}
		c.curLen += n
		total += n
		p = p[n:]
		c.coalesceLocked(time.Now())
	}
	return total, nil
}

// Unsent is the bytes Write took that no response carried yet: the open
// piece and the assigned pieces no response has taken (UnsentReporter). A
// piece sent again after a failed response is not counted again.
func (w *exServerWriter) Unsent() (uint64, bool) {
	c := w.c
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.unsentLocked(), true
}

func (c *exServer) unsentLocked() uint64 {
	n := uint64(c.curLen)
	for _, a := range c.pieces {
		if !a.sent {
			n += uint64(len(a.data))
		}
	}
	return n
}

// Close ends the downlink gracefully: the last piece carries FIN.
func (w *exServerWriter) Close() error {
	c := w.c
	c.mu.Lock()
	if c.wclosed || c.ended {
		c.mu.Unlock()
		return nil
	}
	c.wclosed = true
	if c.curLen > 0 {
		c.assignCurLocked()
	} else {
		// Held requests take an empty FIN piece.
		close(c.assigned)
		c.assigned = make(chan struct{})
	}
	ended := c.completeLocked()
	c.mu.Unlock()
	if ended {
		c.forget()
	}
	return nil
}

// Abort fails the carrier; later requests get GONE.
func (w *exServerWriter) Abort(err error) {
	if err == nil {
		err = net.ErrClosed
	}
	w.c.fail(err)
}
