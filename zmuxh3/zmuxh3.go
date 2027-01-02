// Package zmuxh3 carries zmux pipes over HTTP/3 request streams and
// draft-16 WebTransport sessions. An HTTP/3 request's body carries the up
// direction and its response body the down direction; on WebTransport a
// pipe pair is one bidirectional stream and its further lanes are
// unidirectional streams of the session. WebTransport can use session
// datagrams.
//
// An ordinary HTTP/3 POST carrier uses record datagrams exclusively.
// Deploy both ends together. On the client, use HTTP3Candidate or
// zmuxhttp.Streaming with an http.Client. To serve clients that do not
// negotiate HTTP Datagrams, run a separate http3.Server with
// EnableDatagrams set to false and ConnContext set to QUICConnContext.
package zmuxh3

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"net/netip"
	"sync"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/carrier"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/httpx"
	"github.com/zmuxio/zmux-go/internal/labels"
	"github.com/zmuxio/zmux-go/zmuxhttp"
	"github.com/zmuxio/zmux-go/zmuxquic"
	"github.com/zmuxio/zmux-go/zmuxquic/streamio"
)

const carrierFailed = StreamErrorCode(zmux.StreamCarrierFailed)

// ---- HTTP/3 request streams ----

// quicState provides the TLS state and carrier identity of a QUIC connection.
type quicState struct {
	qc  *quic.Conn
	tls *tls.ConnectionState
}

func (s quicState) ConnectionState() tls.ConnectionState {
	if s.tls != nil {
		return *s.tls
	}
	return s.qc.ConnectionState().TLS
}

func (s quicState) CarrierSampleConn() any { return s.qc }

// CarrierSampler is for internal use by zmux modules.
func (s quicState) CarrierSampler() *carrierstats.Sampler {
	return zmuxquic.ConnectionSampler(s.qc)
}

// CarrierError identifies an error that ended the QUIC connection.
func (s quicState) CarrierError(err error) error { return zmuxquic.ConnectionError(s.qc, err) }

// QUICConnContext makes the concrete connection available to HTTP/3 and
// WebTransport carrier adapters. Use it as http3.Server.ConnContext for a
// caller-configured HTTP/3 server.
func QUICConnContext(ctx context.Context, conn *quic.Conn) context.Context {
	return context.WithValue(ctx, httpx.QUICConnKey{}, quicState{qc: conn})
}

func quicInContext(ctx context.Context) quicState {
	s, _ := ctx.Value(httpx.QUICConnKey{}).(quicState)
	return s
}

// NewServer returns an HTTP/3 server that serves h, typically the
// handler of zmuxhttp.NewHandler, which hands requests to a listener as
// carriers; the caller starts it (ListenAndServe or Serve) and closes it.
// It enables HTTP Datagram negotiation and reports carrier identity through
// QUICConnContext. qconf may be nil: no
// 0-RTT. With qconf.Allow0RTT a request may arrive in 0-RTT, before the
// handshake completes; the zmux adapters answer such a carrier request 425
// (Too Early).
func NewServer(addr string, tlsConf *tls.Config, qconf *quic.Config, h http.Handler) *http3.Server {
	if qconf == nil {
		qconf = &quic.Config{} // http3 would otherwise allow 0-RTT
	}
	return &http3.Server{Addr: addr, TLSConfig: http3.ConfigureTLSConfig(tlsConf), QUICConfig: qconf,
		Handler: h, EnableDatagrams: true, ConnContext: QUICConnContext}
}

// ---- WebTransport ----

// NewHandler returns an http.Handler that serves WebTransport carriers of l
// through s. Set the handler on s.H3 before calling Server.Serve.
// Each request passes l's admission on
// its head (zmux.ListenerAdapter.AdmitUpgrade; the body is not read), or defers
// it to the session's first bidirectional stream (zmux.VerdictDefer;
// zmux.Arrival.AdmitFirst bounds the wait for that stream), is upgraded
// to a WebTransport session; nothing else of the session is handed on
// before its first stream is admitted, and a session whose first stream
// is not accepted, or comes too late, is closed once the verdict was
// acted on (unless the host detached the stream it took over,
// zmux.Takeover.Detach: the session, the stream's CarrierConn, is then the
// host's); and the session's bidirectional
// streams go to l as carriers and its unidirectional streams as lanes,
// until the session ends, with the request's source (o.Trusted). A request
// forwarded from early data, or received in 0-RTT, is answered 425. An
// unclaimed request can fall back to o.Next while its response is untouched.
// o may be nil. Invalid options return an error.
func NewHandler(l *zmux.Listener, o *zmuxhttp.Options, s *Server) (http.Handler, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	if o == nil {
		o = &zmuxhttp.Options{}
	}
	return &transportHandler{l: l, s: s, o: *o}, nil
}

type transportHandler struct {
	l *zmux.Listener
	s *Server
	o zmuxhttp.Options
}

func (h *transportHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.ServeUpgrade(w, r, &h.o)
}
func (h *transportHandler) ServeUpgrade(w http.ResponseWriter, r *http.Request, o *zmuxhttp.Options) {
	l, s := h.l, h.s
	a, ok := l.Adapter().AdmitUpgrade(w, r, o.Trusted, o.Next)
	if !ok {
		return
	}
	// The successful CONNECT starts the session handshake clock.
	// A deferred admission retains its original peek deadline.
	var sess *Session
	var abortResponse bool
	err := a.PrepareCarrier(r.Context(), func(ctx context.Context) error {
		var err error
		var response upgradeState
		sess, response, err = upgradeWithin(ctx, s, w, r)
		if err != nil && !response.started && response.taken == nil {
			if ctx.Err() == nil {
				o.Fallback(w, r)
			} else {
				abortResponse = true
			}
		}
		return err
	})
	if err != nil {
		if a.SetupStopped(r.Context()) {
			a.Release()
		} else {
			a.HandshakeFailed()
		}
		if sess != nil {
			_ = sess.CloseWithError(0, "")
		}
		if abortResponse {
			panic(http.ErrAbortHandler)
		}
		return
	}
	p, ok := a.AdmitFirst(r.Context(), func(ctx context.Context) (zmux.PipeIO, error) {
		first, err := sess.AcceptStream(ctx)
		if err != nil {
			// Closing CONNECT also cancels its request. Settle admission first.
			return zmux.PipeIO{}, err
		}
		return StreamPipe(sess, first), nil
	})
	if !ok {
		if sess != nil && !a.Detached() { // a detached takeover leaves the session to the host
			_ = sess.CloseWithError(0, "")
		}
		return
	}
	// The first setup belongs to this CONNECT request. Later streams
	// use the session lifetime and obtain their own reservations.
	first, cancel := context.WithCancel(r.Context())
	dispatched := make(chan struct{})
	labels.Go(first, "wt-pipe", func() {
		defer close(dispatched)
		_ = a.HandlePipe(first, p, zmux.PipeHint{})
	})
	_ = serve(sess.Context(), l, sess, a)
	cancel()
	<-dispatched
}

// Serve hands the streams of an accepted WebTransport session to l, as
// zmuxquic.Serve does for a QUIC listener: each bidirectional stream is a
// carrier (a bootstrap or a join), each unidirectional stream a lane,
// each passing l's admission on its own (zmux.Listener.HandlePipe).
//
// The HTTP/3 session is served request by request: the admission,
// a refusal at a limit and a closed listener are
// answered on the stream they concern (it is reset or closed), and never end
// the call, unlike zmuxquic.ServeConn, which hands a whole connection over.
// Serve reports only the end of the session: nil when it was closed (by
// either side, with any application code), the connection's error when it
// failed (an idle timeout, a transport error), and ctx's error when ctx ends
// first; the zmux sessions continue on their pipes.
func Serve(ctx context.Context, l *zmux.Listener, sess *Session) error {
	return serve(ctx, l, sess, nil)
}

// serve is Serve, or with a the streams of a session admitted as one
// arrival by its first stream, first.
func serve(ctx context.Context, l *zmux.Listener, sess *Session, a *zmux.Arrival) error {
	handle := func(p zmux.PipeIO) {
		if a != nil {
			_ = a.HandlePipe(ctx, p, zmux.PipeHint{})
		} else {
			_ = l.HandlePipe(ctx, p, zmux.PipeHint{Source: addrPort(sess.RemoteAddr())})
		}
	}
	if a != nil {
		defer a.Release()
	}
	var wg sync.WaitGroup
	wg.Add(1)
	labels.Go(ctx, "wt-accept-lanes", func() {
		defer wg.Done()
		for {
			s, err := sess.AcceptUniStream(ctx)
			if err != nil {
				return
			}
			p := zmux.PipeIO{R: &laneReader{s: s, sess: sess}, Carrier: zmux.CarrierWebTransport}
			labels.Go(ctx, "wt-lane", func() { handle(p) })
		}
	})
	var err error
	for {
		var s *Stream
		s, err = sess.AcceptStream(ctx)
		if err != nil {
			break
		}
		p := StreamPipe(sess, s)
		labels.Go(ctx, "wt-pipe", func() { handle(p) })
	}
	wg.Wait()
	return sessionEnd(err)
}

// sessionEnd translates a clean session close into the Serve result.
func sessionEnd(err error) error {
	if _, ok := errors.AsType[*SessionError](err); ok {
		return nil
	}
	if ae, ok := errors.AsType[*quic.ApplicationError](err); ok && ae.ErrorCode == quic.ApplicationErrorCode(http3.ErrCodeNoError) {
		return nil
	}
	if he, ok := errors.AsType[*http3.Error](err); ok && he.ErrorCode == http3.ErrCodeNoError {
		return nil
	}
	return err
}

// DialOptions supplies HTTP inputs for a WebTransport connection.
type DialOptions struct {
	Header     http.Header
	Credential zmux.CarrierCredential
}

// Connect opens a WebTransport session to url with t and opts.Header and
// starts a zmux client session on its first bidirectional stream, as
// zmuxquic.Connect does on a QUIC connection; the lanes the server opens are
// accepted. The CONNECT request carries opts.Credential (Dial). The
// caller, which may start further zmux sessions on the returned
// WebTransport session (OpenPipe), closes it once the last of them has
// wholly ended (Wait returned, or Done is closed), not sooner: closing it
// resets its streams, the zmux close included. Its code is the last
// session's (SessionCloseCode).
func Connect(ctx context.Context, t *Transport, url string, opts DialOptions, cfg *zmux.Config) (*zmux.Conn, *Session, error) {
	sess, err := Dial(ctx, t, url, opts.Header, opts.Credential)
	if err != nil {
		return nil, nil, err
	}
	p, err := OpenPipe(ctx, sess, zmux.OpenRequest{})
	if err != nil {
		_ = sess.CloseWithError(0, "")
		return nil, nil, err
	}
	c, err := zmux.Start(ctx, p, zmux.RoleClient, cfg)
	if err != nil {
		_ = sess.CloseWithError(0, "")
		return nil, nil, err
	}
	labels.Go(context.Background(), "wt-client-lanes", func() { acceptLanes(sess) })
	return c, sess, nil
}

// SessionCloseCode is the WebTransport session close code and message for
// a zmux session that ended with err: its application error code and
// reason, 0 and none after any other end or for a code beyond the 32 bits
// of a WebTransport session code.
func SessionCloseCode(err error) (SessionErrorCode, string) {
	if ae, ok := errors.AsType[*zmux.ApplicationError](err); ok {
		return sessionCloseCode(uint64(ae.ErrorCode), ae.ErrorMessage)
	}
	return 0, ""
}

func sessionCloseCode(code uint64, reason string) (SessionErrorCode, string) {
	if code > math.MaxUint32 {
		return 0, ""
	}
	return SessionErrorCode(code), reason
}

// acceptLanes routes the lanes the server opens on a client session.
func acceptLanes(sess *Session) {
	for {
		s, err := sess.AcceptUniStream(sess.Context())
		if err != nil {
			return
		}
		// HandleLane closes a refused or failed lane itself; there is no
		// caller to report its error to.
		labels.Go(context.Background(), "wt-lane", func() {
			_ = carrier.HandleLane(sess.Context(), zmux.PipeIO{R: &laneReader{s: s, sess: sess}, Carrier: zmux.CarrierWebTransport})
		})
	}
}

// ConnPool opens pipes on a pool of WebTransport sessions to one URL: at most
// PoolLimits.MaxPipesPerConnection pipes per session at once, sessions
// retired by lifetime limits or failure; the pipes of one session share a
// fate group. It is safe for concurrent use.
type ConnPool struct {
	pool carrier.ConnPool[*wtPooled]
}

// wtPooled is a pooled WebTransport session.
type wtPooled struct {
	sess *Session
	rec  streamio.CloseRecord // the close code of the last zmux session it carried
}

func (wp *wtPooled) Context() context.Context { return wp.sess.Context() }

// Shutdown retires every session: idle ones close now, the others once
// their pipes end; OpenPipe fails afterwards.
func (p *ConnPool) Shutdown() { p.pool.Shutdown() }

// NewConnPool returns a pool that dials url with t, the headers h and cred
// (Dial), within lim.
func NewConnPool(t *Transport, url string, h http.Header, cred zmux.CarrierCredential, lim carrier.PoolLimits) *ConnPool {
	p := &ConnPool{}
	p.pool = carrier.ConnPool[*wtPooled]{PoolLimits: lim, Close: closePooled,
		Traffic: func(wp *wtPooled) (uint64, uint64) {
			return zmuxquic.ConnectionTraffic(quicInContext(wp.sess.Context()).qc)
		},
		Dial: func(ctx context.Context) (*wtPooled, error) {
			sess, err := Dial(ctx, t, url, h, cred)
			if err != nil {
				return nil, err
			}
			labels.Go(context.Background(), "wt-client-lanes", func() { acceptLanes(sess) })
			return &wtPooled{sess: sess}, nil
		}}
	return p
}

// closePooled closes a retired session once none of its pipes has not
// ended (each pipe's inbound side ended or lingered out), with the code of
// the last zmux session it carried.
func closePooled(wp *wtPooled) {
	raw, reason := wp.rec.Get()
	code, reason := sessionCloseCode(raw, reason)
	_ = wp.sess.CloseWithError(code, reason)
}

// OpenPipe opens a pipe on a pooled session; its PipeIO carries the
// session's fate group.
func (p *ConnPool) OpenPipe(ctx context.Context) (zmux.PipeIO, error) {
	if p.pool.Dial == nil {
		return zmux.PipeIO{}, errors.New("zmuxh3: a ConnPool is made by NewConnPool")
	}
	l, err := p.pool.Get(ctx)
	if err != nil {
		return zmux.PipeIO{}, err
	}
	s, err := l.Conn.sess.OpenStreamSync(ctx)
	if err != nil {
		if l.Conn.Context().Err() != nil {
			l.Retire()
		}
		l.Release()
		return zmux.PipeIO{}, err
	}
	// The lease ends once both halves of the pipe have ended, after its
	// inbound side ended or lingered out, or with the session.
	//goland:noinspection GoResourceLeak // PipeIO owns both stream halves and releases the lease when they end.
	ws := newWTStream(l.Conn.sess, s)
	ws.rec = &l.Conn.rec
	ws.lease = carrierio.NewHalfLease(l.Conn.sess.Context(), l.Release)
	pio := ws.pipe()
	pio.FateGroup, pio.Liveness = l.FateGroup, l.Liveness
	return pio, nil
}

// OpenPipe opens a bidirectional stream of a WebTransport session as a
// pipe input (a bootstrap or a join). Supply req.Credential only for
// per-stream admission. A CONNECT credential has already been presented.
func OpenPipe(ctx context.Context, sess *Session, req zmux.OpenRequest) (zmux.PipeIO, error) {
	s, err := sess.OpenStreamSync(ctx)
	if err != nil {
		return zmux.PipeIO{}, err
	}
	p := StreamPipe(sess, s)
	if err := zmux.PresentPipe(ctx, p, req.Credential); err != nil {
		p.W.(*wtStream).Abort(err)
		return zmux.PipeIO{}, err
	}
	return p, nil
}

// StreamPipe adapts a bidirectional stream of a WebTransport session
// to a pipe input (with lanes on the session's unidirectional streams).
func StreamPipe(sess *Session, s *Stream) zmux.PipeIO {
	//goland:noinspection GoResourceLeak // The returned PipeIO owns both stream halves.
	return newWTStream(sess, s).pipe()
}

func newWTStream(sess *Session, s *Stream) *wtStream {
	w := &wtStream{sess: sess}
	w.s = s
	w.state = quicInContext(sess.Context())
	return w
}

type wtStream struct {
	sess *Session
	// rec records the close code for the pooled WebTransport session.
	rec *streamio.CloseRecord
	wtWriter[*Stream]
	rOnce sync.Once
}

// pipe is the pipe input over w.
func (w *wtStream) pipe() zmux.PipeIO {
	return zmux.PipeIO{R: (*wtReader)(w), W: w, Carrier: zmux.CarrierWebTransport}
}

// RecordCloseCode records the code of the pipe's session
// (zmux.CloseCodeRecorder).
func (w *wtStream) RecordCloseCode(code zmux.ApplicationErrorCode, reason string) {
	if w.rec != nil {
		w.rec.Set(uint64(code), reason)
	}
}

// Abort fails both halves of the WebTransport stream.
func (w *wtStream) Abort(err error) {
	w.wtWriter.Abort(err)
	_ = (*wtReader)(w).Close()
}

// CarrierConn is the WebTransport session (lanes are its streams).
func (w *wtStream) CarrierConn() any     { return w.sess }
func (w *wtStream) PhysicalCarrier() any { return quicInContext(w.sess.Context()).qc }

// ConnectionState exposes the QUIC connection's TLS state (exporter).
func (w *wtStream) ConnectionState() tls.ConnectionState {
	return w.sess.state.TLS
}

// CarrierSecure declares the Bound contract: a WebTransport stream is a QUIC stream of a
// connection this process terminates.
func (w *wtStream) CarrierSecure() bool { return true }

// OpenLane opens a unidirectional stream of the session as a lane.
func (w *wtStream) OpenLane(ctx context.Context) (io.WriteCloser, error) {
	s, err := w.sess.OpenUniStreamSync(ctx)
	if err != nil {
		return nil, err
	}
	return &wtWriter[*Stream]{s: s, state: w.state}, nil
}

type wtReader wtStream

func (r *wtReader) Read(p []byte) (int, error) {
	n, err := r.s.Read(p)
	return n, r.state.CarrierError(err)
}

func (r *wtReader) Close() error {
	r.rOnce.Do(func() { r.s.CancelRead(carrierFailed); r.lease.HalfEnded() })
	return nil
}

// RecordCloseCode of the receiving half (zmux.CloseCodeRecorder).
func (r *wtReader) RecordCloseCode(code zmux.ApplicationErrorCode, reason string) {
	(*wtStream)(r).RecordCloseCode(code, reason)
}

func (r *wtReader) CarrierConn() any                      { return r.sess }
func (r *wtReader) PhysicalCarrier() any                  { return quicInContext(r.sess.Context()).qc }
func (r *wtReader) CarrierSampler() *carrierstats.Sampler { return (*wtStream)(r).CarrierSampler() }

type laneReader struct {
	s    *Stream
	sess *Session
	once sync.Once
}

func (l *laneReader) Read(p []byte) (int, error) {
	n, err := l.s.Read(p)
	if err != nil {
		err = quicInContext(l.sess.Context()).CarrierError(err)
	}
	return n, err
}
func (l *laneReader) Close() error {
	l.once.Do(func() { l.s.CancelRead(carrierFailed) })
	return nil
}
func (l *laneReader) CarrierConn() any { return l.sess }
func (l *laneReader) CarrierSampler() *carrierstats.Sampler {
	return quicInContext(l.sess.Context()).CarrierSampler()
}

// WebTransportCandidate is a WebTransport stream to url for the session controller,
// for a client that reaches the server directly: each carrier is the first
// stream of a new WebTransport session (Dial with the headers h and
// the request credential), which is closed once the pipe has ended, with
// the zmux session's code.
func WebTransportCandidate(t *Transport, url string, h http.Header) zmux.Candidate {
	return zmux.Candidate{Kind: zmux.CarrierWebTransport, CanStart: true, Layout: []zmux.AttachmentSpec{{Directions: zmux.Both}},
		Opener: func(ctx context.Context, req zmux.OpenRequest) ([]zmux.PipeIO, error) {
			p := NewConnPool(t, url, h, req.Credential, carrier.PoolLimits{MaxPipesPerConnectionLifetime: 1})
			pipe, err := p.OpenPipe(ctx)
			return []zmux.PipeIO{pipe}, err
		}}
}

// HTTP3Candidate is a bidirectional streaming request over HTTP/3 to url
// for the session controller (zmuxhttp.Streaming.Candidate with an HTTP/3 client, such
// as HTTPClient's). Its kind describes this end's hop only: the first
// peer may be an HTTP/3 intermediary in front of the server.
func HTTP3Candidate(client *http.Client, url string, h http.Header) zmux.Candidate {
	c := zmuxhttp.Streaming{Client: client, URL: url, Header: h}.Candidate()
	c.Kind = zmux.CarrierHTTP3
	open := c.Opener
	c.Opener = func(ctx context.Context, req zmux.OpenRequest) ([]zmux.PipeIO, error) {
		pipes, err := open(ctx, req)
		for i := range pipes {
			pipes[i].Carrier = zmux.CarrierHTTP3
		}
		return pipes, err
	}
	return c
}

// addrPort is a's address and port (zero when it is not an IP address).
func addrPort(a net.Addr) netip.AddrPort {
	ap, _ := netip.ParseAddrPort(a.String())
	return ap
}
