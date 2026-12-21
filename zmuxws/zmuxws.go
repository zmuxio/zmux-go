// Package zmuxws carries zmux pipes over WebSocket. Every binary message
// is one record's Frames field (FramingRecords), so that
// intermediaries that re-chunk the byte stream cannot break records; a
// text message fails the pipe. The subprotocol (Sec-WebSocket-Protocol)
// is the application protocol identifier, as ALPN is over TLS: DefaultALPN
// ("qmux-02"), "qmux-02.<application>" or an application's own identifier,
// each also accepted as its draft-01 alias (zmux.ALPNAlias).
//
// Handler serves upgrade requests to a zmux.Listener; Dial
// opens a WebSocket to a ws:// or wss:// URL; ConnPipe adapts a connection
// established otherwise. A client's credential travels
// in its header form, such as admit.PrefixAuth's Zmux-Prefix-Auth field.
//
// For WSS, use zmuxhttp.ServeTLS(srv, ln, certFile, keyFile) so a
// deadline can check input below TLS after the HTTP/1.1 upgrade.
//
// A carrier has the state of the TLS beneath it that this process
// terminates (ConnectionState): a client's wss connection, or the TLS
// connection of a server's request (r.TLS), so that zmux.PipeAuth.Exporter works over wss.
// Such a carrier declares the Bound contract (adapter.CarrierSecure, zmux.BoundTLS). Where TLS ends elsewhere (a ws URL, or a server behind a
// TLS-terminating proxy) the state is not HandshakeComplete, and both fail
// rather than bind to TLS that is not the peer's. Only the exporter
// binding, or a client that pins the server, proves the TLS end to end.
//
// A close frame is the graceful end of a pipe; a connection that ends
// without one is a failure. A pipe that zmux aborts closes the connection
// beneath without a close frame, so that the peer sees a failure.
package zmuxws

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/djylb/netx/httphead"
	"github.com/djylb/netx/wsconn"
	"github.com/djylb/netx/wsconn/wshttp"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/zmuxhttp"
)

// options are the connection settings of both ends: messages up to one
// byte above the largest record plus 64 bytes for the per-message
// overhead of a carrier transform (such as an AEAD tag), so that a peer
// cannot make a carrier buffer much more than a record, and a message
// above the session's limit reaches it as the oversized record it is.
var options = wsconn.Options{ReadLimit: zmux.MaxRecordSize + 1 + 64}

// NoSubprotocol in the protocols of Handler accepts an upgrade request that
// has no Sec-WebSocket-Protocol field, and as the only entry of
// DialOptions.Protocols sends none. The pipe's Protocol is then "".
const NoSubprotocol = ""

// accepted lists each server preference followed by its alias.
func accepted(protocols []string) ([]string, bool) {
	return subprotocols(protocols, true)
}

// offered advertises the named preferences before any aliases.
func offered(protocols []string) ([]string, error) {
	out, none := subprotocols(protocols, false)
	if none {
		if len(protocols) != 1 {
			return nil, fmt.Errorf("%w: zmuxws.NoSubprotocol cannot be offered with other protocols", zmux.ErrInvalidConfig)
		}
		return nil, nil
	}
	return out, nil
}

func subprotocols(protocols []string, interleave bool) (out []string, none bool) {
	if len(protocols) == 0 {
		protocols = []string{zmux.DefaultALPN}
	}
	out = make([]string, 0, 2*len(protocols))
	var aliases []string
	for _, p := range protocols {
		if p == NoSubprotocol {
			none = true
			continue
		}
		out = append(out, p)
		if alias, ok := zmux.ALPNAlias(p); ok {
			if interleave {
				out = append(out, alias)
			} else {
				aliases = append(aliases, alias)
			}
		}
	}
	return append(out, aliases...), none
}

// ---- server ----

// NewHandler returns an http.Handler that upgrades WebSocket requests to
// carriers of l. protocols are the subprotocols it accepts, by preference
// (none: zmux.DefaultALPN), each also as its alias. NoSubprotocol among
// them also accepts a request with no Sec-WebSocket-Protocol field; a
// request that offers subprotocols, none of them accepted, is not
// accepted.
//
// Nothing is answered before a request is accepted: a request that is not
// a valid WebSocket upgrade or offers no accepted subprotocol is served by
// o.Next, and an upgrade request then passes l's admission
// (zmux.ListenerAdapter.AdmitUpgrade, decided on the request head, without a
// prefix). An accepted request is answered with 101 and its connection is
// handed to the listener (zmux.Arrival.HandlePipe), with
// the request's source (o.Trusted). A head decision of zmux.VerdictDefer
// defers the admission to the connection's first message: the request is
// answered with 101 (zmux.Arrival.AdmitFirst), and the decision on that
// message accepts the connection as above, or hands it, the message
// replayed, to zmux.ListenerConfig.Fallback, or stalls or closes it; the
// handler returns once that is done (a connection over an HTTP/2 stream
// that the host detached, zmux.Takeover.Detach, keeps it until the host
// closes the connection or the request ends). A request forwarded from
// early data is answered 425 (Too Early). o may be nil; an invalid o is an
// error.
//
// HTTP/1.1 requests are hijacked; an HTTP/2 extended CONNECT (RFC 8441,
// see package wshttp) runs over its stream.
func NewHandler(l *zmux.Listener, o *zmuxhttp.Options, protocols ...string) (http.Handler, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	subs, none := accepted(protocols)
	h := &handler{l: l, none: none, so: wsconn.ServerOptions{
		Options:      options,
		Subprotocols: subs,
		// Origins are the admission's to decide; zmux clients are seldom
		// browsers.
		CheckOrigin: wsconn.AnyOrigin,
	}}
	if o != nil {
		h.o = *o
	}
	return h, nil
}

type handler struct {
	l  *zmux.Listener
	o  zmuxhttp.Options
	so wsconn.ServerOptions
	// none accepts a request without a Sec-WebSocket-Protocol field.
	none bool
}

// Keep the original TCP connection on the write side: wsconn selects
// writev by concrete type. Only replace the hijacked reader's source.
type upgradeWriter struct {
	http.ResponseWriter
	input *carrierio.Input
}

func (w *upgradeWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	c, rw, err := http.NewResponseController(w.ResponseWriter).Hijack()
	if err != nil {
		return c, rw, err
	}
	//goland:noinspection GoResourceLeak // the caller of Hijack owns the connection
	conn := carrierio.DecoderConn(c)
	w.input = carrierio.InputOf(conn)
	if _, ok := c.(*net.TCPConn); ok {
		if rw == nil {
			rw = bufio.NewReadWriter(bufio.NewReader(conn), bufio.NewWriter(c))
		} else {
			var src io.Reader = conn
			if n := rw.Reader.Buffered(); n != 0 {
				prefix, _ := rw.Peek(n)
				src = io.MultiReader(bytes.NewReader(bytes.Clone(prefix)), conn)
			}
			rw.Reader.Reset(src)
		}
	}
	return c, rw, nil
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.ServeUpgrade(w, r, &h.o)
}

func (h *handler) ServeUpgrade(w http.ResponseWriter, r *http.Request, o *zmuxhttp.Options) {
	// The 101 carries Date, as an origin server's responses do (RFC 9110
	// 6.6.1).
	so := h.so
	so.Header = append(slices.Clip(h.so.Header), httphead.Field{Name: "Date", Value: time.Now().UTC().Format(http.TimeFormat)})
	hs, err := wshttp.Check(w, r, &so)
	// Check reports no subprotocol both for a request that offers none and
	// for one whose offers are all unaccepted.
	if err != nil || hs.Subprotocol == "" && (!h.none || len(r.Header.Values("Sec-WebSocket-Protocol")) != 0) {
		o.Fallback(w, r)
		return
	}
	a, ok := h.l.Adapter().AdmitUpgrade(w, r, o.Trusted, o.Next)
	if !ok {
		return
	}
	var c *wsconn.Conn
	p, ok := a.AdmitFirst(r.Context(), func(setup context.Context) (zmux.PipeIO, error) {
		req := r
		if hs.ExtendedConnect {
			// wshttp retains the request context for the HTTP/2 stream.
			// Bound the upgrade flush without shortening that lifetime.
			finished := make(chan struct{})
			stop := context.AfterFunc(setup, func() { defer close(finished); _ = http.NewResponseController(w).SetWriteDeadline(time.Now()) })
			defer func() {
				if !stop() {
					<-finished
				}
			}()
		} else {
			req = r.WithContext(setup)
		}
		var err error
		upgrade := upgradeWriter{ResponseWriter: w}
		response := w
		if !hs.ExtendedConnect {
			response = &upgrade
		}
		if c, err = wshttp.Accept(response, req, hs); err != nil {
			if _, ok := errors.AsType[*wsconn.HandshakeError](err); ok {
				// Nothing was answered.
				o.Fallback(w, r)
			}
			return zmux.PipeIO{}, err // the upgrade failed: no pipe input
		}
		return pipe(c, r.TLS, upgrade.input), nil
	})
	if c == nil {
		return
	}
	if ok {
		_ = a.HandlePipe(r.Context(), p, zmux.PipeHint{})
	}
	// Over an HTTP/2 stream, the handler outlives the connection.
	<-wshttp.Done(c)
}

// ---- client ----

// DialOptions configure Dial. The zero value offers
// zmux.DefaultALPN and dials with a net.Dialer.
type DialOptions struct {
	// Credential is presented in the upgrade request (its Header form,
	// bound to the TLS connection of a wss URL) for the server's
	// admission; nil inherits the credential of the operation, if any.
	Credential zmux.CarrierCredential
	// Dialer dials the TCP connection, such as through a proxy; nil is a
	// net.Dialer.
	Dialer interface {
		DialContext(ctx context.Context, network, addr string) (net.Conn, error)
	}
	// Header holds fields added to the upgrade request, such as
	// a credential's. A Host field sets the
	// request's Host; the handshake's own fields are refused.
	Header http.Header
	// TLSConfig configures the TLS of wss URLs; nil verifies the URL's
	// host with the system roots. Without a ServerName, the URL's host is
	// verified.
	TLSConfig *tls.Config
	// Protocols are the subprotocols offered, by preference (none:
	// zmux.DefaultALPN), followed by their aliases. []string{NoSubprotocol}
	// offers none; NoSubprotocol with other entries is
	// zmux.ErrInvalidConfig.
	Protocols []string
	// HandshakeTimeout bounds the dial and the handshakes, of every
	// redirect together, when ctx has no deadline (zero: 10 s; negative:
	// no timeout).
	HandshakeTimeout time.Duration
	// MaxRedirects bounds the redirects of the upgrade followed, each on a
	// new connection with the credential presented anew, as
	// dialWebSocket follows the redirects zmuxhttp.CheckRedirect allows. Zero is zmuxhttp.DefaultRedirects
	// (5); a negative value follows none. A refused one is a
	// *zmuxhttp.RedirectError.
	MaxRedirects int
}

// Dial opens a WebSocket to rawURL (ws:// or wss://) and returns it as
// a pipe input: for zmux.Start, Conn.AddPipe, or a carrier pool. The
// upgrade request carries o.Credential.
func Dial(ctx context.Context, rawURL string, o *DialOptions) (zmux.PipeIO, error) {
	p, _, err := dialWebSocket(ctx, rawURL, o, nil)
	return p, err
}

// dialWebSocket follows the redirects zmuxhttp.CheckRedirect allows, each over a new connection with the
// credential presented anew; it returns the final URL.
func dialWebSocket(ctx context.Context, rawURL string, o *DialOptions, cred zmux.CarrierCredential) (zmux.PipeIO, string, error) {
	if o == nil {
		o = &DialOptions{}
	}
	cred = cmp.Or(o.Credential, cred)
	timeout := o.HandshakeTimeout
	if timeout == 0 {
		timeout = wsconn.DefaultHandshakeTimeout
	}
	if _, ok := ctx.Deadline(); !ok && timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	for hops := 0; ; hops++ {
		p, err := dialOnce(ctx, rawURL, o, cred)
		var he *wsconn.HandshakeError
		if !errors.As(err, &he) || he.Response == nil || !zmuxhttp.IsRedirect(he.Status) {
			return p, rawURL, err
		}
		from, perr := url.Parse(rawURL)
		if perr != nil {
			return p, rawURL, err
		}
		loc := he.Response.Header.Get("Location")
		next, rerr := zmuxhttp.FollowRedirect(from, http.MethodGet, he.Status, loc, hops, o.MaxRedirects)
		if rerr != nil {
			return zmux.PipeIO{}, rawURL, rerr
		}
		rawURL = next.String()
	}
}

func dialOnce(ctx context.Context, rawURL string, o *DialOptions, cred zmux.CarrierCredential) (zmux.PipeIO, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return zmux.PipeIO{}, err
	}
	secure := u.Scheme == "wss" || u.Scheme == "https"
	if !secure && u.Scheme != "ws" && u.Scheme != "http" || u.Hostname() == "" {
		return zmux.PipeIO{}, fmt.Errorf("zmuxws: not a ws or wss URL: %q", rawURL)
	}
	subs, err := offered(o.Protocols)
	if err != nil {
		return zmux.PipeIO{}, err
	}
	co := wsconn.ClientOptions{
		Options:          options,
		Subprotocols:     subs,
		HandshakeTimeout: o.HandshakeTimeout,
	}
	for name, vs := range o.Header {
		if http.CanonicalHeaderKey(name) == "Host" {
			if len(vs) > 0 {
				co.Host = vs[0]
			}
			continue
		}
		for _, v := range vs {
			co.Header = append(co.Header, httphead.Field{Name: name, Value: v})
		}
	}
	port := u.Port()
	if port == "" {
		port = "80"
		if secure {
			port = "443"
		}
	}
	addr := net.JoinHostPort(u.Hostname(), port)
	var d interface {
		DialContext(ctx context.Context, network, addr string) (net.Conn, error)
	} = &net.Dialer{}
	switch {
	case secure:
		d = &tlsDialer{forward: o.Dialer, config: o.TLSConfig}
	case o.Dialer != nil:
		d = o.Dialer
	}
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return zmux.PipeIO{}, err
	}
	if cred != nil {
		peer, _ := netip.ParseAddrPort(nc.RemoteAddr().String())
		info := &zmux.CarrierInfo{Peer: peer, Stage: zmux.StageHead, Encrypted: secure, TLS: tlsState(nc)}
		name, value, err := zmuxhttp.CredentialHeader(cred, info, o.Header)
		if err != nil {
			_ = nc.Close()
			return zmux.PipeIO{}, err
		}
		co.Header = append(co.Header, httphead.Field{Name: name, Value: value})
	}
	return handshake(ctx, nc, rawURL, &co)
}

func handshake(ctx context.Context, nc net.Conn, rawURL string, co *wsconn.ClientOptions) (zmux.PipeIO, error) {
	//goland:noinspection GoResourceLeak // Client closes nc on failure; the returned PipeIO owns c on success.
	c, _, err := wsconn.Client(ctx, carrierio.DecoderConn(nc), rawURL, co)
	if err != nil {
		return zmux.PipeIO{}, err
	}
	return ConnPipe(c), nil
}

// tlsDialer dials TLS over forward (a net.Dialer when nil).
type tlsDialer struct {
	forward interface {
		DialContext(ctx context.Context, network, addr string) (net.Conn, error)
	}
	config *tls.Config
}

func (d *tlsDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	dialer := d.forward
	if dialer == nil {
		dialer = &net.Dialer{}
	}
	raw, err := dialer.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	return carrierio.ClientTLS(ctx, raw, addr, d.config)
}

// ---- carrier ----

// ConnPipe returns a WebSocket connection, client or server, as a pipe input
// with message framing. A connection established by other means should
// have a read limit of at least zmux.MaxRecordSize+1, 64 bytes more under a
// transform (wsconn's default
// is above it). Its ConnectionState is that of c's own connection when
// that is a TLS connection, else not HandshakeComplete.
func ConnPipe(c *wsconn.Conn) zmux.PipeIO {
	return pipe(c, tlsState(c.NetConn()), carrierio.InputOf(c.NetConn()))
}

func pipe(c *wsconn.Conn, st *tls.ConnectionState, input *carrierio.Input) zmux.PipeIO {
	if st != nil && !st.HandshakeComplete {
		st = nil
	}
	p := &carrier{c: c, tls: st, input: input}
	return zmux.PipeIO{R: p, W: p, Framing: zmux.FramingRecords, Carrier: zmux.CarrierWebSocket, Protocol: c.Subprotocol()}
}

// tlsState is the state of nc's TLS when nc is a TLS connection.
func tlsState(nc net.Conn) *tls.ConnectionState {
	tc, ok := nc.(interface{ ConnectionState() tls.ConnectionState })
	if !ok {
		return nil
	}
	st := tc.ConnectionState()
	return &st
}

// carrier is both halves of a pipe over a WebSocket connection: one
// binary message per record.
type carrier struct {
	input *carrierio.Input
	c     *wsconn.Conn
	tls   *tls.ConnectionState // nil: no TLS terminated here
}

func (p *carrier) CarrierInput() *carrierio.Input { return p.input }

// CarrierSecure reports the Bound contract on the TLS this process terminates.
func (p *carrier) CarrierSecure() bool { return p.tls != nil && zmux.BoundTLS(*p.tls) }

// ConnectionState returns the state of the TLS beneath the connection,
// shared by the streams of one HTTP/2 connection; without TLS terminated
// in this process it is the zero state, not HandshakeComplete.
func (p *carrier) ConnectionState() tls.ConnectionState {
	if p.tls == nil {
		return tls.ConnectionState{}
	}
	return *p.tls
}

var errMessageCarrier = errors.New("zmuxws: a message carrier has no byte stream")

// ReadMessage returns the next binary message when it holds at most limit
// bytes (zmux.MessageReader); a longer one, also after decompression, is
// read no further and fails the carrier (status 1009) with
// zmux.ErrMessageTooLarge. The peer's close frame is the end of the pipe
// (io.EOF); a connection that ends without one, and a text message, fail
// it.
func (p *carrier) ReadMessage(limit int) (zmux.ReceivedMessage, error) {
	m, err := p.message(p.c.ReadMessageLimit(int64(max(limit, 0))))
	if errors.Is(err, wsconn.ErrMessageTooLarge) {
		return zmux.ReceivedMessage{}, zmux.ErrMessageTooLarge
	}
	if err != nil {
		return zmux.ReceivedMessage{}, err
	}
	return zmux.OwnMessage(m), nil
}

// message maps a read of the connection to the carrier's result.
func (p *carrier) message(typ wsconn.MessageType, m []byte, err error) ([]byte, error) {
	var ce *wsconn.CloseError
	switch {
	case err == nil && typ != wsconn.Binary:
		return nil, errors.New("zmuxws: a text message on a zmux carrier")
	case err == nil:
		return m, nil
	case errors.As(err, &ce):
		return nil, io.EOF
	case errors.Is(err, io.EOF):
		return nil, io.ErrUnexpectedEOF
	}
	return nil, err
}

// WriteMessage sends m as one binary message.
func (p *carrier) WriteMessage(m []byte) error { return p.c.WriteMessage(wsconn.Binary, m) }

// WriteMessages sends msgs as binary messages in one write to the
// connection beneath (adapter.MessageBatchWriter).
func (p *carrier) WriteMessages(msgs [][]byte) error {
	return p.c.WriteMessages(wsconn.Binary, msgs)
}

var _ adapter.MessageBatchWriter = (*carrier)(nil)

func (p *carrier) Read(_ []byte) (int, error) { return 0, errMessageCarrier }

// CarrierConn identifies the connection shared by the WebSocket's halves.
func (p *carrier) CarrierConn() any { return carrierio.DecoderSource(p.c.NetConn()) }

func (p *carrier) CarrierSampler() *carrierstats.Sampler {
	return carrierstats.SocketSampler(p.c.NetConn())
}

func (p *carrier) Write(_ []byte) (int, error) { return 0, errMessageCarrier }

// CloseWrite sends a close frame: the graceful end of the pipe.
func (p *carrier) CloseWrite() error { return p.c.CloseWrite() }

// Close ends the closing handshake, within wsconn's close timeout.
func (p *carrier) Close() error { return p.c.Close() }

// Abort closes the connection beneath (the TCP connection under TLS)
// without a close frame.
func (p *carrier) Abort(_ error) {
	nc := p.c.NetConn()
	if tc, ok := nc.(adapter.NetConner); ok {
		nc = tc.NetConn()
	}
	_ = nc.Close()
}

// SetReadDeadline bounds reads, as zmux.Admission.AdmitPipe needs.
func (p *carrier) SetReadDeadline(t time.Time) error { return p.c.SetReadDeadline(t) }

// Candidate is a WebSocket to rawURL for the session controller, dialed as Dial
// does with o (nil: the zero DialOptions), inheriting the request credential
// when o.Credential is unset. A refused upgrade is reported as a
// *zmuxhttp.StatusError, so that the controller observes the refusal.
func Candidate(rawURL string, o *DialOptions) zmux.Candidate {
	var opts DialOptions
	if o != nil {
		opts = *o
	}
	t := zmuxhttp.NewTarget(rawURL)
	return zmux.Candidate{Kind: zmux.CarrierWebSocket, CanStart: true, Layout: []zmux.AttachmentSpec{{Directions: zmux.Both}}, Opener: func(ctx context.Context, req zmux.OpenRequest) ([]zmux.PipeIO, error) {
		p, final, err := dialWebSocket(ctx, t.URL(), &opts, req.Credential)
		if err == nil {
			t.Redirected(final)
		} else {
			t.Reset()
		}
		var he *wsconn.HandshakeError
		if errors.As(err, &he) && he.Status != 0 {
			return []zmux.PipeIO{p}, fmt.Errorf("%w: %w", &zmuxhttp.StatusError{StatusCode: he.Status,
				Status: strconv.Itoa(he.Status) + " " + http.StatusText(he.Status)}, err)
		}
		return []zmux.PipeIO{p}, err
	}}
}
