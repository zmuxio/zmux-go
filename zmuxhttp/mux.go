package zmuxhttp

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/httpx"
)

// Class is the carrier class of an HTTP request on a unified endpoint,
// decided by its head alone.
type Class uint8

const (
	// ClassNone is a request that is not a carrier: the host's.
	ClassNone Class = iota
	// ClassWebSocket is a WebSocket opening handshake: a GET with
	// Upgrade: websocket, or an extended CONNECT for websocket.
	ClassWebSocket
	// ClassWebTransport is an extended CONNECT for webtransport (or
	// a versioned token such as webtransport-h3).
	ClassWebTransport
	// ClassDownlink is a GET with the pairing field (HeaderPair).
	ClassDownlink
	// ClassUplink is a POST with the pairing field (a split
	// bootstrap's uplink).
	ClassUplink
	// ClassExchange is a POST with a Content-Length, an exchange carrier.
	ClassExchange
	// ClassBidirectional is a POST without a Content-Length.
	ClassBidirectional
)

var httpClassNames = [...]string{"none", "websocket", "webtransport", "downlink", "uplink", "exchange", "bidirectional"}

func (c Class) String() string {
	if int(c) < len(httpClassNames) {
		return httpClassNames[c]
	}
	return "Class(?)"
}

// Classify reads only the request head. A nil Options uses HeaderPair.
func (o *Options) Classify(r *http.Request) Class {
	pair := o.pairField()
	switch r.Method {
	case http.MethodGet:
		switch {
		case r.ProtoMajor == 1 && headerHasToken(r.Header, "Upgrade", "websocket"):
			return ClassWebSocket
		case pairValue(r.Header, pair) != "":
			return ClassDownlink
		}
	case http.MethodConnect:
		// net/http gives an HTTP/2 extended CONNECT's :protocol as a
		// header field, HTTP/3 servers as the request's Proto.
		proto := r.Header.Get(":protocol")
		if proto == "" && !strings.HasPrefix(r.Proto, "HTTP/") {
			proto = r.Proto
		}
		switch {
		case strings.EqualFold(proto, "websocket"):
			return ClassWebSocket
		case strings.EqualFold(proto, "webtransport-h3"), strings.EqualFold(proto, "webtransport"):
			// webtransport is the name of earlier drafts.
			return ClassWebTransport
		}
	case http.MethodPost:
		switch {
		case pairValue(r.Header, pair) != "":
			return ClassUplink
		case r.ContentLength >= 0:
			return ClassExchange
		}
		return ClassBidirectional
	}
	return ClassNone
}

// pairValue reads the first value, like Header.Get. pairField has
// already canonicalized the key.
func pairValue(h http.Header, pair string) string {
	if vs := h[pair]; len(vs) > 0 {
		return vs[0]
	}
	return ""
}

// headerHasToken reports whether a comma-separated field of h holds token
// (case-insensitively).
func headerHasToken(h http.Header, name, token string) bool {
	for _, v := range h.Values(name) {
		for t := range strings.SplitSeq(v, ",") {
			if strings.EqualFold(strings.TrimSpace(t), token) {
				return true
			}
		}
	}
	return false
}

// Mux classifies each request once. Its Options govern all built-in
// adapters, including pairing, trusted proxies and fallback. A custom
// http.Handler receives requests of its configured class directly.
// Requests without an adapter go to Options.Fallback.
//
// Behind a reverse proxy that speaks HTTP/2 to the server without TLS,
// serve the endpoint with prior-knowledge HTTP/2 enabled, so that
// bidirectional carriers pass:
//
//	srv := &http.Server{Handler: endpoint, Protocols: new(http.Protocols)}
//	srv.Protocols.SetHTTP1(true)
//	srv.Protocols.SetUnencryptedHTTP2(true)
type Mux struct {
	o      Options
	routes [ClassBidirectional + 1]route
}

type route func(http.ResponseWriter, *http.Request, Class, *Options)

// Routes selects the adapters of a unified endpoint. A nil handler
// leaves its requests to Options.Fallback.
type Routes struct {
	Stream       http.Handler // streaming and both halves of a split carrier
	Exchange     http.Handler
	WebSocket    http.Handler
	WebTransport http.Handler
}

// NewMux validates and snapshots the endpoint options. Built-in handlers
// use these options throughout a request. Their standalone options only
// apply when served directly.
func NewMux(o *Options, handlers Routes) (*Mux, error) {
	if err := o.Validate(); err != nil {
		return nil, err
	}
	m := new(Mux)
	if o != nil {
		m.o = *o
	}
	if m.o.PairField != "" {
		m.o.PairField = m.o.pairField()
	}
	stream := bind(handlers.Stream)
	m.routes[ClassDownlink], m.routes[ClassUplink], m.routes[ClassBidirectional] = stream, stream, stream
	m.routes[ClassExchange] = bind(handlers.Exchange)
	m.routes[ClassWebSocket] = bind(handlers.WebSocket)
	m.routes[ClassWebTransport] = bind(handlers.WebTransport)
	return m, nil
}

func bind(h http.Handler) route {
	switch a := h.(type) {
	case nil:
		return nil
	case interface {
		serveClass(http.ResponseWriter, *http.Request, Class, *Options)
	}:
		return a.serveClass
	case interface {
		ServeUpgrade(http.ResponseWriter, *http.Request, *Options)
	}:
		return func(w http.ResponseWriter, r *http.Request, _ Class, o *Options) { a.ServeUpgrade(w, r, o) }
	default:
		return func(w http.ResponseWriter, r *http.Request, _ Class, _ *Options) { h.ServeHTTP(w, r) }
	}
}

// ServeHTTP dispatches r by its class.
func (m *Mux) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	class := m.o.Classify(r)
	if serve := m.routes[class]; serve != nil {
		serve(w, r, class, &m.o)
		return
	}
	m.o.Fallback(w, r)
}

// pairField returns the canonical request field of o's pairing (HeaderPair
// for a nil o or an empty PairField).
func (o *Options) pairField() string {
	if o == nil || o.PairField == "" {
		return HeaderPair
	}
	return http.CanonicalHeaderKey(o.PairField)
}

// checkPairField checks a pairing field with the rule of
// httpx.CheckField.
func checkPairField(field string) error {
	if why := httpx.CheckField(field); why != "" {
		return fmt.Errorf("%w: pairing field %q %s", zmux.ErrInvalidConfig, field, why)
	}
	return nil
}
