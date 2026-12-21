package zmux_test

import (
	"context"
	"crypto/tls"
	"errors"
	"log"
	"math"
	"net"
	"net/http"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/admit"
	"github.com/zmuxio/zmux-go/zmuxhttp"
)

func ExampleListenerConfig() {
	_ = func(base, bulk *zmux.Config, trusted func(any) bool) *zmux.ListenerConfig {
		lc := &zmux.ListenerConfig{
			Config: base,
			OfferConfig: func(_ context.Context, r *zmux.OfferRequest) *zmux.Config {
				if r.Info.TLS != nil && r.Info.TLS.ServerName == "bulk.example" {
					return bulk // before the client is authenticated
				}
				return nil // base
			},
			SessionConfig: func(_ context.Context, r *zmux.SessionRequest) (*zmux.Config, error) {
				cfg := r.Offered // a copy; nil when nothing was offered
				if cfg == nil {
					cfg = base.Clone()
				}
				if trusted(r.Admitted) {
					cfg.MaxIncomingStreams *= 4 // grants may only grow
				}
				return cfg, nil
			},
		}
		return lc
	}
}

func ExampleIsRetryable() {
	_ = func(st *zmux.Stream, buf []byte) {
		_, err := st.Read(buf)
		var app *zmux.ApplicationError
		switch {
		case zmux.IsRetryable(err):
			// the peer did not process the stream: send it again
		case errors.Is(err, zmux.ErrIdleTimeout):
			// the session timed out
		case errors.Is(err, zmux.ErrResumeTimeout), errors.Is(err, zmux.ErrPipesLost):
			// every pipe was lost (and not resumed in time); errors.Unwrap(err)
			// is the error of the last pipe lost
			log.Println("paths down:", errors.Unwrap(err))
		case errors.As(err, &app) && app.Remote:
			// the peer closed the session with app.ErrorCode
		case errors.Is(err, net.ErrClosed):
			// the session ended for another reason
		}
	}
}

func ExamplePipe_Update() {
	_ = func(p *zmux.Pipe) error {
		err := p.Update(zmux.PipeUpdate{SendStandby: zmux.Set(false), Weight: zmux.Clear[uint64]()})
		return err
	}
}

func Example_httpExchange() {
	_ = func(l *zmux.Listener, psk []byte) error {
		h, err := zmuxhttp.NewExchangeHandler(l, nil, zmuxhttp.ExchangeConfig{PSK: psk})
		if err != nil {
			return err
		}
		defer func() { _ = h.Close() }()
		http.Handle("/x/", h)
		return nil
	}
	_ = func(ctx context.Context, client *http.Client, psk []byte, cfg *zmux.Config) (*zmux.Conn, error) {
		p, err := zmuxhttp.Exchange{Client: client, URL: "https://example.com/x/{instance}/{nonce}",
			Config: zmuxhttp.ExchangeConfig{PSK: psk}}.Dial(ctx)
		if err != nil {
			return nil, err
		}
		conn, err := zmux.Start(ctx, p, zmux.RoleClient, cfg) // or conn.AddPipe(ctx, p, opts)
		return conn, err
	}
}

func Example_prefixAdmission() {
	_ = func(ctx context.Context, ticket admit.PrefixCredential, outer [32]byte, ticketEnd uint64, cfg *zmux.Config,
		ln net.Listener, tlsConf *tls.Config, addr string) (*zmux.Conn, error) {
		window := admit.PrefixWindow{Slot: 30 * time.Second, Skew: 1}
		generations := []admit.PrefixGeneration{{Key: outer, LastSlot: math.MaxUint64}}
		store, err := admit.NewMemoryPrefixStore(window, generations, 0)
		if err != nil {
			return nil, err
		}
		if err := store.AddTicket(admit.PrefixTicket{PrefixCredential: ticket, LastSlot: ticketEnd, SingleUse: true}); err != nil {
			return nil, err
		}
		carrier := admit.PrefixCarrierOptions{BindTLS: true}
		v, err := admit.NewPrefixAuthVerifier(admit.PrefixAuthVerifierOptions{PrefixCarrierOptions: carrier, Store: store})
		if err != nil {
			return nil, err
		}
		l, err := zmux.NewListener(&zmux.ListenerConfig{Config: cfg, Admission: v.Admission()})
		if err != nil {
			return nil, err
		}
		go func() { _ = l.ServeTLS(ctx, ln, tlsConf) }()

		// Client configuration uses the ticket and outer key provisioned for its entrance.
		auth, err := admit.NewPrefixAuth(admit.PrefixAuthOptions{PrefixCarrierOptions: carrier, Slot: window.Slot}, ticket, generations...)
		if err != nil {
			return nil, err
		}
		pipe, err := zmux.DialTLS(ctx, "tcp", addr, tlsConf, zmux.DialOptions{Credential: auth})
		if err != nil {
			return nil, err
		}
		conn, err := zmux.Start(ctx, pipe, zmux.RoleClient, nil)
		return conn, err
	}
}
