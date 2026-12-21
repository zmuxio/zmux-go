package zmuxhttp

import (
	"context"
	"net"
	"net/http"
	"runtime"
	"sync"
	"weak"

	"github.com/zmuxio/zmux-go"
)

// ServeTLS serves HTTPS and WSS on a raw listener using srv.ServeTLS.
// Configure srv before serving. Calls for different listeners can run
// concurrently. The server keeps its ConnContext hook, TLS configuration,
// protocol negotiation and shutdown lifecycle.
func ServeTLS(srv *http.Server, ln net.Listener, certFile, keyFile string) error {
	installConnContext(srv)
	return srv.ServeTLS(zmux.UnderTLS(ln), certFile, keyFile)
}

// A server may outlive all its listeners and later serve another one.
// Keep only weak keys and never write ConnContext once serving has begun.
var installed sync.Map // weak.Pointer[http.Server] -> *sync.Once

func installConnContext(srv *http.Server) {
	key := weak.Make(srv)
	once, _ := installed.LoadOrStore(key, new(sync.Once))
	once.(*sync.Once).Do(func() {
		if prev := srv.ConnContext; prev == nil {
			srv.ConnContext = ConnContext
		} else {
			srv.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
				ctx = prev(ctx, conn)
				if ctx.Value(carrierConnKey{}) != nil {
					return ctx
				}
				return ConnContext(ctx, conn)
			}
		}
		runtime.AddCleanup(srv, func(k weak.Pointer[http.Server]) { installed.Delete(k) }, key)
	})
}

// ConnContext records the physical connection for a host-managed HTTP
// server. ServeTLS installs it automatically.
func ConnContext(ctx context.Context, conn net.Conn) context.Context {
	return context.WithValue(ctx, carrierConnKey{}, conn)
}
