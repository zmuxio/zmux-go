package zmuxws

import (
	"net/http"
	"testing"

	"github.com/zmuxio/zmux-go/internal/testinput"
	"github.com/zmuxio/zmux-go/zmuxhttp"
)

func TestWSSListenerInput(t *testing.T) {
	s := testinput.New(t)
	h, err := NewHandler(s.Sessions, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h, TLSConfig: s.TLS}
	done := make(chan struct{})
	go func() { defer close(done); _ = zmuxhttp.ServeTLS(srv, s, "", "") }()
	defer func() { _ = srv.Close(); <-done }()
	p, err := Dial(t.Context(), "wss://"+s.Addr().String()+"/zmux", &DialOptions{TLSConfig: s.Client})
	if err != nil {
		t.Fatal(err)
	}
	peer := p.W.(*carrier)
	defer peer.Abort(nil)
	s.Check(t, peer.WriteMessage)
}
