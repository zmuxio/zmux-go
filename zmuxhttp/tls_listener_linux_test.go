package zmuxhttp

import (
	"crypto/tls"
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/zmuxio/zmux-go/internal/testinput"
)

func TestHTTPListenerInput(t *testing.T) {
	s := testinput.New(t)
	h, err := NewHandler(s.Sessions, nil)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: h, TLSConfig: s.TLS}
	done := make(chan struct{})
	go func() { defer close(done); _ = ServeTLS(srv, s, "", "") }()
	defer func() { _ = srv.Close(); <-done }()
	c, err := tls.Dial("tcp", s.Addr().String(), s.Client)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	if _, err := io.WriteString(c, "POST / HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	s.Check(t, func(b []byte) error {
		_, err := fmt.Fprintf(c, "%x\r\n%c%s\r\n", len(b)+1, len(b), b)
		return err
	})
}
