package zmux_test

import (
	"crypto/tls"
	"testing"

	"github.com/zmuxio/zmux-go/internal/testinput"
)

func TestTLSListenerInput(t *testing.T) {
	s := testinput.New(t)
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Sessions.ServeTLS(t.Context(), s, s.TLS) }()
	defer func() { _ = s.Close(); <-done }()
	c, err := tls.Dial("tcp", s.Addr().String(), s.Client)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = c.Close() }()
	s.Check(t, func(b []byte) error { _, err := c.Write(append([]byte{byte(len(b))}, b...)); return err })
}
