package zmux_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"sync"
	"time"

	"github.com/zmuxio/zmux-go"
)

// echo answers every stream of conn with what it read, until conn ends.
func echo(ctx context.Context, conn *zmux.Conn) {
	for {
		st, err := conn.AcceptBi(ctx)
		if err != nil {
			return
		}
		go func() {
			_, _ = io.Copy(st, st)
			_ = st.Close()
		}()
	}
}

// roundTrip opens a stream, sends msg, finishes the stream and returns the
// answer.
func roundTrip(ctx context.Context, conn *zmux.Conn, msg string) (string, error) {
	st, err := conn.OpenBi(ctx)
	if err != nil {
		return "", err
	}
	if _, err := st.Write([]byte(msg)); err != nil {
		return "", err
	}
	if err := st.Close(); err != nil {
		return "", err
	}
	b, err := io.ReadAll(st)
	return string(b), err
}

// ExampleStream_SetPreamble opens a stream with a preamble that names its
// purpose and a priority, both sent with its first frame.
func ExampleStream_SetPreamble() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client, server, err := sessions(ctx, nil)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer closeBoth(client, server)

	st, err := client.OpenBi(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	// Settings that travel with the first frame come before the first
	// Write.
	if err := st.SetPreamble([]byte("route=/chat")); err != nil {
		fmt.Println(err)
		return
	}
	st.SetPriority(zmux.UrgencyHighest, false) // local scheduling
	if err := st.SetPeerPriority(zmux.UrgencyHighest, false); err != nil {
		fmt.Println(err) // the peer's scheduling of its answers
		return
	}
	if _, err := st.Write([]byte("hi")); err != nil {
		fmt.Println(err)
		return
	}

	peer, err := server.AcceptBi(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	peer.Stop(0)
	fmt.Printf("%s\n", peer.Preamble())
	// Output: route=/chat
}

// wsConn is the message interface that WebSocket libraries offer, in the
// common shape: whole messages with a message type.
type wsConn interface {
	ReadMessage() (messageType int, p []byte, err error)
	WriteMessage(messageType int, data []byte) error
	Close() error
}

const wsBinary = 2 // the binary message type of RFC 6455

// wsPipe adapts a WebSocket connection to a PipeIO with FramingRecords:
// one zmux record per binary message.
func wsPipe(c wsConn) zmux.PipeIO {
	a := &wsAdapter{c: c}
	return zmux.PipeIO{R: a, W: a, Framing: zmux.FramingRecords}
}

type wsAdapter struct{ c wsConn }

// ReadMessage returns the next binary message of at most limit bytes. A
// library with a read limit (SetReadLimit) should be given it instead, so
// that a longer message is never read whole.
func (a *wsAdapter) ReadMessage(limit int) (zmux.ReceivedMessage, error) {
	for {
		t, p, err := a.c.ReadMessage()
		if err == nil && len(p) > limit {
			return zmux.ReceivedMessage{}, zmux.ErrMessageTooLarge
		}
		if err != nil {
			return zmux.ReceivedMessage{}, err
		}
		if t == wsBinary {
			return zmux.OwnMessage(p), nil
		}
	}
}
func (a *wsAdapter) WriteMessage(p []byte) error { return a.c.WriteMessage(wsBinary, p) }
func (a *wsAdapter) Read([]byte) (int, error)    { return 0, errors.New("message carrier") }
func (a *wsAdapter) Write([]byte) (int, error)   { return 0, errors.New("message carrier") }
func (a *wsAdapter) Close() error                { return a.c.Close() }

// memWebSocket is an in-memory stand-in for a WebSocket connection.
type memWebSocket struct {
	in, out chan []byte
	done    chan struct{} // closed when either side closes
	once    *sync.Once
}

func memWebSocketPair() (*memWebSocket, *memWebSocket) {
	ab, ba := make(chan []byte, 16), make(chan []byte, 16)
	done, once := make(chan struct{}), &sync.Once{}
	return &memWebSocket{in: ba, out: ab, done: done, once: once},
		&memWebSocket{in: ab, out: ba, done: done, once: once}
}

func (m *memWebSocket) ReadMessage() (int, []byte, error) {
	select {
	case p := <-m.in:
		return wsBinary, p, nil
	case <-m.done:
		return 0, nil, net.ErrClosed
	}
}

func (m *memWebSocket) WriteMessage(_ int, p []byte) error {
	select {
	case m.out <- bytes.Clone(p):
		return nil
	case <-m.done:
		return net.ErrClosed
	}
}

func (m *memWebSocket) Close() error {
	m.once.Do(func() { close(m.done) })
	return nil
}

// testTLSConfigs returns TLS configurations with a fresh self-signed
// certificate for 127.0.0.1.
func testTLSConfigs() (server, client *tls.Config, err error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, nil, err
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	server = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}},
		MinVersion: tls.VersionTLS13}
	client = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
	return server, client, nil
}
