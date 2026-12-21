// Command quic carries a stream over QUIC.
package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/zmuxquic"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)

	listener, err := zmux.NewListener(nil)
	check(err)
	defer func() { _ = listener.Close() }()

	serverTLS, clientTLS := identity()
	ln, err := quic.ListenAddr("localhost:0", serverTLS, nil)
	check(err)
	defer func() { _ = ln.Close() }()
	served := make(chan error, 1)
	go func() { served <- zmuxquic.Serve(ctx, listener, ln) }()
	defer func() {
		cancel()
		if err := <-served; !errors.Is(err, context.Canceled) {
			check(err)
		}
	}()

	client, err := zmuxquic.Connect(ctx, ln.Addr().String(), clientTLS, nil, zmux.DialOptions{}, nil)
	check(err)
	defer func() { _ = client.Close() }()
	server, err := listener.Accept(ctx)
	check(err)

	const message = "hello"
	out, err := client.OpenBi(ctx)
	check(err)
	deadline, _ := ctx.Deadline()
	check(out.SetDeadline(deadline))
	_, err = io.WriteString(out, message)
	check(err)
	check(out.Close())

	in, err := server.AcceptBi(ctx)
	check(err)
	check(in.SetDeadline(deadline))
	_, err = io.CopyN(in, in, int64(len(message)))
	check(err)
	check(in.Close())

	reply, err := io.ReadAll(io.LimitReader(out, int64(len(message)+1)))
	check(err)
	if string(reply) != message {
		check(errors.New("unexpected reply"))
	}
	fmt.Println(string(reply))
}

func identity() (*tls.Config, *tls.Config) {
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	check(err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour),
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	check(err)
	leaf, err := x509.ParseCertificate(der)
	check(err)
	// Trust only this run's certificate and still verify its DNS name.
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	server := &tls.Config{MinVersion: tls.VersionTLS13, NextProtos: zmux.NextProtos(""), Certificates: []tls.Certificate{cert}}
	client := &tls.Config{MinVersion: tls.VersionTLS13, NextProtos: zmux.NextProtos(""), RootCAs: roots, ServerName: "localhost"}
	return server, client
}
