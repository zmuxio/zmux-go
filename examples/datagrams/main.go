// Command datagrams sends a live reading without a stream.
package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"time"

	"github.com/zmuxio/zmux-go"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cfg := &zmux.Config{EnableDatagrams: true}
	listener, err := zmux.NewListener(&zmux.ListenerConfig{Config: cfg})
	check(err)
	defer func() { _ = listener.Close() }()
	dial := func() zmux.PipeIO {
		a, b := net.Pipe()
		go func() { check(listener.HandlePipe(ctx, zmux.NetPipe(b), zmux.PipeHint{})) }()
		return zmux.NetPipe(a)
	}
	client, err := zmux.Start(ctx, dial(), zmux.RoleClient, cfg)
	check(err)
	defer func() { _ = client.Close() }()
	server, err := listener.Accept(ctx)
	check(err)
	defer func() { _ = server.Close() }()

	// Queue admission does not guarantee delivery. A later sample can replace this one.
	check(client.TrySendDatagram([]byte("temperature=21"), zmux.DatagramSendOptions{}))
	sample, err := server.ReceiveDatagram(ctx)
	check(err)
	if string(sample) != "temperature=21" {
		check(errors.New("unexpected sample"))
	}
	fmt.Println(string(sample))
}
