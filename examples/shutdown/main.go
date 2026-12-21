// Command shutdown drains an active request.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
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

	listener, err := zmux.NewListener(nil)
	check(err)
	defer func() { _ = listener.Close() }()
	dial := func() zmux.PipeIO {
		a, b := net.Pipe()
		go func() { check(listener.HandlePipe(ctx, zmux.NetPipe(b), zmux.PipeHint{})) }()
		return zmux.NetPipe(a)
	}
	client, err := zmux.Start(ctx, dial(), zmux.RoleClient, nil)
	check(err)
	defer func() { _ = client.Close() }()
	server, err := listener.Accept(ctx)
	check(err)
	defer func() { _ = server.Close() }()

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

	// The accepted stream can still send its reply while Shutdown waits.
	done := make(chan error, 1)
	go func() { done <- server.Shutdown(ctx, 0, "") }()
	// Wait for GOAWAY so the reply cannot race ahead of shutdown.
	for {
		event, err := client.NextEvent(ctx)
		check(err)
		if event.Kind == zmux.EventGoAwayReceived {
			break
		}
	}
	request, err := io.ReadAll(io.LimitReader(in, int64(len(message)+1)))
	check(err)
	_, err = in.Write(request)
	check(err)
	check(in.Close())

	reply, err := io.ReadAll(io.LimitReader(out, int64(len(message)+1)))
	check(err)
	check(<-done)
	if string(reply) != message {
		check(errors.New("incomplete reply"))
	}
	fmt.Println("drained", string(reply))
}
