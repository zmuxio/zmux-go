// Command relay forwards a request and reply between sessions.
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
	"github.com/zmuxio/zmux-go/helpers"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	client, front := pair(ctx)
	defer func() { _ = client.Close(); _ = front.Close() }()
	back, server := pair(ctx)
	defer func() { _ = back.Close(); _ = server.Close() }()

	const message = "hello"
	out, err := client.OpenBi(ctx)
	check(err)
	deadline, _ := ctx.Deadline()
	check(out.SetDeadline(deadline))
	_, err = io.WriteString(out, message)
	check(err)
	check(out.Close())

	incoming, err := front.AcceptBi(ctx)
	check(err)
	outgoing, err := back.OpenBi(ctx)
	check(err)
	// Splice forwards each FIN independently so the service can still reply.
	done := make(chan error, 1)
	go func() {
		_, err := helpers.Splice(ctx, incoming, outgoing, nil)
		done <- err
	}()

	in, err := server.AcceptBi(ctx)
	check(err)
	check(in.SetDeadline(deadline))
	request, err := io.ReadAll(io.LimitReader(in, int64(len(message)+1)))
	check(err)
	_, err = fmt.Fprintf(in, "service: %s", request)
	check(err)
	check(in.Close())

	reply, err := io.ReadAll(io.LimitReader(out, int64(len("service: hello")+1)))
	check(err)
	check(<-done)
	if string(reply) != "service: hello" {
		check(errors.New("unexpected reply"))
	}
	fmt.Println(string(reply))
}

func pair(ctx context.Context) (*zmux.Conn, *zmux.Conn) {
	accepted := make(chan *zmux.Conn, 1)
	dial := func() zmux.PipeIO {
		a, b := net.Pipe()
		go func() {
			server, err := zmux.Start(ctx, zmux.NetPipe(b), zmux.RoleServer, nil)
			check(err)
			accepted <- server
		}()
		return zmux.NetPipe(a)
	}
	client, err := zmux.Start(ctx, dial(), zmux.RoleClient, nil)
	check(err)
	return client, <-accepted
}
