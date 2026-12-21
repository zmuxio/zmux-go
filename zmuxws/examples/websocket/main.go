// Command websocket upgrades HTTP to carry a zmux session.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http/httptest"
	"strings"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/zmuxws"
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
	handler, err := zmuxws.NewHandler(listener, nil)
	check(err)
	site := httptest.NewServer(handler)
	defer site.Close()
	pipe, err := zmuxws.Dial(ctx, "ws"+strings.TrimPrefix(site.URL, "http"), nil)
	check(err)
	client, err := zmux.Start(ctx, pipe, zmux.RoleClient, nil)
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
