// Command multipath continues one transfer across two outages.
package main

import (
	"context"
	"crypto/rand"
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

	// Both ends of net.Pipe belong to this process, so the first pipe is trusted.
	key := make([]byte, 32)
	_, err := rand.Read(key)
	check(err)
	cfg := &zmux.Config{Multipath: zmux.MultipathConfig{
		SteadyAttachments: 2,
		PipeAuth:          zmux.PipeAuth{PSK: key, EndToEnd: true},
		ResumeTimeout:     30 * time.Second,
	}}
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

	first, ok := client.Pipe(0)
	if !ok {
		check(zmux.ErrPipeGone)
	}
	second, err := client.AddPipe(ctx, dial(), zmux.PipeOptions{})
	check(err)
	fmt.Println(len(client.Pipes()), "pipes")

	out, err := client.OpenBi(ctx)
	check(err)
	deadline, _ := ctx.Deadline()
	check(out.SetDeadline(deadline))
	_, err = io.WriteString(out, "before ")
	check(err)
	in, err := server.AcceptBi(ctx)
	check(err)
	check(in.SetDeadline(deadline))
	check(first.Abort())
	_, err = io.WriteString(out, "during ")
	check(err)
	// Confirm progress on the surviving pipe before taking it down.
	prefix := make([]byte, len("before during "))
	_, err = io.ReadFull(in, prefix)
	check(err)
	check(second.Abort())
	// Watch service coverage. This also detects a stall while the
	// carriers are still open and the session has yet to suspend.
	var now zmux.ConnSnapshot
	for {
		changed := client.Membership().Changed()
		client.Snapshot(&now)
		if now.Capacity.Covered&zmux.Send == 0 {
			break
		}
		select {
		case <-changed:
		case <-ctx.Done():
			check(ctx.Err())
		}
	}

	_, err = client.AddPipe(ctx, dial(), zmux.PipeOptions{})
	check(err)
	_, err = io.WriteString(out, "after")
	check(err)
	check(out.Close())
	tail, err := io.ReadAll(io.LimitReader(in, int64(len("after")+1)))
	check(err)
	result := string(prefix) + string(tail)
	if result != "before during after" {
		check(errors.New("transfer interrupted"))
	}
	fmt.Println(result)
}
