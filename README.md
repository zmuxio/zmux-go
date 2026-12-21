# zmux for Go

[![CI](https://github.com/zmuxio/zmux-go/actions/workflows/ci.yml/badge.svg)](https://github.com/zmuxio/zmux-go/actions/workflows/ci.yml) [![Go Reference](https://pkg.go.dev/badge/github.com/zmuxio/zmux-go.svg)](https://pkg.go.dev/github.com/zmuxio/zmux-go) [![Release](https://img.shields.io/github/v/tag/zmuxio/zmux-go?filter=v*&label=release)](https://github.com/zmuxio/zmux-go/tags) [![Go version](https://img.shields.io/github/go-mod/go-version/zmuxio/zmux-go)](go.mod) [![License](https://img.shields.io/github/license/zmuxio/zmux-go)](LICENSE)

[![zmuxquic](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fproxy.golang.org%2Fgithub.com%2Fzmuxio%2Fzmux-go%2Fzmuxquic%2F%40latest&query=%24.Version&label=zmuxquic&color=blue)](https://pkg.go.dev/github.com/zmuxio/zmux-go/zmuxquic) [![zmuxh3](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fproxy.golang.org%2Fgithub.com%2Fzmuxio%2Fzmux-go%2Fzmuxh3%2F%40latest&query=%24.Version&label=zmuxh3&color=blue)](https://pkg.go.dev/github.com/zmuxio/zmux-go/zmuxh3) [![zmuxws](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fproxy.golang.org%2Fgithub.com%2Fzmuxio%2Fzmux-go%2Fzmuxws%2F%40latest&query=%24.Version&label=zmuxws&color=blue)](https://pkg.go.dev/github.com/zmuxio/zmux-go/zmuxws) [![seal](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fproxy.golang.org%2Fgithub.com%2Fzmuxio%2Fzmux-go%2Fseal%2F%40latest&query=%24.Version&label=seal&color=blue)](https://pkg.go.dev/github.com/zmuxio/zmux-go/seal)

**Run many streams over one connection and keep them alive when the network changes.**

- **Share a connection.** Give a shell, a file transfer and a log feed independent streams with their own flow control.
- **Use what you have.** Carry the same streams over TCP, TLS, WebSocket, HTTP or QUIC.
- **Keep streams alive.** Two zmux peers can share traffic across authenticated connections and carry on if one fails.
- **Pick up after an outage.** With resume enabled on both zmux peers, reconnect and authenticate before the timeout to continue the same session.
- **Send live updates.** Use datagrams alongside streams when a fresh reading matters more than a missed one.
- **Talk to QMux peers.** A plain QMux draft-02 peer sees a single connection with standard QMux streams.

[Install](#install) · [Try the TCP echo](#tcp-echo-in-two-terminals) · [Find an example](#what-can-you-build)

```mermaid
flowchart LR
    A[Shell] <--> C[Client session]
    B[File transfer] <--> C
    C <-->|TLS| S[Server session]
    C <-->|WebSocket| S
    S <--> D[Shell handler]
    S <--> E[File handler]
```

Both streams can use either connection. Your code keeps the same stream
handles when traffic moves between them.

## Install

Run these commands in a new directory.
Skip the first command if you already have a Go module.

```sh
go mod init stream-demo
go get github.com/zmuxio/zmux-go
```

## TCP echo in two terminals

You can pair this Go example with the TCP echo example in Rust, Java or Python.

Save the two files in that directory. The server handles one request
on `localhost:7070` and exits after sending the reply. Start the client within a minute.
The demo limits each direction to 1 MiB.

### Server

Save as `server.go` and run `go run server.go`. Wait for `ready`.

```go
package main

import (
	"context"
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
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	deadline, _ := ctx.Deadline()
	addr, err := net.ResolveTCPAddr("tcp", "localhost:7070")
	check(err)
	ln, err := net.ListenTCP("tcp", addr)
	check(err)
	defer ln.Close()
	check(ln.SetDeadline(deadline))
	fmt.Println("ready")
	socket, err := ln.Accept()
	check(err)
	conn, err := zmux.Start(ctx, zmux.NetPipe(socket), zmux.RoleServer, nil)
	check(err)
	defer conn.Close()
	stream, err := conn.AcceptBi(ctx)
	check(err)
	check(stream.SetDeadline(deadline))
	_, err = io.Copy(stream, io.LimitReader(stream, 1<<20))
	check(err)
	check(stream.Close())
	check(conn.Shutdown(ctx, 0, ""))
}
```

`stream.Close()` finishes the echo. `conn.Shutdown` gives the reply time
to drain before the server exits.

### Client

Save as `client.go` and run `go run client.go` in the second terminal.

```go
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/zmuxio/zmux-go"
)

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	deadline, _ := ctx.Deadline()
	pipe, err := zmux.Dial(ctx, "tcp", "localhost:7070", zmux.DialOptions{})
	check(err)
	conn, err := zmux.Start(ctx, pipe, zmux.RoleClient, nil)
	check(err)
	defer conn.Close()
	stream, err := conn.OpenBi(ctx)
	check(err)
	check(stream.SetDeadline(deadline))
	_, err = fmt.Fprintln(stream, "hello from zmux")
	check(err)
	check(stream.Close())
	_, err = io.Copy(os.Stdout, io.LimitReader(stream, 1<<20))
	check(err)
}
```

You should see `hello from zmux`. The client's `stream.Close()` finishes
only its writes, so the server sees the end of the request and the client
can still read the reply.

To try this across machines, use [TLS](examples/tls/main.go)
with a verified server identity.

## What can you build?

Each program starts both peers and exits on its own. From a fresh
checkout, create a workspace once so the adapters use the local core.

```sh
go work init . ./zmuxws ./zmuxquic
go run ./examples/multipath
go run ./zmuxws/examples/websocket
go run ./zmuxquic/examples/quic
```

| I want to… | Start here |
|---|---|
| Continue a transfer after one link fails and resume after losing both | [Multipath](examples/multipath/main.go) |
| Verify a server's identity | [TLS](examples/tls/main.go) |
| Send the latest sensor reading | [Datagrams](examples/datagrams/main.go) |
| Forward a stream to another service | [Bidirectional relay](examples/relay/main.go) |
| Upgrade an HTTP connection | [WebSocket](zmuxws/examples/websocket/main.go) |
| Use QUIC as the transport | [QUIC](zmuxquic/examples/quic/main.go) |
| Let requests finish before closing | [Graceful shutdown](examples/shutdown/main.go) |

## Advanced multipath example

Imagine a file transfer running over a direct link. Bring up a second
link before the first goes away, and the transfer can stay on the same
stream. Each connection attached to a session is called a pipe.

For two zmux peers with an authenticated end-to-end connection and a
shared random key `key` (32 bytes), configure both ends before starting the session.
Pass `cfg` to the server with `zmux.NewListener(&zmux.ListenerConfig{Config: cfg})`.

```go
cfg := &zmux.Config{
	Multipath: zmux.MultipathConfig{
		SteadyAttachments: 2,
		PipeAuth:          zmux.PipeAuth{PSK: key, EndToEnd: true},
		ResumeTimeout:     30 * time.Second,
	},
}
```

On the client, pass `cfg` to `zmux.Start`. Given another
`net.Conn` named `second` to the same listener, attach it to the session.

```go
if _, err := conn.AddPipe(ctx, zmux.NetPipe(second), zmux.PipeOptions{}); err != nil {
	return err
}
```

Set `EndToEnd` only when you have verified the peer on the first connection.

If both connections go away, the session can wait up to 30 seconds
in this example. Dial a replacement and call `AddPipe` within that
window to resume. [See how the two peers attach a pipe](examples/multipath/main.go).

## When to use zmux

Reach for zmux when several jobs share a connection or a long-running
stream needs to survive a change of network. Either peer can start new
work without waiting for the other to finish.

## When a socket is enough

For one continuous byte stream over a stable link, a plain `net.Conn`
keeps things simple. Streams sharing a single TCP connection also share
its delays during packet loss.
