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

## Configure outgoing sockets

On Linux, select an available TCP controller before connect. Pass the same
dialer to `DialTLS`, `zmuxws.DialOptions.Dialer` or, for HTTP, use its
`DialContext` on an `http.Transport`. Use the context deadline for the whole
operation, including TLS. The dialer's timeout covers network establishment.

```go
d := &net.Dialer{Control: func(_, _ string, raw syscall.RawConn) error {
    var optionErr error
    if err := raw.Control(func(fd uintptr) {
        optionErr = syscall.SetsockoptString(int(fd), syscall.IPPROTO_TCP,
            syscall.TCP_CONGESTION, "bbr")
    }); err != nil {
        return err
    }
    return optionErr
}}
pipe, err := zmux.Dial(ctx, "tcp", addr, zmux.DialOptions{Dialer: d})
```

For QUIC, pass `&quic.Config{CongestionControl: quic.CongestionControlNewReno}`
to `zmuxquic.Connect` or `zmuxh3.HTTPClient`. The current quic-go has no BBR.
Use a separate dialer for UDP. QUIC uses `Resolver`, `LocalAddr`
(`*net.UDPAddr`) and `ControlContext` or `Control` before bind with the remote
address. `Timeout` and `Deadline` bound resolution and all handshake attempts
together. Other dialer fields do not apply.
With a fixed local port, addresses of the same family are tried in turn.
A custom WebTransport `DialAddr` owns its own socket setup.

A control error closes that socket. Other addresses can still win.
Use `errors.Is` or `errors.As` on a reported failure.

Settings apply once per new socket, including retries and races. Reusing
a connection keeps its settings. Congestion control affects only local sends.
For downloads, configure the server's TCP listener, for example
`lc := net.ListenConfig{Control: d.Control}` followed by
`ln, err := lc.Listen(ctx, "tcp", addr)`, or set the server's QUIC config.
At a shared bottleneck the choice can also affect other traffic.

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
stream.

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

When a pipe stalls, zmux probes its idle siblings. An ACTIVE sibling
covers sending only after an acknowledgement reaches a record sent
strictly after the stall began. A delayed ACK for older traffic is insufficient.
As soon as coverage is lost, the session controller can start dialing. If you manage pipes yourself, read
the channel `conn.Membership().Changed()`, then take a `conn.Snapshot` and use
its `Capacity` as `v`. Do both again whenever the channel closes. `v.Required &^ v.Covered` gives the missing
directions. In particular, `v.Covered & zmux.Send == 0` means no confirmed
pipe covers sending, even if its receive half is still open. You can also
refresh on `EventPipeSuspect`, `EventPipeHealthChanged` or a terminal event.
Keep one repair in flight per missing direction and recheck coverage before
`AddPipe`. A recovered pipe can restore service while a dial is in flight.

With a free slot, `AddPipe` only adds a pipe. Without one it names a
failed or suspect pipe to replace, or waits until there is one. If a full
peer refuses a pipe that would restore a missing direction, the next
`AddPipe` also names one. Repairs by the session controller do not use
`JoinHeadroom` while a pipe can be replaced. A full acceptor reclaims a
failed slot first. It can give up a live pipe only if the same joiner
named it. Even with zero `JoinHeadroom`, a bidirectional join can replace
the only stalled pipe while its peer still sees a healthy connection.
After a limit reduction, a one-for-one replacement can still proceed. An
older peer can ignore the item.

To allow more pipes in a running session, raise `SteadyAttachments` on the
accepting end first, then on the joining end:

```go
m := conn.Membership()
p := m.SessionPolicy()
p.Revision++
p.Limits.SteadyAttachments = 32
if err := m.SetSessionPolicy(p); err != nil {
	return err
}
```

Start a session with `SteadyAttachments` of at least 2 on both ends if it may
need more pipes later: this is what makes it offer multipath. Raising the
limit makes room, and the application then dials and calls `AddPipe` for each
new pipe. If you set `LocalCarriers` yourself, raise it together with
`SteadyAttachments`; left at zero, it follows the limit.

Each end enforces its own limit, `SteadyAttachments` plus `JoinHeadroom`,
and does not announce it. A join refused before the peer raised its limit is
followed by a wait of up to 60 seconds. `Capacity().PeerRetryAt` tells when
the next one may start. Lowering a limit closes no pipe.

Both endpoints keep the old pipe through activation, including
`BeforeActive`. The new pipe can carry data immediately. It shares one
slot with the old pipe until this endpoint sees an advancing ACK for
the new pipe, or a valid record on a receive-only pipe. Each endpoint
then retires its own target. A failed attempt before that evidence
releases the claim and leaves the old pipe usable.

A late ACK can make a downloading pipe suspect. Continued input on the
same pipe prevents stall failure. A join can replace the pipe once input
pauses for the suspicion time, or once the stall reaches the failure time
with no other pipe covering sending. Completely silent pipes go first.
If the ACKs prove to be only late, zmux waits at least twice that delay
before it moves the download again. This applies across lanes and to both
halves of `PairedPipe`. Input on another pipe ID cannot keep a send-only
pipe alive.
Carrier errors and unexpected ends still take effect immediately.

Suspect pipes keep probing. With no alternative, the default failure
threshold is at least half the negotiated idle timeout (15 seconds if idle
timeout is disabled). After the first confirmed progress on another path,
the remaining suspect pipes get time for a carrier retry. The original
stall start bounds this allowance even if alternatives come and go.

Suspicion leaves the idle timer running. A lost keep-alive can be retried
once on another working pipe. With resume and default stall deadlines,
idle expiry without send coverage starts the resume window. Losing the
last serving pipe in either direction also starts that window, up to
30 seconds here. Dial and call `AddPipe` before it expires.

`Pipe.Done()` closes when the pipe has failed or closed and its carrier
work has finished. `Pipe.Wait()` returns the cause, or nil after graceful
drain. The session can still report the attachment until protocol retirement.
Use coverage to start repairs and `Done` to release carrier resources.
[See how the two peers attach a pipe](examples/multipath/main.go).

## See how a session is doing

Each connection that carries a session is called a pipe. A value that has
not been measured is missing, not zero.

Print the state in one line per pipe:

```go
var now zmux.ConnSnapshot
conn.Snapshot(&now)
fmt.Println(now.Session)
for _, pipe := range now.Pipes {
	fmt.Println(pipe)
}
```

Amounts change from moment to moment, so look a few times in a row.

| What you see | What it means |
|---|---|
| The session's `BytesUnsent` is 0 | Your application has no stream data waiting |
| `BytesBlockedByStreamWindows` or `BytesBlockedBySessionWindow` above 0 | That data waits for the peer's application to read |
| A stream's `BytesUnsent` above its `WindowRemaining` | This stream is the one waiting for the peer |
| `BytesBlockedByStreamLimit` above 0 | The peer allows no more streams for now |
| `BytesUnsent` above the sum of the three | The rest may be sent and waits for a pipe |
| At the same time a low `Capacity`, a high `QueueDelay`, or `RTT.Smoothed` well above `RTT.Base` | The connection cannot keep up |
| `BytesUnread` stays close to `Window` | Your application reads too slowly |

Tell zmux when the system reports a network change:

```go
// changed receives a value from your platform's network monitor.
for range changed {
	conn.NetworkChanged()
}
```

A session controller that was waiting to dial again then dials at once.

If only one of several networks changed, tell only the pipe that uses it:

```go
pipe.NetworkChanged()
```

Wait for new measurements and read them:

```go
for {
	event, err := conn.NextEvent(ctx)
	if err != nil {
		return err
	}
	if event.Kind != zmux.EventPipeQualityChanged {
		continue
	}
	if pipe, ok := conn.Pipe(event.PipeID); ok {
		stats := pipe.Stats()
		if rtt, ok := stats.RTT.Smoothed.Get(); ok {
			fmt.Println("round trip", rtt, "sending", stats.Send.Throughput)
		}
	}
}
```

Nothing tells you that a value expired, so a display also reads from time to
time.

Work out the speed over any time from two looks:

```go
before := pipe.Stats()
time.Sleep(10 * time.Second)
after := pipe.Stats()
if seconds := after.At.Sub(before.At).Seconds(); seconds > 0 && after.Generation == before.Generation {
	fmt.Println(float64(after.Send.BytesSent-before.Send.BytesSent)/seconds, "bytes per second")
}
```

Find the pipe with the shortest round trip, idle ones included:

```go
var best *zmux.Pipe
var least time.Duration
for _, pipe := range conn.Pipes() {
	stats := pipe.Stats()
	if stats.Send.State == zmux.OutboundNone {
		continue // only receives: it has no round trip
	}
	rtt, ok := stats.RTT.Smoothed.Get()
	if !ok {
		// Measure it now. Data goes on meanwhile.
		var err error
		if rtt, err = pipe.Ping(ctx); err != nil {
			log.Printf("pipe %d: %v", pipe.ID(), err)
			continue
		}
	}
	if best == nil || rtt < least {
		best, least = pipe, rtt
	}
}
```

Work out the packet loss between two looks at the same entry of
`ConnSnapshot.Carriers`:

```go
func lossBetween(before, after zmux.CarrierSample) (rate float64, ok bool) {
	first, ok := before.Counters.Get()
	last, known := after.Counters.Get()
	if !ok || !known || before.CarrierID != after.CarrierID || before.Restarts != after.Restarts {
		return 0, false // counting began anew: go on from after
	}
	sent := last.Sent - first.Sent
	if sent == 0 {
		return 0, false
	}
	// QUIC takes back a loss when the packet arrives after all.
	return float64(max(last.Lost, first.Lost)-first.Lost) / float64(sent), true
}
```

## When to use zmux

Reach for zmux when several jobs share a connection or a long-running
stream needs to survive a change of network. Either peer can start new
work without waiting for the other to finish.

## When a socket is enough

For one continuous byte stream over a stable link, a plain `net.Conn`
keeps things simple. Streams sharing a single TCP connection also share
its delays during packet loss.
