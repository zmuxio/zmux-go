# zmux-go

[![CI](https://github.com/zmuxio/zmux-go/actions/workflows/ci.yml/badge.svg)](https://github.com/zmuxio/zmux-go/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/zmuxio/zmux-go.svg)](https://pkg.go.dev/github.com/zmuxio/zmux-go)
[![Release](https://img.shields.io/github/v/tag/zmuxio/zmux-go?filter=v*&label=release)](https://github.com/zmuxio/zmux-go/tags)
[![Go version](https://img.shields.io/github/go-mod/go-version/zmuxio/zmux-go)](go.mod)
[![License](https://img.shields.io/github/license/zmuxio/zmux-go)](LICENSE)

[![zmuxquic](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fproxy.golang.org%2Fgithub.com%2Fzmuxio%2Fzmux-go%2Fzmuxquic%2F%40latest&query=%24.Version&label=zmuxquic&color=blue)](https://pkg.go.dev/github.com/zmuxio/zmux-go/zmuxquic)
[![zmuxh3](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fproxy.golang.org%2Fgithub.com%2Fzmuxio%2Fzmux-go%2Fzmuxh3%2F%40latest&query=%24.Version&label=zmuxh3&color=blue)](https://pkg.go.dev/github.com/zmuxio/zmux-go/zmuxh3)
[![zmuxws](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fproxy.golang.org%2Fgithub.com%2Fzmuxio%2Fzmux-go%2Fzmuxws%2F%40latest&query=%24.Version&label=zmuxws&color=blue)](https://pkg.go.dev/github.com/zmuxio/zmux-go/zmuxws)
[![seal](https://img.shields.io/badge/dynamic/json?url=https%3A%2F%2Fproxy.golang.org%2Fgithub.com%2Fzmuxio%2Fzmux-go%2Fseal%2F%40latest&query=%24.Version&label=seal&color=blue)](https://pkg.go.dev/github.com/zmuxio/zmux-go/seal)

Go implementation of zmux: multiplexed, flow-controlled streams and
datagrams over one or many reliable byte pipes.

zmux is wire-compatible with QMux (draft-ietf-quic-qmux-02): QUIC version 1
frames in size-prefixed records over TCP, TLS, WebSocket or any other
reliable carrier. With a plain QMux peer a session is a plain single-pipe
QMux session. Between zmux endpoints, transport parameters negotiate
multipath (many pipes, per-frame spreading, failover with reinjection),
lanes over multi-stream carriers, 0-RTT, resumption after every pipe is
lost, and the base extensions: roles, GOAWAY, stream preambles, priorities
and datagram flows.

## Modules

| Module | Purpose |
| --- | --- |
| `github.com/zmuxio/zmux-go` | core protocol, TCP/TLS carriers, any message carrier; packages `zmuxhttp` (HTTP carriers), `admit` (admission helpers such as `PrefixAuth`) and `carrier` (utilities for carrier adapters) |
| `github.com/zmuxio/zmux-go/zmuxquic` | QUIC carriers |
| `github.com/zmuxio/zmux-go/zmuxh3` | HTTP/3 and WebTransport carriers |
| `github.com/zmuxio/zmux-go/zmuxws` | WebSocket carriers |
| `github.com/zmuxio/zmux-go/seal` | secure carrier: end-to-end handshake and record protection (experimental) |

## Client

```go
conn, err := zmux.Dial(ctx, "tcp", "example.com:4433", nil)
// or zmux.DialTLS(ctx, "tcp", "example.com:4433", tlsConf, nil)
if err != nil {
	return err
}
defer func() { _ = conn.Close() }()

st, err := conn.OpenStreamSync(ctx)
if err != nil {
	return err
}
if _, err := st.Write([]byte("hello")); err != nil {
	return err
}
if err := st.Close(); err != nil { // FIN: the write side is done
	return err
}
reply, err := io.ReadAll(st)
```

`Client` starts a session on a `net.Conn` you already have. A connection or
`PipeIO` handed to `Client`, `Server`, `Start`, `AddPipe` or `HandlePipe`
belongs to zmux from then on, whether the call succeeds or fails: zmux
closes it, the caller never does. The `ctx` of `Dial`, `Client` and `Start`
bounds establishment only. `conn.Context()` is the session's own.
`zmux.StreamConn` turns a stream into a `net.Conn`.

With `Config.ReturnBeforeEstablished`, opening a stream is provisional.
On all three stream types, `id, err := st.StreamID()` returns
`zmux.ErrNotEstablished` until the parameter exchange commits. ID zero is
valid. A provisional stream still waiting for peer credit returns
`*zmux.StreamLimitReachedError` after establishment. Pinning an ID or
sending the first frame counts the stream once in `StreamsOpenedLocal`.
Cancelling before either event costs no ID.

## Server

A `Listener` accepts sessions, and the pipes that later join them, from
any `net.Listener`:

```go
ln, err := net.Listen("tcp", ":4433")
if err != nil {
	return err
}
l, err := zmux.NewListener(&zmux.ListenerConfig{Config: cfg})
if err != nil {
	return err // the whole configuration is checked here
}
defer func() { _ = l.Close() }()
go func() { _ = l.Serve(ctx, ln) }() // for TLS: l.Serve(ctx, tls.NewListener(ln, tlsConf))

for {
	conn, err := l.Accept(ctx)
	if err != nil {
		return err
	}
	go func() {
		for {
			st, err := conn.AcceptStream(ctx)
			if err != nil {
				return
			}
			go func() {
				_, _ = io.Copy(st, st) // echo
				_ = st.Close()
			}()
		}
	}()
}
```

For callback-based reception, register `conn.HandleStreams(f, maxConcurrent)`
or `conn.HandleUniStreams(f, maxConcurrent)` once per direction. Each callback
owns its stream and may retain it after returning. When all callback slots are
busy, further streams stay in the accept queue. Registering a uni handler
activates staged uni credit. A panic cancels the stream with `StreamCancelled`.
Blocked and subsequent accepts for that direction return `ErrHandlerRegistered`.

`Listener.HandlePipe` takes ownership of the carrier on entry, including on
error. A nil result means a bootstrap entered the backlog, a join was confirmed,
a lane was attached, or a synchronous `Fallback` returned normally. A panic
in the callback is returned as a setup error. If the panic value was an error,
`errors.Is` can match its cause. The caller context bounds admission and setup through handoff.
Cancellation after backlog publication or after the fallback callback returns
preserves that result, even while `HandlePipe` is still returning the slot or closing the carrier.
The session owns the carrier from handoff and attempts to flush CONNECTION_CLOSE
within its shutdown bound, including after a failed handshake or policy refusal.
Use `Pipe.Abort()` to end a known pipe, or `Conn.Close()` to close its session.
A local abort matches both `ErrPipeAborted` and `ErrPipeGone` with `errors.Is`.
`Pipe.Done()` and `Conn.Done()` report the public pipe and session lifetimes.
An adapter using `Arrival.Take` can wait for the carrier's physical cleanup,
including lane workers and a pending graceful-close abort. A refused bootstrap
keeps its pending slot through that cleanup. A stalled carrier keeps its slot
while a bounded worker serves it, and `HandlePipe` returns at the verdict.
Cancelling the context of `Serve` stops accepting connections and cancels
pending setups. Each carrier goroutine exits at handoff and established pipes
continue under their sessions.

`l.Drain(reason)` refuses new bootstrap sessions after their handshake, including
paired bootstraps. The dialing side can match `errors.Is(err, zmux.ErrConnectionRefused)`
and read `ErrorMessage` with `errors.As` into a `*zmux.SessionError`. Depending
on when the peer's close arrives, the error is returned by establishment or
by `Conn.Wait`. Joins, lanes and resumptions continue. A later Drain replaces
the reason and `l.Undrain()` reopens admission. A bootstrap keeps the decision
it saw at classification. `l.Shutdown(ctx, code, reason)` starts an irreversible
drain. Accepted sessions receive the supplied code and reason. Sessions
still negotiating at the cutoff and sessions waiting in the accept backlog
close with code zero. New bootstraps during the drain receive the protocol
refusal. The final Close cancels outstanding setup. `l.Close()` immediately stops setup while accepted sessions continue.
Close every listener you made to stop its watcher.
`zmux.Server` serves a single connection without multipath or resume, and
rejects `SessionPolicy.Limits.SteadyAttachments` above 1 and `ResumeTimeout` with `ErrInvalidConfig`.

`Config.JoinReport(conn, report)` reports each authorized inbound
join and each outbound join with a carrier. `report.Err == nil` means confirmed attachment.
`ReturnOnReply` permits the
outbound call to return before confirmation. The pipe retains its absolute
confirmation deadline even without a hook. Expiry terminates a pending pipe.
A failed decision aborts the locally joined carrier. Later peer acknowledgements
cannot change that result or set `PipeStats.PeerAttached`. A confirmation
or failure is final for both the hook and `WaitAttached`.
For a successful join, `NextEvent` and `HandleEvents` deliver that pipe's
events after `JoinReport` returns. The tracer is an independent per-event
observation channel. It can drop events and deliver them before the hook
returns. The hook can close and wait for its session. To drain the application
event queue to completion, return from the hook first or let a separate
consumer do it. A bounded `NextEvent` inside the hook can time out while
the queue holds that hook's keys. Use `errors.Is` for
`ErrJoinTimeout`, `ErrJoinRefused`, `ErrJoinEvicted`, context errors and
listener closure. A carrier that fails before a local pipe ID is allocated
reports `UnassignedPipeID`.

In `Config` and the other configuration structs, the zero value of a field
selects its stated default, and a negative value turns the setting off, or
makes a limit unlimited, where the field has such a setting; other negative
values are invalid. A feature that is on by default has a `Switch` field
(`SwitchOff` turns it off). A value out of range is `ErrInvalidConfig`,
never corrected. `JoinTimeout` (10 s) bounds every join and cannot be
switched off; `HandshakeTimeout` bounds the establishment of an outgoing
session only. Inbound setup is timed by the listener alone:
`ListenerConfig.MaxPending` (1024 by default) bounds the carriers a
listener holds during setup and refusal cleanup. The listener's bounds
(`ListenerLimits`: the pending, join and suspension counts, the inbound
`HandshakeTimeout`, the
`FirstRecordTimeout`, the `PendingJoinTimeout` of a join to a session
not yet published, which that join keeps even when the session is
published while it waits, the memory budget and the source prefixes) change
while it runs:

```go
lim := l.Limits()
lim.MaxPending = 4096
if err := l.SetLimits(lim); err != nil { // invalid: nothing changes
	return err
}
```

New carriers and the next decisions use them at once. A carrier keeps the
timeouts it arrived under, and the source it was counted under until it
leaves, whatever the source prefixes become.

Two callbacks choose a session's configuration per carrier. The protocol
has the listener send its transport parameters as early as it can: on a
shared bidirectional carrier before the first record says what the
carrier is, and in seal's message 2. `ListenerConfig.OfferConfig` picks
the `Config` of those parameters at that point, from what is known then
(`OfferRequest`: the source, the outer TLS's SNI, ALPN and certificate,
the admission's value, and for seal the Hello's Handle and Profile); it
never delays or skips the send. `ListenerConfig.SessionConfig` runs once
Establish or the first record identifies a new session, with the same
`CarrierIdentity` plus who authenticated (`Admitted`, such as a
`*seal.Peer`) and a copy of what was offered (`Offered`). Parameters
sent bind the session: offer conservatively, then raise stream limits
and receive grants for the authenticated peer; the other advertised
settings stay as offered.

```go
lc := &zmux.ListenerConfig{
	Config: base,
	OfferConfig: func(_ context.Context, r *zmux.OfferRequest) *zmux.Config {
		if r.Info.TLS != nil && r.Info.TLS.ServerName == "bulk.example" {
			return bulk // before the client is authenticated
		}
		return nil // base
	},
	SessionConfig: func(_ context.Context, r *zmux.SessionRequest) (*zmux.Config, error) {
		cfg := r.Offered // a copy; nil when nothing was offered
		if cfg == nil {
			cfg = base.Clone()
		}
		if trusted(r.Admitted) {
			cfg.MaxIncomingStreams *= 4 // grants may only grow
		}
		return cfg, nil
	},
}
```

The listener's `Config` and the selected ones leave `HandshakeTimeout`
zero (`ErrInvalidConfig` otherwise); the selected `JoinTimeout`,
shaping, PSK and windows are the session's. An `OfferConfig` result the
listener cannot use refuses the carrier before it writes anything.
Before sending standalone parameters the listener checks the carrier and
reserves the advertised receive grants. Its shaping factory can add
padding and delay under the local limits and the implicit Lightweight
budget. The selected session or joining attachment accounts for the
actual write. Joins and lanes call `OfferConfig` like any shared carrier
but skip session selection.
`Config.Logger` (a `*slog.Logger`) receives the
warnings an application would otherwise not see.

## Closing

`Conn.CloseWithError(code, reason)` closes the session gracefully with an
application error code and reason, which the peer sees as
`*zmux.ApplicationError`; `Conn.Close` is `CloseWithError(0, "")`. It first
sends what the streams have written, as far as flow control and the
carriers allow, then hands CONNECTION_CLOSE to every usable carrier (written
to it; for a socket, taken into the kernel's send buffer). It returns at the
latest 1 s after the call, flushing included, so a process may exit as soon
as it returns; what was not handed over by then is discarded. Open streams
are not waited for; they fail with the session's error. A session is not
closed by the garbage collector: like a `net.Conn` it must be closed, also
when its streams are done.
`Conn.Abort(code, reason)` ends the session at once with an application
error and discards unsent data. The first close or abort decides the code
and reason; an abort while a close is still flushing ends the flush at once.

`Wait` waits for the session's whole end: until the peer has read
CONNECTION_CLOSE and ended its side of every carrier, or the linger timeout
has expired. `Done` is its selectable form, so "delivered or given up after
d" is a `select`:

```go
_ = conn.CloseWithError(0x2a, "replaced")
select {
case <-conn.Done(): // the peer read the close (or the linger ended)
case <-time.After(5 * time.Second):
}
```

To let the peer read everything first, including what the open streams
still write:

```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
err := conn.Shutdown(ctx, 0, "")
```

## Errors

```go
_, err := st.Read(buf)
var app *zmux.ApplicationError
switch {
case zmux.IsRetryable(err):
	// the peer did not process the stream: send it again
case errors.Is(err, zmux.ErrIdleTimeout):
	// the session timed out
case errors.Is(err, zmux.ErrResumeTimeout), errors.Is(err, zmux.ErrPipesLost):
	// every pipe was lost (and not resumed in time); errors.Unwrap(err)
	// is the error of the last pipe lost
	log.Println("paths down:", errors.Unwrap(err))
case errors.As(err, &app) && app.Remote:
	// the peer closed the session with app.ErrorCode
case errors.Is(err, net.ErrClosed):
	// the session ended for another reason
}
```

Every session end matches `net.ErrClosed`, the timeouts of a session
(`ErrIdleTimeout`, `ErrHandshakeTimeout`, `ErrResumeTimeout`) included; none
of them is `os.ErrDeadlineExceeded` or has a `Timeout` method, which only a
call's own deadline or context has. `ErrStreamClosed` (an operation on a
direction this endpoint closed) matches `net.ErrClosed` too. `ErrResumeFailed`
is a rejoin the peer refused. `ErrInvalidConfig` is a configuration error, reported before
any byte is written.

## Multipath

Both endpoints set `SessionPolicy.Limits.SteadyAttachments` above 1 and a join secret; the server uses a
`Listener`. Without a secret source `Dial` and `Start` fail with
`ErrInvalidConfig` before writing a byte. The client adds pipes over other
paths and follows them with `NextEvent`. The secret is `PipeAuth.PSK`, or
`PipeAuth.Exporter`: the exporter of the innermost end-to-end handshake of
the first pipe (`zmux.Exporter`: a carrier transform's own, or TLS that this
process terminates, its handshake done or still running), read when the
peer's parameters arrive. Joins need the first pipe known to end at the
peer: `PipeAuth.EndToEnd` declares it in advance (or `conn.DeclareEndToEnd`
later); `EndToEnd` is no secret source of its own. On a secure first pipe
(the `seal` module) the completed Establish supplies the source and overrides
`PipeAuth`.
`PipeAuth.DeferredPSK` sends the PSK flag but takes the key later, for
example once the application authenticated the peer over the session:
`conn.SetJoinSecret(psk)` (once, at least 16 bytes) derives the join keys.
Until then `AddPipe` fails with `ErrJoinPending`, whose message says what
is missing, the peer's joins wait at most `JoinTimeout`
(`ConnectionStats.JoinPending`) and the session cannot resume. The peer may hold the same bytes as a static
`PSK`. `ListenerConfig.SessionConfig` picks each new session's `Config`,
including the join secret. Any selection must match the parameters
already offered on the carrier, planned or sent, including the secret flags
(choose those in `OfferConfig`);
a conflicting selection refuses the session. For example, configure `DeferredPSK` on the listener
and select a peer-specific PSK in `SessionConfig`. If the static settings
require an exporter that this carrier lacks, the listener skips the early
write. Classification can still identify a Join or select a valid session.

`Conn.Capacity` returns the committed coverage and limits, with a channel
that closes on the next capacity change. Install a newer local policy with
`Conn.SetSessionPolicy`. Its attachment limits fit within the initial
protocol envelope. Set `RevokeJoinAuthorization` on the policy update to
advance the current authorization generation and revoke previously authorized
inbound members. Updating `AuthorizeJoin` applies the new callback to
subsequent Joins. The receiver checks the generation at Claim and again at
confirmation.

```go
cfg := &zmux.Config{SessionPolicy: zmux.SessionPolicy{Limits: zmux.CapacityLimits{SteadyAttachments: 4}}, PipeAuth: zmux.PipeAuth{PSK: psk, EndToEnd: true}}
conn, err := zmux.Dial(ctx, "tcp", primaryAddr, cfg)
if err != nil {
	return err
}
nc, err := net.Dial("tcp", backupAddr)
if err != nil {
	return err
}
p, err := conn.AddPipe(ctx, zmux.NetPipe(nc), zmux.PipeOptions{Label: "backup", SendStandby: zmux.Set(true)})
if err != nil {
	return err
}
for {
	ev, err := conn.NextEvent(ctx)
	if err != nil {
		return err
	}
	if ev.Kind == zmux.EventPipeFailed && ev.PipeID == p.ID() {
		log.Println("backup path failed")
	}
}
```

`NextEvent` reads a queue that holds at most one unread event per key (a
pipe's state of one direction, a tier, a kind of session event) and never
drops one: a new occurrence of a key updates its unread event and moves it
to the tail, so events come in the order of the keys' latest occurrences and
the last one read of a key is its latest state. `EventJoinAuthFailed` counts
the failures of its reason in `Count`, and `EventPipesRetired` is the one
report of retired pipes. A `Config.Tracer` instead receives every
occurrence, through a backlog of 256 events per session; `Tracer.Dropped`
says how many it lost, and `Tracer.Closed` is always the last call.

With `conn.HandleEvents(f)`, one callback consumes this same queue in order.
Each return allows the next event to be read. A panic is logged and delivery
continues. Registration wakes blocked readers and excludes further `NextEvent`
calls with `ErrHandlerRegistered`. Queued events can still be delivered after
session close. `Conn.Wait` does not wait for event or stream callbacks.

The runtime settings in `PipeOptions` (`SendPriority`, `ReceivePriority`,
`SendStandby`, `ReceiveStandby`, `Weight`, `Probation`, `Liveness`,
`QualityBand`) and its `RecordMode` are `zmux.Change` values, the types of
`PipeUpdate`: the zero value follows the peer's request or the default; a
`zmux.Set(v)`, zero included, wins, so `Weight: zmux.Set(uint64(0))`
excludes the pipe from spreading. `Direction` makes a pipe an uplink (`DirectionSendOnly`) or a
downlink (`DirectionReceiveOnly`). `Probation` is the base of a pipe's
probation (zero: the session's `Config.SchedulerParams.Probation`, whose
zero derives it from the RTT and the pipe's history; negative: off).
`Pipe.Update` is the one way to change a live pipe's settings, in one call,
each field a `zmux.Set(v)` or a `zmux.Clear` that returns it to the peer's
request or the session's default:

```go
err := p.Update(zmux.PipeUpdate{SendStandby: zmux.Set(false), Weight: zmux.Clear[uint64]()})
```

`Pipe.Close` and `Pipe.Abort` start a removal and return; `Pipe.Wait` (and
`Pipe.Done`, its selectable form) returns once the pipe is gone and its
carrier's work has ended, with how it ended.

`Config.Scheduler` picks how records spread over pipes:
`SchedulerAffinity()`, `SchedulerSessionAffinity()`, `SchedulerSpreadETA()`,
`SchedulerSpreadRoundRobin()`, `SchedulerSpreadRateWeighted()` or
`SchedulerCustom(pick)`. Every pipe has a `PipeID`, which events
(`Event.PipeID`) and statistics name. Use `Conn.MemberOf` to resolve a
current PipeID to its group of attachments. On the server, `zmux.AdmittedAs[T](conn)` (or a `*Pipe`)
returns the value the admission attached to the carrier. `PipeStats` reports per-pipe loss:
`BytesLost` and `RecordsLost` when a pipe fails, and `CarrierSample` for
shared native connection counters; see the godoc for
their exact definitions.

### Responding to pipe deterioration

`SchedulerSpreadETA` uses recent ACK RTT and delivery measurements plus
carrier queue depth and ACK progress. Delivery and carrier-queue samples age
after 10 seconds and RTT samples after 30 seconds. The RTT minimum is a 30-second lower bound
when fresh. A pipe without its own bottleneck sample can borrow a recent rate
from its class for at most four rounds and ten seconds. Idle pipes use the
configured liveness probe cadence.

A `Tracer.Event` callback or a callback
registered with `Conn.HandleEvents` enables path quality advice. Polling
with `Conn.NextEvent` also enables advice. `Conn.StopEvents` releases
the callback and polling subscription. A configured `Tracer.Event` remains active. An
unobserved bootstrap pipe keeps its ordinary protocol measurements. When
another attachment is created, the scheduler starts collecting recent
placement measurements, even without an advice consumer.

For multipath sessions, `EventPipePathQuality` reports sustained outbound
deterioration through `NextEvent`, `HandleEvents` and `Tracer.Event`. It
includes the pipe ID, fate group, reason, recent RTT and delivery rate, and
carrier-reported queued bytes. Use the same nonzero `PipeOptions.FateGroup`
for sibling pipes sharing a path, including a replacement. Groups from
different joiners occupy separate namespaces. Group zero carries no sibling
evidence.

Deterioration must persist across two checks one second apart. The signals
include recent RTT above twice the fresh reference plus 50 ms, a sustained
write or ACK stall, a carrier queue of at least 32 KiB exceeding one second
of measured service, or a recent service estimate below one quarter of the
short pacing peak with at least 32 KiB in flight. For an RTT-triggered episode,
recovery requires a fresh RTT below 1.5 times the reference plus 25 ms.

| `Event.PathQuality` | Evidence | Host action |
| --- | --- | --- |
| `PipePathQualityHealthySibling` | A sibling in the same fate group delivered a fresh RTT observation after deterioration started and is still healthy. | Consider replacing this connection. |
| `PipePathQualityLocalStall` | A carrier write stalled or its reported queue exceeds a second of recent service, with a recent RTT and no observed shared RTT rise. | Consider replacing this connection. |
| `PipePathQualityShared` | All observed outbound siblings in the same fate group are deteriorating. | Let ETA lower the path's share, or set `SendStandby` while another path is healthy. |
| `PipePathQualityUnknown` | Current observations cannot distinguish the scope. | Wait for more evidence. |
| `PipePathQualityRestored` | Recent observations passed the recovery threshold. | Cancel pending replacement for that pipe and clear any host standby override. |

Hosts can submit a `ReplaceIntent` in a new controller target revision
when path advice warrants changing a member. The core verifies coverage
before retiring it.

Performance deterioration affects scheduling and may generate advice while
a pipe continues making delivery progress. Only the native Liveness
stall rules enter Suspect and trigger whole-pipe reinjection. Advice is
cleared after two fresh observations below the recovery threshold a
second apart. Advisory classifications also require two consecutive
observations before changing. Dial attempts stop earlier if current
evidence no longer supports replacement.

For spread ETA data, each handed-off batch freezes a confirmation deadline
from its queue, recent RTT, rate, variation and the peer ACK delay. A missed
deadline can put the lowest outstanding byte range into the ordinary
reinjection queue when its carrier has made insufficient progress and an
eligible, freshly observed alternative has a materially earlier arrival
estimate. One stream can have one such range reserved, up to one spread chunk.
These reservations share the session's redundant-copy byte bound and use
the existing carrier reinjection and pacing limits. A session
token bucket has a burst of one `SpreadChunk` and refills one
`SpreadChunk` per second. It charges actual encoded STREAM payload
including preambles at submission. Pending copies reserve credit,
and a canceled copy releases its unsent reservation. If credit
runs low, an eligible repair waits until the bucket has enough. Over an
interval of length T seconds, anticipatory copies add at most
`SpreadChunk × (1 + T + 0.000001)` bytes, allowing for microsecond clock
rounding. Frames, records and carrier overhead are
additional to this payload limit.
A PIPE_ACK from either copy cancels unsent work and returns the reservation. Native
pipe failure takes over through ordinary reinjection. Stream credit continues
to count unique offsets. Actual extra bytes count in `BytesReinjected` and
`BytesOpportunistic`.

### Session controller

A `SessionController` opens sessions or manages an established multipath
connection. Each controller owns one isolation domain. Register each
candidate with a stable `CandidateID`, opaque cache key and exact Join
layout. A `SessionTarget` describes the complete members to maintain,
per-direction preferences and any explicit replacements.
`RekeyCandidates` moves candidates to new cache keys, for example after a
network change: later starts are ranked and admitted under the new keys,
while existing members and attempts keep reporting to the key they
started with.

With `ResumeTimeout` configured, coverage loss suspends a session until a
new Join arrives or the grace period ends. The controller repairs missing
directions before growing quotas. Use `Conn.BeginChange` for explicit
capacity changes. `StartMember` invokes a carrier opener and returns an
`Attempt`. `Wait` observes confirmation and `Cancel` withdraws unconfirmed
work. After replacements settle, `Commit` rechecks the complete drain set.
At the batch deadline, after input already received is applied, a batch
`Commit` would accept is committed; any other is rolled back.
Each direction settles once it has current-episode proof and has served
continuously for `Config.StabilityPolicy.HoldFor` since attachment or recovery.
The hold defaults to five seconds. Proof can arrive at any point in that interval
or after it.

`CapacityLimits` bounds protocol attachments, physical connections and
pending peer Joins independently. Attachments sharing a physical connection
use one physical slot until its last attachment completes I/O. Adapters
can expose the connection through `PhysicalCarrier` when their lane keys
identify a narrower transport session.

`Config.Liveness` holds the keep-alive period and the failure-detection
and probe settings; `Conn.SetLiveness` sets them anew as a whole while the
session runs (zero fields are the defaults, negative ones off, and
`Conn.Liveness` returns the values in effect). A pipe's own `PipeLiveness`
is set with `PipeOptions.Liveness`, or later with
`Pipe.Update(zmux.PipeUpdate{Liveness: zmux.Set(pl)})`, and dropped with
`zmux.Clear[zmux.PipeLiveness]()`.
A pipe already suspect keeps the dead timeout it turned suspect under.
A negative `DeadTimeout` turns stall-based failure off: a stalled pipe still
turns suspect and traffic moves away from it, but only its carrier's error
or end (or its removal) fails it. It is off by default on carriers that
report their own failure (`zmux.FailureReporter`), such as `StreamPipe` and
`Conn.OpenPipeStream`, whose outer session ends them when its path fails;
a carrier split into halves reports it only when both halves do, so a raw
connection half keeps stall-based failure; a pipe's own `DeadTimeout`
overrides that.
`Conn.RaiseIncomingStreams` raises the incoming stream limits, for example
after the peer has authenticated; the limits only grow. `zmux.MaxStreamCredit`
(2^60) is the largest stream credit, the value of `MaxIncomingStreams`,
`MaxIncomingUniStreams` and `RaiseIncomingStreams` that grants as many
streams as the protocol counts.

## WebSocket

`zmuxws` carries one zmux record per binary message (`FramingRecords`),
so proxies that re-chunk the byte stream cannot break records. The
subprotocol is the application protocol identifier: `qmux-02` by default,
`qmux-02.<application>` or an application's own identifier, each also
accepted as its draft-01 alias.

```go
// server: upgrades go to l; other requests, and those the admission
// does not accept, to Next
h, err := zmuxws.NewHandler(l, &zmuxhttp.Options{Next: site})
if err != nil {
	return nil, err
}
http.Handle("/zmux", h)

// client
conn, err := zmuxws.Dial(ctx, "wss://example.com/zmux", nil, nil)
```

Nothing is answered before a request is accepted: a request that is not a
WebSocket upgrade, or offers no accepted subprotocol, goes to `Next`, and
the admission decides on the upgrade request's head. A client's
credential travels in the upgrade request: `Dial` presents
`Config.CarrierCredential` and `DialPipe` `DialOptions.CarrierCredential`,
for an `admit.PrefixAuth` on an encrypted connection. The upgrade carries
the presentation in its `Zmux-Prefix-Auth` field.
`DialPipe` opens a further pipe for `AddPipe`, and `zmuxws.ConnPipe` adapts a
WebSocket connection established otherwise. A close frame ends a pipe
gracefully; an aborted pipe closes the connection without one.

A carrier exposes the TLS this process terminates beneath it
(`ConnectionState`: the client's wss connection, the server's request
TLS, shared by the WebSocket streams of one HTTP/2 connection), so
`PipeAuth.Exporter` works over wss (`zmux.TerminatedTLS`
reports whether a carrier has such TLS). Over ws, or behind a proxy
that terminates TLS, there is none and both fail, unless a carrier
transform with its own handshake supplies the exporter. Only the exporter
binding or a client that pins the server proves the TLS end to end.

## Protected carriers (experimental)

The `seal` module runs a handshake on a session's first carrier and takes the session's
secret from it. Each carrier has a record mode (`PipeOptions.RecordMode`): `RecordSealed`
protects every record end to end where an intermediary terminates the carrier's TLS,
`RecordBound` leaves records to a carrier that protects them and binds its exporter, and
`RecordTrusted` leaves them to the deployment. Further
carriers join the session in any mode the acceptor allows. The wire format and the API are
experimental and may change.

```go
server := &seal.ServerConfig{Gate: gate, StaticKey: nodeKey}
l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: server}) // validates server
if err != nil {
	return nil, err
}
defer func() { _ = l.Close() }()

ctx, cancel := context.WithTimeout(ctx, 10*time.Second) // a refused Hello gets no reply
defer cancel()
p, err := seal.Establish(ctx, carrier, &seal.ClientConfig{
	Anchor: seal.PinAnchor(seal.StaticKeyID(nodePub)),
	Handle: handle,
	PSK:    psk,
})
if err != nil {
	return nil, err
}
conn, err := zmux.Start(ctx, p, zmux.RoleClient, cfg)
```

`Gate` decides who may establish on the server and `Anchor` whom the client trusts.
`Gate.Resolve` returns `seal.ErrUnknownHandle` (or an error wrapping it) for a Handle it
does not know, the reject reason `unknown_handle`; any other error is a host failure,
`gate_error`. A successful `Gate.Commit` accepts the authenticated carrier and
completes Establish, even if the handshake deadline expired while it ran.
Session admission follows and can still fail. Use `BeforeActive` for work
that requires an admitted session. An
`Anchor` judges the peer's static key, its one opaque credential and the PSK identity, and
its `VerifyVerdict` can require a transcript signature, which makes the peer post-quantum
authenticated (`RequirePQAuth` insists on it). Both ends can exchange opaque application
data in the handshake through `AppData` callbacks. The server silently refuses a Hello,
so the client gets an error matching `seal.ErrNoReply`. A rejected peer fails with an
error matching `seal.ErrVerifyRejected`, and a verifier that could not judge with one
matching `seal.ErrVerifyUnavailable`.

On PSK Profiles 1 and 3 the Reply includes the complete transport
parameters record when it fits, before optional padding. A message carrier
or Sealed mode carries Frames alone. Other byte streams include Size.
When the Reply has no room, or the profile has no PSK, the session writes
the record after Establish. In either profile family the server also
accepts a complete first record in Finish. It delivers that plaintext
before any subsequent carrier data after all client checks pass.

`ListenerConfig.OfferConfig` chooses the configuration of the Reply's
parameters once message 1 proves possession of the PSK: its
`OfferRequest.Layer` is a `*seal.HelloInfo` (Handle, Profile, mode and
static key). It receives no early data, and nothing else of the client is
verified yet. An unusable selection refuses the handshake silently, as
`gate_error`.

Any `PipeWrapper` transforms the inbound carrier. It preserves the
carrier's directions; it may change the framing (a byte stream into
records, say) unless it carried the session parameters itself. A half it
returns that still needs its handshake (such as an unstarted `*tls.Conn`)
is handshaken by the listener under `HandshakeTimeout` from arrival, and
the first-record interval starts when it completes. A transform that runs
its own handshake, as `seal` does, reports it through `hint.Setup`, a
`*zmux.SetupControl` that the listener owns: `BeginHandshake` moves the
carrier from the first-record deadline to the handshake deadline,
`Offer` returns the parameters record to embed (empty when there is
none; `Prepare` before writing the message that holds it, `Commit`
after), `Handoff` stops the listener's interrupt of the raw carrier, `Existing` passes a Join or lane
through, and `Authenticate` declares the authenticated peer: a successful
return then commits the new session, and an error after a carried record
is reported to the peer (`zmux.RefusalError` as its application close).
A successful return is refused when a carried record missed a step
(`Prepare` without `Commit`, `Commit` without `Prepare`, `Commit` without
`Authenticate`) or the carrier was declared both `Existing` and
authenticated. The control serves only the `WrapPipe` call that received
it: afterwards its calls change nothing (`zmux.ErrSetupDone`). Nested
transforms share it, and only one of them may run a handshake through it.
Only an authenticated result may introduce a `CarrierRecordMode`.
A transform that wraps the sending half should give its half `NetConn()
net.Conn` (`zmux.NetConner`) or `CarrierConn() any` (`zmux.CarrierConner`)
that leads to the underlying connection, so that the session keeps the
carrier's RTT and capacity samples.
For Bound and Trusted modes the listener registers any enabled native
datagram receiver before sending those parameters.

The first-record deadline covers secure carrier classification after
admission. A Join or lane keeps it. Once Establish is identified, the
listener's handshake deadline
runs from carrier arrival. Successful `Gate.Commit` starts both the session
handshake and a fresh first-record interval. A default X25519 static key
(`ServerConfig.StaticKey`) is required only when the server accepts a
Profile without a pre-shared key; a server whose `Resolve` gives every
Handle its own key may leave it nil. A Handle that gets no key from
`Resolve` and finds no default is refused as `gate_error` before message 2,
never answered with another key.

After `Gate.Commit` succeeds, `ListenerConfig.SessionConfig` receives the
completed `*seal.Peer`, including its `Handle` and `Value`, as
`SessionRequest.Admitted`, alongside the outer carrier (`Info`: peer
address and locally terminated TLS state). Returning nil keeps the base,
the `OfferConfig` selection. A replacement must honor any record already
offered, planned or sent (`Offered`), whose grants it may only raise.
Without a carried record (Profiles 4 and 5, or no room) `Offered` is nil
and the callback can replace the entire base.

A client must pass Finish and every required credential and proof check
before the listener may send a session close. Until then a refusal is
silent, even if the Reply carried parameters. After authentication and
such a Reply, the listener makes a bounded attempt to send
`CONNECTION_CLOSE` for a refusal or setup cancellation on a writable
carrier. The writer keeps the selected shaping plan, using the offer's
plan if session selection failed. Invalid first records and conflicts
with Establish request `PROTOCOL_VIOLATION`. Cancellation requests
`NO_ERROR`. `OnReject` still receives refusal diagnostics. Its action then
has no effect. The deadline bounds I/O. Host callbacks must return
promptly and respect their contexts. The client observes a delivered
close through `Start` or `Conn.Wait`.

The full Reply counts once toward wire bytes. Its padding is charged
before the first record shaper event. Set `ShapingBudget` on each seal
endpoint from the corresponding session direction when planning
handshake padding. An unset budget uses `shaping.Lightweight()`, including
its handshake charge. The `seal` encoder supplies the original payment
receipts in `PipeIO.HandshakeWrites`; another secure layer pays its own
padding the same way with a `zmux.HandshakePayer`: its `Allowance` takes
the session's budget of that direction (the same charge names and
accounts), and its `Receipt` reports false, paying nothing, for a message
without an `Allowance` or beyond it. Preserve that field when passing
an established carrier to zmux. At attachment the session must fund
each policy account's original share under its own local limits.
Changing the session default cannot redirect a payment. A failed
transfer rejects that carrier and leaves existing pipes running.

To accept anonymous Establish, list Profiles 4 or 5 in
`ServerConfig.AcceptedProfiles`. Set `ServerConfig.HandshakeLimits` with
`seal.NewHandshakeLimits(total, anonymous)` to limit concurrent reply
construction and the anonymous share. Set the anonymous share below the total
to reserve a permit for PSK Hellos. The default is per `ServerConfig`, with
`max(GOMAXPROCS, 2)` total permits and half that total, rounded up, available
for anonymous Hellos. This leaves at least one permit for PSK. Share an
explicit limit across listeners that use the same signing resources.

## HTTP exchanges

Where a long-lived HTTP request does not survive the path (CDNs and
reverse proxies that buffer whole bodies, HTTP/1.0 hops, request duration
limits, caches), an exchange carrier builds one zmux carrier out of a
sequence of short POST requests. The server mounts a handler in front of
its `Listener`:

```go
h, err := zmuxhttp.NewExchangeHandler(l, nil, zmuxhttp.ExchangeConfig{PSK: psk})
if err != nil {
	return err
}
defer func() { _ = h.Close() }()
http.Handle("/x/", h)
```

and the client opens the carrier with the same PSK:

```go
p, err := zmuxhttp.Exchange{Client: client, URL: "https://example.com/x/{instance}/{nonce}",
	Config: zmuxhttp.ExchangeConfig{PSK: psk}}.Pipe(ctx)
if err != nil {
	return err
}
conn, err := zmux.Start(ctx, p, zmux.RoleClient, cfg) // or conn.AddPipe(ctx, p, opts)
```

`zmuxhttp.ExchangeConfig` holds what both ends agree on (the PSK, the body
encoding, the piece sizes); the client's own settings are the fields of
`zmuxhttp.Exchange` and the server's those of `zmuxhttp.ExchangeOptions`.
`{instance}` is the same in every request of a carrier (for load-balancer
stickiness) and `{nonce}` differs in every request (cache busting; without
it a query parameter is added). `DownURL` sends DOWN requests to another
template (scheme, host, port and path may all differ, through other
intermediaries); UP and CLOSE requests use the first. A carrier's state
lives in one server process: with several backends, route every request of
a carrier to the same one, for example by hashing `{instance}`. The
default piece size keeps every body at most 1,000,000 bytes after the body
encoding, below the 1 MiB request body limit common on reverse proxies;
each end accepts pieces up to 1 MiB, or its own piece size when larger. A
DOWN body over the client's limit fails the carrier, and an UP body over
the server's is not taken and fails the carrier at the client's deadline.
Requests are numbered, idempotent and
authenticated, so lost, repeated, reordered and cached exchanges are
recovered. Every request carries its send time and a random nonce: the
server takes a request only within `ExchangeOptions.MaxClockSkew` of its own clock and only
once per (carrier ID, nonce), so both ends need roughly synchronized
clocks. Requests it does not take go to `Next` (`http.NotFound` without
one), with their body; `Exchange` and `ExchangeOptions` document the timers
and limits and their defaults. Keep the server's `HoldTime` below every
intermediary's response timeout, and the client transport's
`MaxIdleConnsPerHost` at least `DownRequests+UpRequests`.

The exchange MACs authenticate both ends with the PSK and bind each
response to its request, but they do not encrypt. A PSK is required;
`AllowInsecure` runs the carrier without one (tests and protected
networks), and the carrier ID then is a bearer secret. When TLS is terminated by
a proxy or CDN, that intermediary can read the carrier.

## Behind a reverse proxy or CDN

Which HTTP carriers pass depends on the path: a front that buffers request
bodies passes downlinks but not streaming uplinks, one that buffers whole
bodies passes only the exchange carrier, and some fronts pass WebSocket
only. The server can serve every kind on one target, and the client can
choose among them.

**One endpoint.** `zmuxhttp.Mux` classifies each request by its head
(`zmuxhttp.Options.Classify`) and hands it to the adapter of its class;
requests that are not carriers, and those an adapter's admission does not
take, go to the host's handler with their body. The endpoint and its
adapters share one `zmuxhttp.Options`:

```go
o := &zmuxhttp.Options{Next: site, Trusted: trusted}
stream, err := zmuxhttp.NewHandler(l, o)
if err != nil {
	return err
}
ex, err := zmuxhttp.NewExchangeHandler(l, &zmuxhttp.ExchangeOptions{Options: *o}, zmuxhttp.ExchangeConfig{PSK: psk})
if err != nil {
	return err
}
ws, err := zmuxws.NewHandler(l, o)
if err != nil {
	return err
}
http.Handle("/zmux", &zmuxhttp.Mux{Options: o, Stream: stream, Exchange: ex, WebSocket: ws})
```

Its `WebTransport` field takes a WebTransport handler such as
`zmuxh3.NewHandler` for the WebTransport sessions served on the same target.

**Choosing a carrier.** A controller selects candidates by availability,
tier, and the configured choice policy. A `CarrierCache` exports and imports
versioned JSON for an isolation domain. Use
`NewCarrierCache(CarrierCacheOptions{...})` to set a custom cooldown
profile or backoff, and pass it as `ControllerOptions.Cache`. Set the same
`ClockDomain` on the cache and controller. The cache's configuration is fixed
at construction. Subscribe through `CooldownEvents` for committed retry
schedules and health resets. Each subscription reports missed events through
`Dropped`. `RetryMetrics` reports actual opener starts, suppression reasons,
early probes, fault episodes and current local wait. A managed session runs one capacity
batch at a time, with one planned member transaction per batch.

```go
candidate := zmuxhttp.Streaming{Client: client, URL: endpoint}.Candidate()
candidate.ID, candidate.CacheKey = "stream", "route"
ctl, err := zmux.NewSessionController(zmux.ControllerOptions{
	Domain: "uplink", Candidates: []zmux.Candidate{candidate}, Choice: zmux.ChoiceD160,
})
if err != nil {
	return err
}
defer ctl.Close()
conn, control, err := ctl.Open(ctx, cfg, zmux.SessionTarget{})
```

**Client addresses.** Behind a proxy every carrier comes from the proxy's
address. `TrustedProxies` names the proxies whose report of the client
address is believed: its `Listener` wraps a `net.Listener` that receives
the PROXY protocol from them, and `zmuxhttp.Options.Trusted` reads the
forwarding header field they set.
The reported address is then the source that admissions see and that the
listener's per-source limits count; the same report from any other peer is
ignored.

```go
trusted := &zmux.TrustedProxies{Prefixes: []netip.Prefix{netip.MustParsePrefix("127.0.0.1/32")},
	Header: "X-Forwarded-For"}
```

**TLS at the proxy.** The server then sees no TLS: prefix tokens are
unbound, joins need `PipeAuth.PSK`, and the exchange carrier can be read by
the proxy. Keep the hop from the proxy to the server local or encrypted.

**Proxy configuration.** A location that passes every kind, in nginx
syntax:

```nginx
map $http_upgrade $connection_upgrade {
    default upgrade;
    ''      '';
}

location /zmux {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;          # WebSocket
    proxy_set_header Connection $connection_upgrade;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_request_buffering off;   # stream uplinks as they arrive
    proxy_buffering off;           # downlinks also send X-Accel-Buffering: no
    proxy_read_timeout 300s;       # above the session's keep-alive
    proxy_send_timeout 300s;
    client_max_body_size 1m;       # exchange bodies stay within 1,000,000 bytes
}
```

- Full duplex: a bidirectional request carrier needs both bodies forwarded
  at once, which an HTTP/1.1 hop does not guarantee. Pass it over HTTP/2
  without TLS (`grpc_pass grpc://127.0.0.1:8080;` in a server whose
  listener has `http2 on`), and let the server accept HTTP/2 by prior
  knowledge:

  ```go
  srv := &http.Server{Addr: "127.0.0.1:8080", Handler: endpoint, Protocols: new(http.Protocols)}
  srv.Protocols.SetHTTP1(true)
  srv.Protocols.SetUnencryptedHTTP2(true)
  ```

- Early data: keep `ssl_early_data off`, or forward its marker with
  `proxy_set_header Early-Data $ssl_early_data;`: the adapters answer a
  carrier request that carries `Early-Data: 1` with `425 (Too Early)`, and
  the proxy repeats it after its handshake. An HTTP/3 server with
  `quic.Config.Allow0RTT` hands requests over before the handshake
  completes; the adapters answer those carrier requests 425 as well.
- Idle limits: proxies end requests that stay silent (60 s by default for
  the read and send timeouts, 30 s to 125 s for a CDN's response): keep
  `Config.Liveness.KeepAlivePeriod` (15 s by default, at most half the idle timeout; negative turns it off)
  and, with multipath, the probe interval below the shortest limit on the
  path, and the
  exchange server's `HoldTime` below the CDN's response timeout.

## Admission

An `Admission` is configured on the listener (`ListenerConfig.Admission`)
and decides on every carrier of it before anything is sent on it,
whatever entry point took it: `Listener.Serve` and `HandlePipe`,
`zmuxhttp.NewHandler`, the exchange handler, `zmuxws.NewHandler`,
`zmuxh3.NewHandler` and `zmuxquic.Serve`. Every entry runs the same steps: the carrier takes a
slot of the listener (`MaxPending`) and of its source (`MaxPendingPerSource`) before its outer handshake
(TLS, an HTTP upgrade, QUIC), the admission reads up to `Peek` bytes (on a
message-framed carrier its first message) and calls `Decide` with them and
the carrier's metadata (`CarrierInfo`: its `Source` and `Peer`, TLS state, HTTP request,
`Stage` — the request head or the carrier's start — and `Framing`), then
`WrapPipe` runs and the carrier is classified. `Decide` gets a context that
ends with what remains of `PeekTimeout` and when the listener stops. Its
`AdmissionVerdict` accepts the carrier (without the bytes it skips), hands it
to the host with what was read replayed, stalls it, or closes it;
`VerdictMore` reads a longer prefix of a byte stream (up to `MaxPeek`) and
decides again. The host takes over a carrier in `ListenerConfig.Fallback`,
which gets a `Takeover`: the metadata, `Decision.Value` (`Takeover.Value`:
one `Fallback` per listener, the value routes the carrier to the host's
service), the carrier as a `PipeIO`, as a `net.Conn` where it is one
(`Conn`) and as message halves where it is message-framed (`Messages`).
The views keep every capability of the carrier (`ConnectionState`,
`NetConn`, `CloseWrite`, `CarrierSecure`, ...; `Unwrap` returns the carrier
under a view; read through it only once the replayed bytes are read).

On a message carrier, `MaxMessage` bounds what reaches `Decide` and defaults
to the largest record. An oversized first message follows `Admission.Refuse`.
Fallback replays the complete message when it fits within the carrier's
read bound.
The context `Fallback` gets ends when it returns, at every entry point.
zmux closes the carrier when `Fallback` returns unless the host called
`Takeover.Detach`: the carrier is then the host's, to serve on another
goroutine after `Fallback` returned, with a context of its own, and the
host must close it once done (each half closes once, whoever closes it; an
HTTP request carrier's handler waits for both halves, bounded only by the
request's context). When `Decide` returns `VerdictFallback` on an HTTP request,
a configured `zmuxhttp.Options.Next` receives the original headers and
the entire body before any carrier response header is written. Bytes consumed
by admission are replayed first. The unread body continues streaming, including
decoded chunks. Next controls the HTTP status, headers and body. Its request
context follows client cancellation and listener stop. If Next is nil, the adapter
responds with HTTP 404, including when `ListenerConfig.Fallback` is configured. A TCP/TLS stream or
an already upgraded carrier goes directly to the listener's takeover callback.
`VerdictTakeover` requests the carrier itself on every transport. An HTTP
request carrier writes and flushes its accepted response head before invoking
the host. Failure or cancellation during the flush ends setup. The host reads
the replayed input prefix and remaining request body, and writes the response
body. A WebTransport upgrade, its CONNECT response and its first stream
share the listener's `HandshakeTimeout`, capped by any earlier Defer deadline.
Both `AdmissionStats.Takeover` and the matching `VariantStat.Takeover`
increment once as the carrier enters the host callback, even if it panics.
A Takeover decision without a byte-stream target follows the stall counters.
A failed accepted response counts once in `AdmissionStats.HandshakeFailed`.
On the head of an HTTP
upgrade (WebSocket, WebTransport; `CarrierInfo.Upgrade`) `VerdictDefer`
completes the upgrade and decides again on the carrier's first message (or
the first `Peek` bytes of the first WebTransport stream), within the same
`PeekTimeout`; that decision may accept the carrier, hand it to
`ListenerConfig.Fallback`, stall it or close it. `Decision.Variant` labels the carrier, counted per
label in `Listener.VariantStats` (one of a few host constants, never derived
from the peer's bytes). A source holds at most `MaxPendingPerSource - 1` stalled
carriers, and a stall lasts the same duration for every carrier from one
source while its prefix stays (`Listener.Adapter().StallDuration`). A source
is a client address (an IPv4-mapped one as IPv4) aggregated to its prefix,
`ListenerLimits.SourcePrefixV4` bits for IPv4 (nil: 32, the address on its
own) and `SourcePrefixV6` bits for IPv6 (nil: 64), ports ignored; an
explicit 0 (`new(0)`) aggregates every source of the family into one. The
slots, the stalled-carrier count and the stall duration all use it;
`SetLimits` changes it for new carriers.
`ListenerStats.Admission` counts the outcomes. An adapter with its own
accept loop takes a carrier with `Listener.Adapter().Arrive`
(`AdmitUpgrade` for an HTTP upgrade) and hands it on with
`Arrival.HandlePipe`; what only such code needs (arrival slots, stall
durations, join lookups, memory charging, the listener's timeouts and
clock) is on `Listener.Adapter()` and `Conn.Adapter()`, not on the objects
an application uses.

Use `admit.NewPrefixAuth` with a provisioned `PrefixCredential` and the
provisioned outer key schedule. Issue a random 16-byte ID and an independent random
32-byte ticket key per ticket. Use a separate random 32-byte outer key
per generation. Configure every entrance in the domain with the same
`PrefixStore`.

Set `Config.CarrierCredential` on clients. Byte streams and HTTP request
bodies start with a 64-byte presentation. `zmux.PresentPipe` sends it as a
whole first message on a binary message carrier. Secure WebSocket,
WebTransport and bodyless split requests send it in `Zmux-Prefix-Auth` as
86 unpadded base64url characters. Each separately admitted carrier or
split half sends a fresh presentation. Provision a separate ticket for each
of these presentations when using `SingleUse`. HTTP exchange uses its own
request authentication.

```go
window := admit.PrefixWindow{Slot: 30 * time.Second, Skew: 1}
generations := []admit.PrefixGeneration{{Key: outer, LastSlot: math.MaxUint64}}
store, err := admit.NewMemoryPrefixStore(window, generations, 0)
if err != nil {
	return nil, err
}
if err := store.AddTicket(admit.PrefixTicket{PrefixCredential: ticket, LastSlot: ticketEnd, SingleUse: true}); err != nil {
	return nil, err
}
carrier := admit.PrefixCarrierOptions{BindTLS: true}
v, err := admit.NewPrefixAuthVerifier(admit.PrefixAuthVerifierOptions{PrefixCarrierOptions: carrier, Store: store})
if err != nil {
	return nil, err
}
l, err := zmux.NewListener(&zmux.ListenerConfig{Config: cfg, Admission: v.Admission()})
if err != nil {
	return nil, err
}
go func() { _ = l.Serve(ctx, tls.NewListener(ln, tlsConf)) }()

// Client configuration uses the ticket and outer key provisioned for its entrance.
auth, err := admit.NewPrefixAuth(admit.PrefixAuthOptions{PrefixCarrierOptions: carrier, Slot: window.Slot}, ticket, generations...)
if err != nil {
	return nil, err
}
conn, err := zmux.DialTLS(ctx, "tcp", addr, tlsConf, &zmux.Config{CarrierCredential: auth})
```

Set both TLS configurations to TLS 1.3 for this example. Use
`admit.BoundPrincipal` on a connection returned by `Listener.Accept` to
read the ID authenticated on its bound bootstrap carrier. For an unbound
entrance, use a session principal independently authenticated by the inner
protocol. Use unbound presentations for HTTPS streaming or split clients whose
HTTP transport selects its own TLS connection. Enable `AllowCleartext`
for an unbound binary entry only if the sole effect of intercepted first
use is denial of service. Request-head presentations always require encryption.
For a dedicated entrance behind a trusted TLS-terminating proxy, set
`Admission.Encrypted` only when every request reaches the proxy over encryption
and the backend is reachable only through the trusted path. Use unbound tickets
on that entrance.

Configure `Reject` for a protected entry whose policy stalls or delegates
refusals, and set the read timeout on the returned `Admission`. For HTTP body
fallback, use a response writer that supports `SetReadDeadline` directly or
through `Unwrap`. If the writer is available while mounting the handler, call
`ListenerAdapter.ValidateRequestWriter` to check it. `AdmitRequest` checks
the actual writer before reading the body. To rotate
keys at slot U, set the outgoing generation's `LastSlot` to U−1 and the
incoming generation's `FirstSlot` to U. Call `SetGenerations` to install the
schedule and provision the same schedule on clients before U. Call `RevokeTicket`
or remove a generation to revoke it.

Use one `MemoryPrefixStore` for an in-process domain. Capacity limits
live nonce claims and, separately, all IDs issued or revoked over the
process lifetime. Expiry and revocation leave permanent ID tombstones.
Use fresh IDs and size the store for the expected lifetime issuance,
including revocations.
Provision fresh tickets and outer keys after an in-memory deployment
restarts. For multiple processes or tickets that survive a restart,
implement `PrefixStore` with durable, shared claims and rollback floor.
Publish versioned outer keys with `NewPrefixSchedule` to each authority's
local cache independently of incoming requests. The verifier reads the
authoritative floor only after the local outer MAC check.

The verifier resolves an uncertain redemption by looking up the same
commit ID with a separate short deadline. If the request ends after a
single-use redemption commits, or confirmation is unavailable, issue
a new ticket. Keep a committed redemption when an inner handshake fails.

A host that hands taken-over carriers to a long-lived server of its own
routes by the decision's `Value` and detaches them:

```go
Fallback: func(_ context.Context, t *zmux.Takeover) {
	if t.Detach() != nil {
		return
	}
	if c, ok := t.Conn(); ok { // TCP, TLS: a net.Conn with its capabilities
		tunnels.Hand(t.Value, c) // served with the host's own context, and closed by it
		return
	}
	if r, w, ok := t.Messages(); ok { // WebSocket
		relays.Hand(t.Value, r, w, t.Pipe())
		return
	}
	streams.Hand(t.Value, t.Pipe()) // a QUIC stream, an HTTP request carrier, ...
},
```

A `CarrierCredential` is the client side of an admission: `Prefix` gives the
first bytes of a carrier, `Header` the request field of a carrier decided
on its request head, each
from the carrier's metadata (`CarrierInfo`, with its TLS state for a
binding). `Client`, `Dial`, `DialTLS`, `zmuxquic.Dial` and `Client`,
`zmuxws.Dial` and `zmuxh3.Dial` present `Config.CarrierCredential`; the pipe
dialers for joins take theirs in `zmuxws.DialOptions.CarrierCredential`,
`zmuxquic.NewConnPool`, `zmuxh3.NewConnPool` and `zmuxh3.DialSession`;
`zmuxhttp.Streaming` and `zmuxhttp.Split` take one (unbound: the request's connection
is not known in advance), and `PresentPipe` presents one on any other
byte-stream pipe.

A split bootstrap (`zmuxhttp.Split`) holds its first half
in a pairing slot until the other half arrives or the handshake timeout
ends: 64 slots per listener and 8 per source ([pairing a split bootstrap](https://github.com/zmuxio/zmux-spec/blob/main/SPEC.md#611-pairing-a-split-bootstrap)), counted by
the source that `MaxPendingPerSource` counts (a client by its source prefix).
Without an `Admission`, a few sources can keep those slots full and delay
other clients' split bootstraps; serve a split bootstrap that the open
Internet reaches with an `Admission`, such as `admit.PrefixAuthVerifier.Admission`.


## Carrier transforms

A transform (compression, a byte transform, a handshake of its own) wraps
a carrier on both ends with the public API alone: the client in a
`Candidate`'s `Dial` (or before `Start`, `AddPipe`), the server in
`ListenerConfig.WrapPipe`, after an `Admission` that tells its first bytes
from a zmux first record (`admit.ClassifyFirstBytes`, `VerdictMore`,
`Decision.Variant`). A batch of records is one write on the wrapped half
(one `WriteMessages` on a message-framed `MessageBatchWriter`). The halves
offer capabilities as interfaces (`CloseWriter`, `Aborter`,
`ConnectionStater`, `KeyingMaterialExporter`, `EarlyClientCarrier`, ...); a transform forwards a lower one only where its
meaning survives. Use `EarlyData.HoldFirstFlight` and
`Conn.ReleaseFirstFlight` to control when the client sends the initial write.
A carrier with a bound plain QMux resumption context can report an early
data verdict via `EarlyClientCarrier`. Use `admit.ReplayFilter` as a
single-use nonce cache after authenticating each nonce and its timestamp. `PipeIO.Variant` labels the carriers
in events, statistics and `CarrierCache` (with
`CarrierCache.RegisterReportSource` for outcomes the host learns later).
[examples/xorpipe](examples/xorpipe) demonstrates a carrier header and
byte transform with a held first write. Stream data follows the peer's
parameters. Carrier 0-RTT requires remembered parameters for a bound
plain QMux resumption context.

## QUIC

```go
conn, err := zmuxquic.Dial(ctx, "example.com:4433", tlsConf, nil, nil)
```

Set TLS `NextProtos` with `zmux.NextProtos("")` on each side of a raw QUIC
connection. It returns `qmux-02` followed by its draft-01 alias `qmux-01`.
For an application-specific identifier, pass it to `NextProtos` and to
the QUIC adapter when adopting the connection. Use `h3` for
`zmuxh3` and WebTransport.

On the server, `zmuxquic.Serve(ctx, l, ln)` hands the streams of a QUIC
listener to a `zmux.Listener`. `zmuxquic.ServeConn(ctx, l, qc)` serves one
QUIC connection the caller already accepted or dialled, such as one made by
hole punching. Both use `l`’s `ListenerConfig.Fallback` for a first stream
classified as `VerdictFallback`. The callback receives the replayed stream
and can access its QUIC connection with `zmuxquic.TakeoverConn`. `zmuxh3.Dial` and `zmuxh3.Serve` do the same for WebTransport
sessions.

After a raw QUIC handshake completes, waiting for the first bidirectional
stream uses the remaining `FirstRecordTimeout` or, with admission, the
remaining `PeekTimeout`. Until the listener takes that stream, `Serve`
closes its accepted connection on failure, cancellation or listener stop.
Stopping admission leaves handed-off connections, caller-supplied
connections and detached fallbacks open. For WebTransport the successful
upgrade starts the first-stream wait. A deferred admission keeps the
original peek deadline across the upgrade and stream wait.

The default dialer of `zmuxquic.Dial` and `NewConnPool` binds `udp4` or `udp6`
by the destination's address family. Native QUIC 0-RTT streams are
currently created only after the handshake completes; zmux's own
replayable startup and resumption are not affected. A `quic.Conn` passed
to `zmuxquic.Client` or `zmuxquic.ConnPipe` stays owned by the caller.
`zmuxh3.SessionPipe` and `zmuxh3.StreamPipe` do the same for a WebTransport
session or stream.

A QUIC close discards stream data the peer has not acknowledged, so a QUIC
connection is closed only after the zmux close on its streams was read or
given up. The connections `zmuxquic.Dial`, `NewConnPool` and `Candidate` open
(and the WebTransport sessions of `zmuxh3.NewConnPool` and `WebTransportCandidate`) close
once none of their pipes has not ended, each pipe's inbound side having
ended or lingered out, with the application error code of the last zmux
session they carried (0 after a transport error, an idle timeout or no
session). A caller that owns the connection or session closes it after
`Wait` returns (or `Done` is closed), with the code of the
`*zmux.ApplicationError` that `Wait` returned; `zmuxh3.SessionCloseCode`
gives it for a WebTransport session.

## Datagram queues

Before establishment, outgoing datagrams use the same bounded send queues.
At establishment, incompatible entries are dropped and counted in
`DatagramsDroppedSend`. The others keep their original deadlines.

Received datagrams wait in bounded queues, the oldest dropped and counted
when one is full: the session queue (`DatagramReceiveQueue`, 128) and the
datagrams held for streams not opened yet share `DatagramReceiveBytes`
(1 MiB); each stream's queue has its own count (`DatagramStreamQueue`, 32)
and payload bytes (`DatagramStreamBytes`, 512 KiB; negative: no byte
bound), a single larger datagram being kept alone. An application that
forwards packets at a high rate raises both.

The send side has one byte bound, `DatagramSendBytes` (1 MiB; zero is the
default, negative invalid): the session queue, every stream's send queue,
extra copies waiting for dispatch and native submissions not settled yet
all count against it. An original that does not fit drops the oldest
queued originals; a copy that does not fit is not made (counted as a copy
degraded by budget); a single larger datagram is kept alone.

Every datagram queue, the send queue included, also bounds how long its
datagrams wait (`DatagramQueueDelay`, 20 ms; negative: off): once the
datagrams leaving a queue have waited longer for 100 ms, CoDel drops some
as they leave, counted, so a slow reader gets fresh datagrams instead of
stale ones. `ConnectionState.PathDatagramPayload` (and
`Stream.PathDatagramPayload`) is the largest payload that leaves as one
carrier datagram, a QUIC DATAGRAM as path MTU discovery sizes it, instead
of in a record; `EventDatagramPathChanged` reports changes. A packet
forwarder uses it as its MTU.

## Splice controls and limits

`Splice` relays stream bytes and stream datagrams. `SplicePackets` also
relays reliable capsules, including unknown types. Configure the two
legs for packet mode before splicing. Both calls reserve the stream
halves for the duration of the relay.

`SpliceOptions.PacketPolicyAtoB` and `PacketPolicyBtoA` control how
`SplicePackets` forwards incoming datagrams in each direction. The
default, `PacketPreferDatagram`, forwards a datagram if it fits the next
hop's current limit and uses a DATAGRAM capsule otherwise.
`PacketDatagramOnly` drops datagrams the next hop cannot carry.
`PacketStreamOnly` forwards datagrams as DATAGRAM capsules. After the
source sends FIN, the relay can forward only datagrams that fit the next
hop. Both fields must be zero for a byte-stream splice.

`SpliceOptions.HooksAtoB` and `HooksBtoA` set ordered chains for byte
chunks, complete capsules or datagrams. The first hook sees a group of
one. Each later hook sees the entire ordered replacement from the
previous hook. A hook can pass the group, select read-only payload slices,
build replacement payloads, drop it or reset the direction with an
application code. Use `Payload.CopyTo`, `Payload.Slice` and `Unit.Alloc`
within the callback's lifetime. `SpliceWait` can delay a group, wait for
closed resume channels and set an expiry. The two directions may call
hooks concurrently. Hooks, mirrors and limiters must avoid calling back
into the same relay synchronously.

Use `StartSplice` or `StartPacketSplice` to control a running relay.
`ReplaceHooks` returns the generation applied at the next admission
boundary. `Pause` returns a generation token whose `Wait` confirms a safe
output boundary. `Resume` releases that generation. `Inject` returns a
receipt with the sequence and generation assigned at acceptance. Its
`Done` channel reports the final local disposition. Incoming FIN seals
injection and new reliable datagram conversion for that direction.
Datagrams arriving during a pause stay in the source Flow and can expire
there. Delayed datagrams can be overtaken by ready ones.

`SpliceLimits` bounds output members, descriptors, logical bytes and
distinct backing allocations. Views of one root share its capacity.
`Residence` defaults to 30 seconds and a negative duration disables this
safety cap. `NewSpliceMirror` takes separate item, capacity and sample
size limits. Read samples with `Next` and release them from the queue
with `Close` when monitoring ends.

`SpliceOptions.AtoB` and `BtoA` accept a `SpliceLimiter`. Its
`MaxBurstBytes` must cover the resolved group output limit, or return −1
for unlimited capacity. Byte streams request a writable prefix with
`Acquire(1, k)`. A reliable capsule requests its encoded length with
`Acquire(n, n)`. A datagram group requests its total payload size with
one `TryAcquire(n, n)`. If a group needs reliable fallback, the request
covers all encoded capsules. Its original expiry applies up to the first
byte committed to the target writer. Outstanding limiter callbacks use
separate cleanup slots for reliable requests and datagram groups, with
defaults of one and four per direction.

Every grant must be within the requested range. An unfulfillable atomic
request returns an error. A refused nonblocking reservation drops the
datagram. A failed blocking reservation ends the direction with
`SpliceLimiterFailed`. A short or invalid positive grant is refunded.
The direction charges each logical byte once, at the first successful
handoff to a local carrier, and refunds bytes discarded before handoff.
`SpliceDirection.Handoffs` reports charged output, including pending
bytes that can settle after the relay returns. Session datagram limiters
provide independent budgets. Bind a shared budget at one layer to charge
each unit only once.

## Datagram channels

QUIC and WebTransport carriers have an unreliable datagram service
of their own besides the stream that is the pipe. When both endpoints
enable datagrams and support it, a datagram that fits is sent there
instead of in a record, so a lost packet loses that datagram rather than
delaying every later one behind the stream's retransmission. Nothing
changes for the application: the same calls, sizes and queues; larger
datagrams and peers without the channel use records. `ConnectionStats` counts the datagrams that went on channels
(`DatagramsSentChannel`, `DatagramsReceivedChannel`), and
`zmuxquic.ChannelDropped` and `zmuxh3.ChannelDropped` the datagrams that
named no attached pipe.

- QUIC: the connection's QUIC datagrams, each naming its pipe by stream
  ID, so several pipes and sessions share a connection. `zmuxquic.QUICConfig`
  enables them; a connection that carries pipes leaves its datagrams to
  zmux.
- WebTransport: the session's datagrams, named the same way.
  The HTTP Datagram identifies the session's CONNECT request. See
  [WebTransport setup](zmuxh3/README.md#serve-webtransport).

Ordinary HTTP/3 requests, including `zmuxh3.HTTP3Candidate` pipes, carry
datagrams in zmux records. Retransmissions on the reliable stream can
delay later datagrams even when HTTP Datagram SETTINGS are enabled.

A carrier of another kind offers its own channel by implementing
`zmux.DatagramChannel` on a half of its `PipeIO`; `carrier.ChannelDemux`
routes the datagrams of a connection shared by several pipes.

## More

The package documentation and its examples cover datagrams, stream
preambles and priorities, early data and its retry, splicing streams
between sessions, lanes, nested sessions and the scheduler. The protocol
is specified in the [zmux specification repository](https://github.com/zmuxio/zmux-spec).

`zmuxtest` is experimental test support (a misbehaving reverse proxy and a
carrier-cutting relay), outside the API stability promise.

## Testing

```
go test -race ./...
```

Run it in each module directory. Use a local workspace to test the modules together.
See RELEASING.md for workspace setup and the release order.

## License

Apache-2.0
