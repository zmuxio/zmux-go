// Package zmux multiplexes streams and datagrams over one or many reliable
// byte pipes. It speaks QMux (so a plain QMux peer interoperates) and, with
// a zmux peer, adds stream preambles, priorities, acknowledged pipes,
// multipath with failover and resume, lanes over multi-stream carriers,
// and nested sessions.
//
// # Sessions and streams
//
// Conn owns I/O and session lifetime. Membership, Tuning, Observation,
// Security and Shaping return views of the same session. For example,
// c.Membership().SessionPolicy() reads the limits that SetSessionPolicy
// changes.
// The adapter package defines optional carrier interfaces. The helpers
// package relays streams between sessions.
//
// Dial and DialTLS return a carrier. Pass it or an existing connection
// wrapped with NetPipe to Start. A server serves a net.Listener
// with a Listener (Listener.Serve) and takes the sessions from
// Listener.Accept; the Listener also accepts the pipes that join its
// sessions, so it is the server for multipath and resume. Start with RoleServer starts a
// single-pipe session on one accepted connection. Start takes any carrier
// (PipeIO, for example a WebSocket connection with FramingRecords) and an
// explicit Role, and Listener.HandlePipe or zmuxhttp.NewHandler accept any
// carrier. An Admission on the Listener (ListenerConfig.Admission,
// admit.PrefixAuth) decides on every carrier before anything is sent on it,
// whatever entry point took it, and a CarrierCredential is what a
// client presents for it (DialOptions.Credential, PresentPipe).
//
// Packages beside this one: zmuxhttp carries sessions over HTTP requests
// (stream, split and exchange carriers; the exchange carrier, of short
// requests for paths that buffer or cut long ones, authenticates but does
// not encrypt, so a proxy or CDN that terminates TLS can read it); admit
// holds what a server judges a carrier by before any handshake
// (admit.ClassifyFirstBytes, admit.PrefixAuth, admit.ReplayFilter);
// carrier holds the building blocks of carrier adapters (a connection
// pool, a channel datagram demultiplexer). The sub-modules zmuxquic and
// zmuxh3 carry sessions over QUIC, HTTP/3 and WebTransport, and zmuxws
// over WebSocket.
//
// A carrier transform (a byte transform, compression, a handshake of its
// own) wraps carriers with the public API: a Candidate's Opener on the
// client, ListenerConfig.WrapPipe on the server, behind an Admission that
// tells its first bytes from a zmux first record (admit.ClassifyFirstBytes,
// VerdictMore, Decision.Variant). Its halves offer the optional
// capabilities that PipeIO lists (adapter.KeyingMaterialExporter for its own
// exporter, EarlyClientCarrier for a first flight that the server may
// refuse, with EarlyData.HoldFirstFlight and Conn.Security().ReleaseFirstFlight);
// admit.ReplayFilter is a single-use cache for its nonces.
// On a message carrier, MessageReader returns a ReceivedMessage. Use
// OwnMessage to transfer the backing or CopyMessage to adapt a short-lived
// buffer. A adapter.RecordOpener authenticates and opens a Sealed record in place.
//
// Conn and Stream provide OpenBi, TryOpenBi, OpenUni, TryOpenUni,
// AcceptBi, Read, Write, Close (FIN), Stop, Reset,
// deadlines, TrySendDatagram and ReceiveDatagram. StreamConn gives a stream
// the net.Conn interface.
//
// Blocking: calls that wait take a context.Context (OpenBi,
// AcceptBi, Observation.Ping, Shutdown, AddPipe, NextEvent, ...) or honour the
// stream's deadlines (Read, Write). Conn.Close blocks only until the
// written data is flushed and CONNECTION_CLOSE has been handed to the
// carriers (at most one second); Conn.Abort, Stop, Reset and Pipe.Close never block; Wait
// blocks until the session and all its goroutines ended. Conn.Context and Stream.Context are the
// session's context.
//
// Closing: Conn.Close flushes what the streams have written and ends the
// session, and a process may exit as soon as it returns; Conn.Abort ends
// it at once with an error code, discarding data not yet sent;
// Conn.Shutdown lets open streams finish first. An error matching
// ErrDrainIncomplete means the session could not confirm the drain.
// Read Conn.Stats().DrainOutcome after Wait for the local handoff result.
// Listener.Shutdown
// does the same for every session of a listener.
//
// Ownership: a Stream handle that is garbage-collected without being
// closed resets its sending part with StreamCancelled and stops its
// receiving part with code 0, so keep it while it is in use. A
// PipeIO given to
// Start, AddPipe or HandlePipe belongs to zmux from then on, whether the
// call succeeds or fails (ErrInvalidConfig, a refused or failed join, a
// panic in a host callback included): zmux closes each half exactly once,
// and the caller never closes it. ReadChunk borrows a contiguous range,
// which can be shorter than requested. The backing remains valid across
// session close until Release or a transfer to WriteChunk. Do not modify
// the bytes or use them after release or transfer. If ReadChunk returns
// ErrReceiveLoanLimit, it consumed no bytes. Read can still copy the
// pending bytes into a caller-owned buffer.
//
// # Adding and replacing pipes
//
// Use a Listener for the first connection and route later connections to
// that same listener. Set Multipath.ResumeTimeout on both peers. Losing
// coverage starts the grace period, but a timeout alone never dials a pipe.
// Call Conn.AddPipe yourself or give a SessionController candidates to dial.
// With ReturnOnReply, call Pipe.WaitAttached before retiring the old path.
// A reply can precede confirmation and the confirmation deadline still applies.
//
// Give each candidate a stable ID and a cache key for its network. Use
// SessionController.RekeyCandidates after a network change so new attempts
// use the new network's history. For a manual replacement use
// Membership.BeginChange, wait for the replacement to settle and commit
// the change before discarding the old carrier. Several attachments on one
// physical connection share a failure point and consume one physical slot
// until the last attachment finishes I/O.
//
// # Datagram delivery
//
// Enable datagrams at both ends. SendDatagramWait waits for local queue
// space. A successful send cannot tell you whether the peer read the sample.
// QUIC and WebTransport can carry fitting samples on a native datagram
// channel. Larger samples and ordinary HTTP/3 requests use records, where
// retransmission can delay subsequent samples. SessionDiagnostics.Datagrams
// counts native channel traffic separately.
//
// # State
//
// Conn.Snapshot reads the whole session at one moment: totals, coverage, every
// pipe and the connections under them. Conn.Stats, Pipe.Stats, Stream.Stats and
// Pipe.Lanes read one of them; Conn.Diagnostics and
// Pipe.Diagnostics have the details behind it. They only read, at any time
// and as often as you like. What is measured is a Reading, which has no value
// until there is a measurement. EventPipeQualityChanged tells when to look
// again. Conn.NetworkChanged and Pipe.NetworkChanged drop what was measured on
// a network that the system has left. Once a session or a pipe has ended, its
// snapshots keep the last values and have EndedAt set.
//
// # Events
//
// Pipe changes and other session events (EventKind) can be read with
// Conn.NextEvent, or received with a Config.Hooks.Tracer; both are optional. The
// NextEvent queue holds at most one unread event per key (a pipe's state, a
// tier, a kind of session event) and never drops one; a Tracer sees every
// occurrence on a backlog (Tracer.Backlog) and is told how many it
// lost. The current state is always available from Conn.Snapshot and
// Conn.Info.
//
// # Errors
//
// A session's end is one of *ApplicationError, *TransportError,
// *IdleTimeoutError, *HandshakeTimeoutError, *HandshakeFailedError,
// *ResumeTimeoutError or *PipesLostError. Every one matches net.ErrClosed
// with errors.Is; the last five also match their sentinel (ErrIdleTimeout,
// ErrHandshakeTimeout, ErrHandshakeFailed, ErrResumeTimeout, ErrPipesLost), and the two that a lost pipe caused
// unwrap to that pipe's error. A session's end is never a timeout of the
// call that observed it: none of these matches os.ErrDeadlineExceeded, and
// none has a Timeout method; only a call's own deadline or context does. A stream the peer reset or stopped gives a
// *StreamError. IsRetryable reports streams the peer did not process
// (ErrRejected, ErrGoingAway), which can be sent again. Calls fail with ErrStreamClosed, ErrNotNegotiated,
// ErrNotEstablished, ErrTooLate, ErrInvalidConfig, ErrPipeGone or
// ErrDuplicateUndecided where their documentation says so.
//
// # Names
//
// Constants carry the name of their type, or a short form of it, as a
// prefix: Role (RoleClient), Direction (DirectionSendOnly), Framing
// (FramingRecords), Urgency (UrgencyDefault), EventKind (EventPipeJoined),
// OutboundState (OutboundActive), Endpoint (EndpointLocal), Transport for
// transport error codes (TransportProtocolViolation) and Stream for stream
// error codes (StreamCancelled).
//
// Rates are integer (uint64) bytes per second throughout (PickPipe.Rate,
// PipeSend.Capacity, Event.Capacity, CapacityFloor.Rate); memory
// budgets and usage, and byte sizes and limits, are int64 bytes.
//
// # Configuration
//
// Settings: each setting is written one way. The zero value of a field
// selects its default, stated in the field's documentation; for timeouts
// and limits it is a safe bound unless the field says otherwise. A negative
// value is the field's off, none, no timeout or unlimited setting where the
// field has one, following the standard library (net.Dialer.KeepAlive,
// http.Server.IdleTimeout): Liveness.KeepAlivePeriod, StandbyProbe and
// ProbeInterval turn keep-alive and probes off, a negative ProbeJitter is
// a jitter of 0, a negative MaxIncomingStreams grants no stream, a budget created with
// NewMemoryBudget(-1) is unlimited, a negative Datagram.StreamReceiveBytes leaves a
// stream's datagram queue without a byte bound, a negative
// Scheduling.Probation turns
// probation off and a negative zmuxhttp.Exchange.Coalesce sends at once.
// A negative value of a field without such a setting (JoinTimeout,
// ResumeTimeout, the windows, SteadyAttachments) is an error. A feature that is on
// by default is turned off with a Switch field set to SwitchOff
// (Security.EpochPolicy.AfterFirstPipe, Scheduling.Redundancy, ...); one that is off
// by default is a bool named for it (EnableDatagrams, ReturnOnReply).
// Zero values that are not a safe bound: shaping.Limits (zero is
// unbounded; the session's other limits still apply), RotationPolicy
// (zero rotates nothing) and Config.Multipath.ResumeTimeout (zero is no resume). A
// value out of range is an error, never corrected. Errors are
// ErrInvalidConfig, from Start before a byte is
// written, and from NewListener.
//
// Multipath needs SteadyAttachments above 1 and a PipeAuth (PSK, DeferredPSK with
// Conn.Security().SetJoinSecret, or Exporter); a session whose first pipe is not on the secure
// carrier has join keys only once its host declared that pipe end to end
// (PipeAuth.EndToEnd or Conn.Security().DeclareEndToEnd). Every added pipe uses the Join
// handshake. A process restored from a snapshot MUST reseed its random source before
// any Join: repeated random output can repeat a Reply's nonce, which replays an old
// confirmation and reuses record keys.
//
// # Time
//
// Config.Runtime.ClockDomain (nil is the process default) supplies session time,
// including deadlines, RTT, rate estimates, controller waits and protocol
// linger. The listener uses it for admission, carrier setup, split pairing,
// the first record and Join. OfferConfig and SessionConfig may inherit the listener's
// domain or return the same one. A timeshim.Fake can drive these timers.
//
// Host time bounds physical I/O, including net.Conn deadlines, dial,
// CloseWithError's one-second call limit and forced cleanup of a carrier
// after graceful retirement. Those guards must work even with a frozen
// protocol clock. QUIC, WebTransport and HTTP exchange transports also
// keep their own internal timers.
package zmux
