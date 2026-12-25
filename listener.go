package zmux

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"log/slog"
	"math"
	"net"
	"net/netip"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/labels"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// ListenerConfig configures a Listener under the Settings rules of the
// package documentation. These are safety bounds: the zero value of every
// field selects its stated default. A negative FirstRecordTimeout is no
// timeout, and negative SessionReceiveGrowthLimit values
// remove their respective bounds.
type ListenerConfig struct {
	// WrapPipe, when set, is called once for every carrier the listener
	// takes, whatever fed it (Serve, HandlePipe, the HTTP,
	// exchange and adapter handlers), before the carrier is classified. It
	// returns the PipeIO the listener uses in place of p, such as a layer
	// over PipeConn(p), or p itself; a function is a WrapPipeFunc. A
	// PipeWrapper that also has a Validate() error method, such as a
	// secure-carrier server configuration, is validated by NewListener. Split carriers are wrapped once, after pairing,
	// as one p.
	//
	// While it runs the carrier holds its slots (MaxPending,
	// MaxPendingPerSource). An ordinary transform shares the
	// FirstRecordTimeout of the first record. A handshake phase is bounded
	// by HandshakeTimeout from carrier arrival instead: a transform's own
	// handshake from SetupControl.BeginHandshake until it returns, and the handshake the listener runs on a
	// returned half that still needs one (such as an unstarted *tls.Conn).
	// The end of a handshake phase starts the first-record and session
	// handshake clocks, or, for an authenticated refusal, the bound of
	// the refusal's close. At the bound ctx ends and the uncommitted carrier is
	// closed. Preserve the directions of p; the framing may change unless
	// the transform carried the session parameters (SetupControl.Offer),
	// which bind the framing they were offered for. A transform declares
	// its own handshake through hint.Setup (SetupControl).
	// The listener restores p's Carrier, Label and FateGroup and uses the
	// returned WriteOverhead and Variant (p.Variant, the admission's
	// Decision.Variant, stays where the result has none). On success
	// the returned halves own all lower resources, even if cancellation,
	// validation or a subsequent handshake ends setup. The input halves
	// can be views that ensure cleanup closes each lower half once. Use
	// their interfaces for I/O and Close. On error the wrapper releases
	// its own resources and leaves p for the listener. A RejectError counts in
	// Rejected. A wrapper that outlasts a setup deadline counts in
	// TimedOut; other wrapper errors count in SetupFailures.
	//
	// A layer must map every write on the PipeIO it returns to exactly
	// one write on p, never merging writes; a WriteMessages call
	// (adapter.MessageBatchWriter) counts as one write, which the layer may turn
	// into one write of p.
	WrapPipe PipeWrapper
	// OnPipeAttached is scheduled once for each accepted bootstrap or Join.
	// It runs outside the session lock and may wait for the pipe's first RTT.
	// Callbacks may run concurrently with each other, in no guaranteed order,
	// and possibly before Accept returns the connection.
	OnPipeAttached func(*Conn, *Pipe)
	// Config is the configuration of the sessions it accepts. NewListener
	// clones it and validates the static server settings. Its
	// HandshakeTimeout must be zero: HandshakeTimeout of the listener
	// bounds inbound setup. Its JoinTimeout bounds a stalled join.
	Config *Config
	// Logger receives the listener's warnings and the panics of its host
	// callbacks that it contains (OnReject, OfferConfig, SessionConfig,
	// Admission, WrapPipe, Fallback), the invalid results of OfferConfig
	// and the errors SessionConfig returns;
	// nil logs nothing. The sessions log to their Config.Hooks.Logger.
	Logger *slog.Logger
	// OnReject decides the response to an unauthenticated carrier, the one
	// response to every refusal before authentication: a carrier beyond the
	// pending limits ("pending_limit", Profile 0), an unknown Locator, a
	// Suite outside the implementation or the session's set ("unknown_suite"),
	// a failed Hello, a join that memory pressure refuses ("memory_pressure"),
	// or an Establish a transform refused (RejectError). Every such refusal
	// gets the same response content and way of ending (no byte, a close or a
	// stall of the same bound); processing time is not covered. Without it,
	// an Establish refused before authentication (an unknown Handle, a
	// wrong pre-shared key, a Profile or mode not accepted) stalls.
	// All other refusals default to closing the carrier. A stalled
	// carrier gets no byte and holds a stall slot of its source; when the
	// source's slots are full it is closed at once, whatever the reason. A
	// stalled join ends at Config's join timeout counted from the
	// rejection, whether or not it named a session; a stalled Establish at
	// Config's handshake timeout, at most the listener's stall bound
	// (Admission.StallMax; without one, drawn as Admission draws it).
	// After Finish and all required client authentication succeed for
	// a Reply carrying session parameters, OnReject receives a diagnostic
	// for RejectError but its action is ignored. The listener attempts a
	// bounded CONNECTION_CLOSE on the authenticated carrier. An acceptor
	// that closes at once keeps at least 8 random bytes after InstanceID in
	// every locator, which NewListener guarantees. It is called
	// synchronously on the carrier's goroutine, under no deadline of its
	// own: it must return promptly, well within the peer's handshake or
	// join timeout.
	OnReject func(RejectInfo) RejectAction
	// MemoryBudget covers all sessions and carrier admissions of this listener.
	// Nil creates a private 1 GiB budget. Leave Config.MemoryBudget nil.
	MemoryBudget *MemoryBudget
	// Admission, when set, decides on every carrier of the listener,
	// whatever entry point took it (Serve, HandlePipe, the HTTP, exchange
	// and upgrade handlers, the QUIC and WebTransport adapters), before
	// anything is written on it. The order is the same on every entry:
	// the carrier takes a slot of its source (MaxPendingPerSource), its
	// outer handshake completes (TLS, an HTTP upgrade, QUIC; bounded by
	// HandshakeTimeout), the admission reads its prefix and
	// decides (Admission.PeekTimeout), WrapPipe runs, and the carrier is
	// classified (FirstRecordTimeout) as a join or a new session. NewListener
	// fails if it is invalid (Admission.Validate).
	Admission *Admission
	// Fallback is the listener's byte-stream and message-carrier target.
	// VerdictTakeover selects it on every transport. VerdictFallback selects
	// it for TCP/TLS, QUIC first streams and already upgraded WebSocket or
	// WebTransport carriers. While the carrier is an HTTP request,
	// VerdictFallback serves Options.Next or responds with HTTP 404.
	// A carrier directed here stalls if Fallback is nil.
	//
	// The host receives the inspected prefix replayed and can route by
	// Takeover.Value. For message framing the replay is a whole non-empty
	// first message. The callback runs on the carrier's setup goroutine
	// after its slots are returned. Its context ends when it returns.
	// Returning closes the carrier unless the host called Takeover.Detach,
	// in which case the host owns it and closes it once done.
	Fallback func(ctx context.Context, t *Takeover)
	// OfferConfig selects the Config whose transport parameters the
	// listener sends before it knows what the carrier is: on a shared
	// bidirectional carrier before its first record (at the outer
	// handshake's 0.5-RTT or completion, or after an ordinary WrapPipe),
	// and in a secure layer's handshake (seal: message 2 of a Profile with
	// a pre-shared key). The protocol fixes that point; the callback never
	// moves or skips it, and it runs once per such carrier, whether it
	// turns out a new session, a Join or a lane, even during Drain.
	// It sees only what is known then (OfferRequest), must be fast and
	// side-effect free, and must not retain the request. Nil, or a nil
	// result, keeps Config.
	// The result is taken as SessionConfig's are (the same listener-owned
	// settings and validity); an invalid result or a panic closes the
	// carrier without a byte, counted as rejected (in a secure layer: a
	// refusal before authentication, OnReject). Errors and panics are
	// logged (Logger).
	//
	// Parameters sent bind the session (SessionConfig). Settings that
	// depend on who the client proves to be are offered conservatively
	// here and raised in SessionConfig: stream limits and receive windows
	// can grow there, never shrink; a feature switch can only be offered
	// and then left unused by the session's own policy.
	OfferConfig func(ctx context.Context, r *OfferRequest) *Config
	// SessionConfig runs once outside every lock for each new session
	// the listener decides to take. Drain refusals skip it. Use Admission
	// or carrier authentication for silent rejection. With seal it runs
	// after Establish and Gate.Commit, with the committed *seal.Peer
	// (Peer.Value included) as r.Admitted. Joins
	// and lanes never invoke it or draw a new session budget.
	//
	// A shared bidirectional carrier can send parameters before its
	// first record identifies a session (OfferConfig). The listener checks
	// that Config against the carrier first. Its Shaping.Factory can pad or
	// delay that record under ShapingLimits and the implicit Lightweight
	// budget until the destination admits the payment.
	// A pending HTTP response waits for classification before sending.
	// Use BeforeActive for actions that require an admitted session.
	//
	// It returns the Config of that session, for example with a
	// peer-specific PSK or ShapingLimits. Nil keeps the base: the Config
	// OfferConfig selected, else the listener's Config. A non-nil Config
	// replaces that base in full. If parameters were offered (planned or
	// sent; r.Offered is then their Config, a copy), the returned Config
	// must agree with them, whatever shaping has delayed. Only grants may
	// differ, and only upward: a larger MaxIncomingStreams or
	// MaxIncomingUniStreams is a receive target the session raises its
	// limits to once it starts, a larger InitialConnectionReceiveWindow
	// leaves the offered grant in force; everything else advertised must
	// stay the same, and a conflict refuses the session. Settings that are
	// not advertised (receive window caps, Shaping, JoinTimeout) are free.
	// Return r.Offered, modified, to keep the parameters.
	// Joins to the session verify with its own Config. The listener-level
	// settings stay the listener's: Config.MemoryBudget must be nil. The setup
	// bounds (HandshakeTimeout, FirstRecordTimeout, PendingJoinTimeout)
	// are the listener's, fixed on the carrier's
	// arrival; change them with SetLimits. The returned HandshakeTimeout
	// must be zero and the returned ClockDomain nil or Config's. A
	// returned Config that violates that or is
	// invalid for a server session (ErrInvalidConfig), an error and a
	// panic close the carrier, counted as rejected. A *RefusalError is
	// reported to the peer as its application close. Behind parameters already
	// sent any other error is CONNECTION_REFUSED, a panic INTERNAL_ERROR. A Join to a published session takes
	// that session's JoinTimeout; a Join whose locator names a session not
	// yet published takes PendingJoinTimeout, both when it looks up the
	// locator. Other settings, including Shaping and JoinTimeout, are
	// selected here. Errors and panics are logged (Logger). The callback
	// runs synchronously under HandlePipe's context. Its duration counts
	// against the listener's HandshakeTimeout, measured from the end of
	// the last handshake phase or split pairing.
	SessionConfig func(ctx context.Context, r *SessionRequest) (*Config, error)
	// OnAbandon, when set, is called once for every new session the
	// listener took on that Accept never returns, so that the host can
	// release what it registered for it (in Gate.Commit, SessionConfig or
	// BeforeActive). A carrier becomes such a session when a secure layer
	// commits its Establish (seal: after Gate.Commit) or when its first
	// record is the client's transport parameters. The call follows a
	// refusal or failure during setup (Drain, SessionConfig, its validity or
	// funding, the session handshake, a cancellation) and the close of
	// the listener while the session waits in the Accept queue. It is
	// never called for a session Accept returned, a Join or a lane. id is
	// the identity SessionConfig would see; err is the cause. It runs outside
	// every lock on the goroutine that ends the setup (HandlePipe's, or
	// Close's), must be fast, and its panic is logged (Logger).
	OnAbandon func(id CarrierIdentity, err error)
	// InstanceID is encoded at the start of every session locator, for
	// load-balancer stickiness; random bytes fill the rest of the 16-byte
	// locator. At most MaxInstanceIDLen bytes.
	InstanceID []byte
	// Limits are the bounds SetLimits changes while the listener
	// runs; these are their initial values.
	Limits ListenerLimits
	// Backlog bounds established sessions waiting for Accept (zero: 1024).
	// A bootstrap that finds the queue full sends its transport parameters
	// and then CONNECTION_CLOSE with CONNECTION_REFUSED.
	// Establishment runs concurrently, so queue order follows publication.
	Backlog int
}

// Listener defaults that zmux itself does not recommend (the protocol
// recommends the others).
const (
	defaultMaxSuspended = 1024
	defaultBacklog      = 1024
	// The default source prefixes: an IPv4 address on its own, an IPv6
	// address to its /64.
	defaultSourcePrefixV4 = 32
	defaultSourcePrefixV6 = 64
)

// PipeWrapper transforms an inbound carrier before classification. It
// preserves the carrier's directions; it may change the framing unless it
// carried the session parameters in its own handshake. A transform that
// runs a handshake reports it through PipeHint.Setup (SetupControl).
// OfferConfig selects the parameters sent before classification,
// SessionConfig the session.
type PipeWrapper interface {
	WrapPipe(ctx context.Context, p PipeIO, hint PipeHint) (PipeIO, error)
}

// WrapPipeFunc is a function used as a PipeWrapper.
type WrapPipeFunc func(ctx context.Context, p PipeIO, hint PipeHint) (PipeIO, error)

// WrapPipe calls f.
func (f WrapPipeFunc) WrapPipe(ctx context.Context, p PipeIO, hint PipeHint) (PipeIO, error) {
	return f(ctx, p, hint)
}

func (c *Config) checkInbound() error {
	if c == nil {
		return nil
	}
	if c.MemoryBudget != nil {
		return fmt.Errorf("%w: Config.MemoryBudget is set, leave it nil and set ListenerConfig.MemoryBudget", ErrInvalidConfig)
	}
	if c.Timeouts.HandshakeTimeout != 0 {
		return fmt.Errorf("%w: Config.Timeouts.HandshakeTimeout=%v, use zero and set ListenerConfig.Limits.HandshakeTimeout", ErrInvalidConfig, c.Timeouts.HandshakeTimeout)
	}
	return nil
}

// resolve fills in listener defaults and resolves the base session config.
func (c *ListenerConfig) resolve(cc *core.Config) (ListenerConfig, error) {
	var r ListenerConfig
	if c != nil {
		r = *c
	}
	if len(r.InstanceID) > MaxInstanceIDLen {
		return r, configRange("ListenerConfig.InstanceID length", len(r.InstanceID), 0, MaxInstanceIDLen)
	}
	// A queue of Backlog pointers must have a representable byte size.
	if r.Backlog < 0 || r.Backlog > math.MaxInt/(strconv.IntSize/8) {
		return r, configRange("ListenerConfig.Backlog", r.Backlog, 0, math.MaxInt/(strconv.IntSize/8))
	}
	var err error
	if r.Limits, err = r.Limits.resolve(); err != nil {
		return r, err
	}
	if err := r.Config.checkInbound(); err != nil {
		return r, err
	}
	r.Config = r.Config.Clone()
	if *cc, err = r.Config.coreSettings(core.RoleResponder, core.RoleResponder); err != nil {
		return r, fmt.Errorf("ListenerConfig.Config: %w", err)
	}
	if v, ok := r.WrapPipe.(interface{ Validate() error }); ok {
		var validation error
		if !safeLog(nil, "WrapPipe.Validate", func() { validation = v.Validate() }) {
			return r, fmt.Errorf("%w: WrapPipe.Validate panicked", ErrInvalidConfig)
		}
		if validation != nil {
			return r, fmt.Errorf("%w: ListenerConfig.WrapPipe: %w", ErrInvalidConfig, validation)
		}
	}
	if err := r.Admission.Validate(); err != nil {
		return r, err
	}
	if r.Backlog == 0 {
		r.Backlog = defaultBacklog
	}
	return r, nil
}

// RejectInfo describes a refusal to ListenerConfig.OnReject. It includes
// failures of authentication and refusals after it, such as Gate.Commit.
type RejectInfo struct {
	// Err is the underlying error of a transform's rejection
	// (RejectError.Err), nil for a join.
	Err        error
	Src        netip.AddrPort
	Reason     string     // "unknown_locator", "unknown_suite", "auth", "pending_limit" or the like
	Profile    uint64     // 2 for a Join
	RecordMode RecordMode // the mode its Hello names
}

// RejectAction is the answer of ListenerConfig.OnReject.
type RejectAction uint8

const (
	// RejectClose closes the carrier.
	RejectClose RejectAction = iota
	// RejectStall holds the carrier, silent (ListenerConfig.OnReject says until when).
	RejectStall
)

// RejectError reports a refusal by WrapPipe. The listener passes it to
// OnReject. Its action governs silent rejection unless the client has
// authenticated and the layer has already delivered session parameters.
// In that case the action is ignored and the listener attempts a session close.
// The wrapper leaves the carrier open in both cases.
type RejectError struct {
	Err        error
	Reason     string
	Profile    uint64
	RecordMode RecordMode
}

func (e *RejectError) Error() string {
	if e.Err != nil {
		return "zmux: carrier rejected: " + e.Reason + ": " + e.Err.Error()
	}
	return "zmux: carrier rejected: " + e.Reason
}

// Unwrap returns Err.
func (e *RejectError) Unwrap() error { return e.Err }

// PipeHint is what a carrier's request said out of band (HTTP headers).
type PipeHint struct {
	// Admitted is Decision.Value of the admission that accepted the
	// carrier (nil: none). The listener sets it for WrapPipe; a value
	// passed to HandlePipe is replaced.
	Admitted any
	// Source is the carrier's client address (CarrierInfo.Source), for a
	// host that resolves it itself (zero: the address the carrier arrived
	// from). The adapters set it from TrustedProxies.
	Source netip.AddrPort
	// Pair is the Zmux-Pipe-Pair header: the pairing token of split
	// carriers; Uplink says which half this carrier is.
	// A half waits for its partner within the handshake timeout, holding
	// its slots (ListenerConfig.Limits.MaxPending, MaxPendingPerSource) until the
	// pair is complete.
	Pair   string
	Uplink bool
	// Setup is the listener's control of this carrier's setup, for a
	// transform that runs its own handshake (SetupControl). The listener
	// sets it for WrapPipe; it is nil elsewhere, and a value passed to
	// HandlePipe is ignored.
	Setup *SetupControl
}

// CarrierIdentity is what the listener knows of whom a new carrier comes
// from. It builds it once for each carrier; OfferConfig and SessionConfig
// see the same view.
type CarrierIdentity struct {
	// Info is the outer carrier as Admission saw it: Source, Peer and any
	// TLS (or QUIC) this process terminated below WrapPipe. A transform
	// never changes it; what a transform authenticates (a TLS it
	// terminates itself, seal's handshake) is Admitted.
	Info *CarrierInfo
	// Entry is Decision.Value of the admission that accepted the carrier
	// (nil: none), BootstrapAdmissionAs of the session.
	Entry any
	// Admitted is who the carrier authenticated as: the adapter.CarrierPeer of its
	// halves (seal's *seal.Peer once committed, a WrapPipe's, or a
	// directly supplied pipe's), else Entry. It is AdmittedAs of the
	// session.
	Admitted any
}

// OfferRequest is the input of ListenerConfig.OfferConfig: what is known
// of a carrier when the listener sends parameters before the carrier is
// classified.
type OfferRequest struct {
	// CarrierIdentity is the carrier so far. On a carrier whose outer
	// handshake is still running (QUIC 0.5-RTT) Info.TLS has
	// HandshakeComplete false: its ServerName and NegotiatedProtocol are
	// set, and no peer certificate is verified. Inside a secure layer's
	// handshake Admitted is still Entry, or what an ordinary layer below
	// it supplies.
	CarrierIdentity
	// Layer is what a transform's handshake proved before authentication,
	// the facts it passed to SetupControl.Offer (seal: *seal.HelloInfo);
	// nil for parameters sent on their own.
	Layer any
}

// SessionRequest is the input of ListenerConfig.SessionConfig: a carrier
// identified as a new session.
type SessionRequest struct {
	CarrierIdentity
	// Offered is a copy of the Config whose transport parameters were
	// offered (planned or sent) on this carrier, nil when none were. The
	// session's Config must agree with them (SessionConfig).
	Offered *Config
}

// Listener is the server side of zmux: it accepts sessions and the pipes
// that join them, so it is the way to serve
// clients that use multipath, resume or split carriers. Serve feeds it the
// connections of a net.Listener (TCP or TLS);
// HandlePipe feeds it any other carrier, and zmuxhttp.NewHandler HTTP carriers.
// Accept returns the sessions it started:
//
//	l, err := zmux.NewListener(&zmux.ListenerConfig{Config: cfg})
//	if err != nil {
//		return err
//	}
//	defer l.Close()
//	go l.Serve(ctx, ln)
//	for {
//		conn, err := l.Accept(ctx)
//		if err != nil {
//			return err
//		}
//		go handle(conn)
//	}
//
// A listener that took a carrier runs a goroutine until it is closed:
// call Close (or Shutdown) when done with it, as for a net.Listener.
// Close stops accepting; Shutdown also closes the accepted sessions
// gracefully. Its locks are leaves: none takes a session lock while held.
type Listener struct {
	pressureSubscriptions map[*func()]struct{}
	cfg                   ListenerConfig
	pairing               core.SplitPairing
	shutdownCtx           context.Context
	stopCtx               context.Context
	clk                   timeshim.Clock
	// lim holds the limits in effect (SetLimits); cfg keeps none.
	lim atomic.Pointer[ListenerLimits]
	// The suspended sessions in suspension order (Conn.suspPrev and
	// suspNext): the oldest first.
	suspHead, suspTail *Conn
	shutdownCancel     context.CancelFunc
	accept             []*Conn       // FIFO under mu, grows only as sessions arrive
	acceptReady        chan struct{} // one token for a nonempty queue
	done               chan struct{} // closed by Close
	drain              chan struct{} // closed by Shutdown or Close
	stopCancel         context.CancelFunc
	budget             *core.Budget
	drainReason        string
	registry           sessionRegistry
	pending            core.PendingCarriers // under pmu
	st                 listenerCounters
	suspN              int
	stallMax           time.Duration // the bound of an OnReject stall of a transform's rejection
	mu                 sync.RWMutex  // read: a new session's handoff to Accept, the checks of closed and draining
	// pmu guards the pending carriers' slots, apart from mu: every carrier
	// takes and gives back slots, so they do not wait for the session
	// registry. A leaf: nothing is locked under it, and it is never taken
	// while holding mu or a session lock. Lock order elsewhere: session
	// lock, then mu, then the registry shard; the setup gap of a bootstrap
	// (leave, enqueue) holds none.
	pmu          sync.Mutex
	suspMu       sync.Mutex // protects the global oldest-first suspension limit
	stallKey     [32]byte   // drawn by NewListener
	closed       bool       // under mu
	draining     bool       // under mu: policy for new bootstraps
	shuttingDown bool       // under mu
	queueHeld    int        // under mu: published sessions that reserved a place in accept and are not queued yet
}

// ok reports a listener NewListener made: neither nil nor the zero value.
func (l *Listener) ok() bool { return l != nil && l.budget != nil }

// ListenerStats are the counts of a listener since it was made. The
// unit is the pipe input handed to the listener: a carrier, a lane, or the two carriers of a split pipe once paired, which are one
// input (a half never paired is one of its own). Every input whose
// outcome is known is counted once, in one of the first five fields, so
// that
//
//	Sessions + Joins + Rejected + Refused + TimedOut
//
// is the number of pipe inputs whose outcome is known; SetupFailures
// counts connections that never became a pipe input. Each count is read
// on its own: relations between them hold for their final values, not in
// every snapshot.
type ListenerStats struct {
	// Sessions counts sessions started: bootstraps offered to Accept, a
	// split bootstrap once.
	Sessions uint64
	// Joins counts joins accepted into existing sessions, and lanes
	// accepted into their pipes.
	Joins uint64
	// Rejected counts invalid inputs, unknown or unauthenticated joins,
	// WrapPipe refusals (RejectError) and failed session admissions. A
	// rejection after authentication can carry a session close. Admission
	// verdicts count in Admission.
	Rejected uint64
	// Refused counts inputs refused at a limit: of the listener
	// (MaxPending and MaxPendingPerSource, the memory budget), of the session (a join
	// refused with ZMUX_PIPE_RESOURCE_LIMIT, and an Unconfirmed carrier
	// closed to make room for a newer join, which counts here and in
	// Joins only if it was Confirmed), new sessions during
	// Shutdown, or after the listener was closed.
	Refused uint64
	// TimedOut counts inputs that outlast any setup deadline, judged on the
	// listener's clock: an outer handshake (TLS, an HTTP upgrade, QUIC), also
	// one that a join sent in early data waits for, past HandshakeTimeout
	// (without an Admission; with one it counts in
	// Admission.HandshakeFailed); no first
	// record, or join, within FirstRecordTimeout; a WrapPipe or its
	// handshake past its deadline; a session handshake past
	// HandshakeTimeout (ErrHandshakeTimeout); a join past its join
	// timeout; and split halves whose other half did not arrive in time.
	TimedOut uint64
	// SetupFailures includes WrapPipe errors other than RejectError and
	// a timeout, and connections that never became pipe inputs, such as a failed
	// TLS handshake (without an Admission; with one it
	// counts in Admission.HandshakeFailed); the handshake that a join sent in
	// early data waits for, when it fails or its wait is
	// cancelled (that join is then counted nowhere else); an HTTP request
	// answered 425 (Too Early); a failed HTTP or WebSocket upgrade; or the
	// setup limit. Only failures an adapter observes count: a QUIC
	// handshake that fails inside the stack before the connection is
	// accepted is counted nowhere. Adapters with
	// their own accept loops report theirs with CountSetupFailure.
	SetupFailures uint64
	// PeakPending is the largest number of MaxPending slots held at once
	// since the listener was made. It includes stalled carriers that still
	// hold slots. Carriers that never obtained a slot are excluded.
	PeakPending uint64
	// Admission are the outcomes of ListenerConfig.Admission.
	Admission AdmissionStats
}

// listenerCounters are the ListenerStats counts, each updated with one
// atomic add when a carrier's outcome is decided and read without a lock.
type listenerCounters struct {
	adm                                                         admissionCounters
	sessions, joins, setupFailures, rejected, refused, timedOut atomic.Uint64
	pendingJoins                                                atomic.Int64 // joins waiting for a presented Locator
}

// Stats returns the listener's outcome counts and pending slot peak.
// A nil l returns zero counts.
func (l *Listener) Stats() ListenerStats {
	if !l.ok() {
		return ListenerStats{}
	}
	c := &l.st
	return ListenerStats{Sessions: c.sessions.Load(), Joins: c.joins.Load(), SetupFailures: c.setupFailures.Load(),
		Rejected: c.rejected.Load(), Refused: c.refused.Load(), TimedOut: c.timedOut.Load(),
		PeakPending: l.pending.Peak(), Admission: c.adm.snapshot()}
}

// VariantStats returns the admission outcomes by Decision.Variant, a copy
// sorted by Name. Their sums are AdmissionStats.Accepted,
// Fallback, Takeover, Stalled + StallOverflow and Closed + TooLarge, respectively.
// Takeover is recorded as the carrier enters the host callback. A nil l returns nil.
func (l *Listener) VariantStats() []VariantStat {
	if !l.ok() {
		return nil
	}
	return l.st.adm.variantStats()
}

// CountSetupFailure counts a connection that never became a pipe input
// (ListenerStats.SetupFailures). Adapters that run their own accept
// loops call it for a failed TLS handshake, a failed HTTP or WebSocket
// upgrade, or their setup limit, where they hold no Arrival; with one they
// call Arrival.HandshakeFailed, which tells a timeout from a failure. The
// listener's own serve loops count theirs. A nil l does nothing.
func (a *ListenerAdapter) CountSetupFailure() { (*Listener)(a).countSetupFailure() }

func (l *Listener) countSetupFailure() {
	if l.ok() {
		l.st.setupFailures.Add(1)
	}
}

// rejectedBy counts a carrier that ended with err before it became a
// session, join or lane.
func (l *Listener) rejectedBy(err error) {
	if !l.ok() {
		return
	}
	if _, ok := errors.AsType[*setupFailedError](err); ok {
		l.st.setupFailures.Add(1)
		return
	}
	switch {
	case errors.Is(err, errSessionSelection):
		l.st.rejected.Add(1)
	case errors.Is(err, errTimedOut), errors.Is(err, ErrHandshakeTimeout), errors.Is(err, ErrJoinTimeout):
		// Every setup deadline: the first record, a transform's or the
		// session's handshake, pairing and a join.
		l.st.timedOut.Add(1)
	case errors.Is(err, ErrMemoryBudget), errors.Is(err, ErrCarrierCapacity), errors.Is(err, errRefused),
		errors.Is(err, ErrJoinRefused), errors.Is(err, ErrJoinEvicted),
		l.stopCtx.Err() != nil && errors.Is(err, net.ErrClosed):
		l.st.refused.Add(1)
	default:
		l.st.rejected.Add(1)
	}
}

type pairResult struct {
	err    error
	paired bool
}

type pairWait struct {
	ctx      context.Context
	admitted any             // the half's admission value
	wait     *attachment     // setup and cleanup of this half
	done     chan pairResult // matching or withdrawal under the listener lock
	p        PipeIO
}

// MaxInstanceIDLen bounds ListenerConfig.InstanceID so that at least 8
// random bytes remain in the 16-byte session locator.
const MaxInstanceIDLen = 8

// NewListener returns a listener; feed it carriers with Serve, HandlePipe
// or zmuxhttp.NewHandler, and Close it when done. cfg may be nil. It checks
// the static configuration, including the server settings, shaping limits,
// Admission and WrapPipe.Validate. A direction budget callback runs and
// its result is validated only when installing the session policy.
func NewListener(cfg *ListenerConfig) (*Listener, error) {
	var cc core.Config
	r, err := cfg.resolve(&cc)
	if err != nil {
		return nil, err
	}
	r.Config.Timeouts.JoinTimeout = time.Duration(cc.JoinTimeout)
	l := &Listener{cfg: r, registry: sessionRegistry{seed: maphash.MakeSeed()},
		done: make(chan struct{}), drain: make(chan struct{})}
	l.clk = l.cfg.Config.Runtime.ClockDomain.clockSource()
	l.stopCtx, l.stopCancel = context.WithCancel(context.Background())
	l.shutdownCtx, l.shutdownCancel = context.WithCancel(l.stopCtx)
	l.accept = make([]*Conn, 0, min(defaultBacklog, l.cfg.Backlog))
	l.acceptReady = make(chan struct{}, 1)
	_, _ = rand.Read(l.stallKey[:])
	lim := l.cfg.Limits
	l.cfg.Limits = ListenerLimits{} // lim is the only live copy
	l.storeAdmissionLimits(&lim)
	if l.cfg.MemoryBudget == nil {
		l.cfg.MemoryBudget = new(MemoryBudget)
	}
	l.budget = cc.RegisterListener(l.cfg.MemoryBudget.ledger(), lim.SessionReceiveGrowthLimit)
	if a := l.cfg.Admission; a != nil {
		l.stallMax = a.r.stallMax
	} else {
		l.stallMax = defaultStallMax()
	}
	return l, nil
}

// MemoryUsed reports committed bytes across the shared budget.
func (a *ListenerAdapter) MemoryUsed() int64 {
	if !a.ok() {
		return 0
	}
	return int64(a.budget.Used())
}

// MemoryPressure reports the shared pressure state.
func (a *ListenerAdapter) MemoryPressure() bool { return a.ok() && a.budget.Pressure() }

// ChargeMemory reserves bytes before an adapter takes ownership of data.
// It reports whether the bytes fit. A negative delta releases a prior charge.
func (a *ListenerAdapter) ChargeMemory(delta int64) bool {
	if !a.ok() {
		return false
	}
	return a.budget.AdjustCarrier(delta)
}

// HasAdmission reports whether the listener runs an admission
// (ListenerConfig.Admission): an adapter that answered a carrier's request
// only once the listener took the carrier answers an admitted one at once.
func (a *ListenerAdapter) HasAdmission() bool { return a.ok() && a.cfg.Admission != nil }

// Clock is the listener's clock (Config.Runtime.ClockDomain, or the process default).
func (a *ListenerAdapter) Clock() timeshim.Clock {
	if !a.ok() {
		return timeshim.Real
	}
	return a.clk
}

// FirstRecordTimeout is the effective ListenerConfig.Limits.FirstRecordTimeout,
// the bound an adapter applies to the start of a carrier it reads itself.
func (a *ListenerAdapter) FirstRecordTimeout() time.Duration {
	if !a.ok() {
		return 0
	}
	return a.lim.Load().firstRecord()
}

// HandshakeTimeout is the effective ListenerConfig.Limits.HandshakeTimeout, the
// bound of an inbound carrier's setup that arrives now.
func (a *ListenerAdapter) HandshakeTimeout() time.Duration {
	if !a.ok() {
		return 0
	}
	return a.lim.Load().handshake()
}

// A suspension ticket identifies a particular suspension of a session.
// The session lock serializes its last validation with resume and close.
type suspension struct {
	c          *Conn
	generation uint64
}

func (t suspension) close() {
	c := t.c
	c.locked(func() {
		if c.suspGeneration == t.generation && c.s.State() == core.StateSuspended {
			c.s.CloseResumeTimeout()
		}
	})
}

func (t suspension) SuspendedBytes() (uint64, bool) {
	var n uint64
	var ok bool
	c := t.c
	c.peek(func() {
		if c.suspGeneration == t.generation && c.s.State() == core.StateSuspended {
			n, ok = c.s.NetReleasable(), true
		}
	})
	return n, ok
}
func (t suspension) CloseSuspended() {
	c := t.c
	c.locked(func() {
		if c.suspGeneration == t.generation && c.s.State() == core.StateSuspended && c.s.Config().Budget.Exhausted() {
			c.s.CloseResumeTimeout()
		}
	})
}

// Accept returns a session published by a completed bootstrap. When it
// returns successfully, the bootstrap has released both pending slots.
// Concurrent bootstraps publish in the order they complete admission.
func (l *Listener) Accept(ctx context.Context) (*Conn, error) {
	if !l.ok() {
		return nil, net.ErrClosed
	}
	select {
	case <-l.drain: // first: after Close or Shutdown, never a session
		return nil, net.ErrClosed
	default:
	}
	select {
	case <-l.acceptReady:
		l.mu.Lock()
		defer l.mu.Unlock()
		if l.closed || l.shuttingDown {
			return nil, net.ErrClosed
		}
		c := l.accept[0]
		l.accept[0] = nil
		if len(l.accept) == 1 {
			l.accept = l.accept[:0]
		} else {
			l.accept = l.accept[1:]
			l.acceptReady <- struct{}{}
		}
		c.listenerAccepted, c.onAbandon = true, nil
		return c, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.drain:
		return nil, net.ErrClosed
	}
}

// Close stops the listener at once: Accept returns net.ErrClosed, Serve
// returns net.ErrClosed and closes its net.Listener, every new carrier
// is refused, joins and resumptions included, the admissions,
// handshakes and pairing waits in progress are cancelled. It does not block; sessions already
// accepted continue, without new pipes from the listener (Shutdown ends
// them), and those still waiting for Accept are aborted.
func (l *Listener) Close() error {
	if !l.ok() {
		return net.ErrClosed
	}
	l.mu.Lock()
	if !l.closed {
		l.closed = true
		for cancel := range l.pressureSubscriptions {
			(*cancel)()
		}
		l.pressureSubscriptions = nil
		l.stopCancel()
		close(l.done)
		if !l.shuttingDown {
			close(l.drain)
		}
	}
	queued := l.accept
	l.accept = nil
	l.mu.Unlock()

	// No more publishers pass the stop cutoff. Never close a session
	// under the listener lock.
	for _, c := range queued {
		l.abandon(c)
	}
	return nil
}

// Drain refuses new sessions with CONNECTION_REFUSED and the peer-visible
// msg. Keep sensitive information out of msg. The decision is fixed at
// first-record classification, Establish commit or split pairing. Offers,
// joins, lanes and resumptions continue as usual.
func (l *Listener) Drain(msg string) {
	if !l.ok() {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.shuttingDown && !l.closed {
		l.draining, l.drainReason = true, msg
	}
}

// Undrain resumes bootstrap admission unless shutdown has started.
func (l *Listener) Undrain() {
	if !l.ok() {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.shuttingDown && !l.closed {
		l.draining, l.drainReason = false, ""
	}
}

// Shutdown permanently drains admission and refuses unaccepted sessions
// with msg. Accepted sessions shut down gracefully and can still join
// and resume until Close. Shutdown collects every accepted session result
// and returns the first failure. When ctx ends while a session still has
// open streams, Shutdown starts their ordinary close and returns ctx's
// error. ErrDrainIncomplete marks a session that ended without a
// confirmed drain, as in Conn.Shutdown.
func (l *Listener) Shutdown(ctx context.Context, code ApplicationErrorCode, msg string) error {
	if !l.ok() {
		return net.ErrClosed
	}
	l.mu.Lock()
	// Freeze the set before signalling the cutoff. Accept cannot add a
	// session here, and a peer reacting to shutdown may detach immediately.
	cs := l.registry.snapshot(true)
	if !l.shuttingDown && !l.closed {
		l.shuttingDown, l.draining, l.drainReason = true, true, msg
		l.shutdownCancel()
		close(l.drain)
	}
	queued := l.accept
	l.accept = nil
	l.mu.Unlock()
	// A publisher between registration and enqueue performs its own refusal.
	errs := make(chan error, len(cs))
	for _, c := range cs {
		if !c.listenerAccepted {
			errs <- nil
			continue
		}
		go func() { errs <- c.Shutdown(ctx, code, msg) }()
	}
	for _, c := range queued {
		l.abandon(c)
	}
	var err error
	for range cs {
		if e := <-errs; e != nil && err == nil {
			err = e
		}
	}
	_ = l.Close()
	return err
}

// Serve accepts connections from ln and hands each one to HandlePipe, in a
// goroutine of its own, as a carrier that starts or joins a session; the
// sessions it starts are returned by Accept. With an Admission, a TLS
// connection completes its handshake first, and VerdictFallback hands the
// connection to ListenerConfig.Fallback. During Shutdown new carriers are refused.
// For TLS, use ServeTLS so a deadline can
// account for ciphertext queued below TLS. A prebuilt TLS connection over
// bare TCP gets one best-effort input check.
// Serve closes ln when it returns: when ln.Accept
// fails, when ctx ends (ctx's error), or when the listener is closed
// (net.ErrClosed). Each carrier goroutine returns after HandlePipe decides its
// fate. Cancelling ctx stops pending setup. Established pipes remain with their sessions.
func (l *Listener) Serve(ctx context.Context, ln net.Listener) error {
	if !l.ok() {
		if ln != nil {
			_ = ln.Close()
		}
		return net.ErrClosed
	}
	stop := make(chan struct{})
	defer close(stop)
	labels.Go(context.Background(), "listener-serve", func() {
		select {
		case <-ctx.Done():
		case <-l.done:
		case <-stop:
		}
		_ = ln.Close()
	})
	for {
		nc, err := ln.Accept()
		if err != nil {
			switch {
			case ctx.Err() != nil:
				return ctx.Err()
			case l.isClosed():
				return net.ErrClosed
			}
			return carrierIOError(err)
		}
		labels.Go(ctx, "listener-pipe", func() { _ = l.HandlePipe(ctx, NetPipe(nc), PipeHint{}) })
	}
}

func (l *Listener) isClosed() bool {
	select {
	case <-l.done:
		return true
	default:
		return false
	}
}

var errRejected = errors.New("zmux: carrier rejected")
var errSessionSelection = errors.New("zmux: SessionConfig")

// errRefused and errTimedOut are the rejections that ListenerStats counts
// as refused and timed out.
var (
	errRefused  = fmt.Errorf("zmux: carrier refused: %w", errRejected)
	errTimedOut = fmt.Errorf("zmux: first record timeout: %w", errRejected)
	// errUnknownSuite is a join whose Suite is outside its session's set.
	errUnknownSuite = fmt.Errorf("zmux: join suite not usable in the session: %w", errRejected)
)

// HandlePipe takes ownership of p on entry. The caller must never close p,
// including when HandlePipe returns an error. It returns when the carrier
// has started or joined a session, has been refused, or Fallback has
// returned on the caller's goroutine. ctx bounds admission, classification
// and setup through handoff. Once attached, the session drives the close,
// including CONNECTION_CLOSE after a handshake failure or policy refusal.
// A nil result means bootstrap entered the backlog, a join was confirmed, or
// a lane was attached, or Fallback returned normally. Once committed, the
// setup result survives cancellation even before HandlePipe returns. I/O can outlive an
// error return, and later carrier failures are reported by the session.
//
// Classification uses the first record or the hint. The carrier
// takes a slot of its source first (hint.Source, or the remote address of
// a half: Arrive) and passes the listener's admission (Arrival.HandlePipe).
// A carrier that is not yet classified, or that joins a session and is
// not yet verified, also holds a pending slot (ListenerConfig.Limits.MaxPending).
func (l *Listener) HandlePipe(ctx context.Context, p PipeIO, hint PipeHint) error {
	p = owned(p)
	if !l.ok() {
		closePipe(p)
		return net.ErrClosed
	}
	var peer netip.AddrPort
	if !safeLog(l.cfg.Logger, "carrier peer", func() { peer = peerOf(p) }) {
		closePipe(p)
		l.countSetupFailure()
		return errRejected
	}
	a, err := l.arrive(hint.Source, peer)
	if errors.Is(err, errRefused) {
		return l.refusePending(p, unmapped(hint.Source), peer)
	}
	if err != nil {
		closePipe(p)
		return err
	}
	return a.HandlePipe(ctx, p, hint)
}

// refusePending refuses a carrier beyond the pending limits, the first check
// of an accepted carrier: it goes to the reject policy, reason "pending_limit",
// like every refusal before authentication, and is closed.
func (l *Listener) refusePending(p PipeIO, src, peer netip.AddrPort) error {
	if !src.IsValid() {
		src = unmapped(peer)
	}
	l.onReject(p, nil, RejectInfo{Reason: "pending_limit", Src: src}, RejectClose)
	closePipe(p)
	return errRefused
}

// take hands an admitted carrier, which holds slot, to the listener, or
// refuses it at once when the listener is closed,
// before it waits for anything. run then does the rest of HandlePipe; the
// slots are given back once the carrier enters a session or is closed.
func (l *Listener) take(hint PipeHint, wait *attachment) (func(context.Context) error, error) {
	p := wait.pipe
	l.mu.RLock()
	ok := l.stopCtx.Err() == nil
	l.mu.RUnlock()
	if !ok {
		closePipe(p)
		l.st.refused.Add(1)
		return nil, errRefused
	}
	return func(ctx context.Context) error {
		var err error
		if hint.Pair != "" {
			err = l.handlePair(ctx, p, hint, wait)
		} else {
			err = l.handleAdmitted(ctx, hint, wait)
		}
		return l.stopCause(err)
	}, nil
}

// awaitTicket waits for a pending ticket under the same deadline as the
// rest of the incoming Join.
func (l *Listener) awaitTicket(ctx context.Context, t *sessionTicket, deadline time.Time) ticketView {
	tm := timeshim.NewTimerAt(l.clk, deadline)
	defer tm.Stop()
	l.st.pendingJoins.Add(1)
	defer l.st.pendingJoins.Add(-1)
	return t.wait(ctx, tm.C, l.stopCtx.Done(), nil)
}

// stopCause is err for a carrier's setup that ended with the listener: a
// cancellation seen once the listener's Close began reports net.ErrClosed,
// as every other step does, whichever step saw it first (the halves of a
// split pair share that outcome, a half whose request was cancelled before
// included).
func (l *Listener) stopCause(err error) error {
	if errors.Is(err, context.Canceled) && l.stopCtx.Err() != nil {
		return net.ErrClosed
	}
	return err
}

// watchLayer interrupts a blocked wrapper when setup stops or the deadline
// of the carrier's setup phase in force passes: the phase context follows
// the transform into and out of its handshake phase. If a Reply can
// already have delivered the parameters, allow the peer to finish within
// the smaller of the remaining phase and the close bound. Only client
// authentication permits a session close.
func (l *Listener) watchLayer(setup context.Context, wait *attachment, p PipeIO, s *SetupControl) (context.Context, func()) {
	ctx, stop := wait.clock.watch(setup, l.clk)
	done := make(chan struct{})
	var fired bool
	interrupt := interruptOnCancel(ctx, func() {
		if s.grace.Load() {
			deadline, _ := wait.clock.Deadline()
			until := l.clk.Now().Add(time.Duration(core.CloseLimit))
			if deadline.Before(until) {
				until = deadline
			}
			t := timeshim.NewTimerAt(l.clk, until)
			defer t.Stop()
			select {
			case <-done:
				return
			case <-t.C:
			}
		}
		fired = true
		closePipe(p)
	})
	s.stopInterrupt = sync.OnceValue(func() bool {
		close(done)
		interrupt() // joins the interrupt before inspecting its result
		return !fired
	})
	return ctx, stop
}

// wrapPipe runs WrapPipe. An ordinary transform shares the first-record
// deadline; a handshake phase (secure Establish, a returned half's
// handshake) runs under the carrier bound and restarts the first record.
// The last successful wrapper owns cleanup even if validation fails.
func (l *Listener) wrapPipe(setup context.Context, p PipeIO, hint PipeHint, wait *attachment, s *SetupControl) (PipeIO, error) {
	wrap := l.cfg.WrapPipe
	if wrap == nil {
		return p, nil
	}
	// A successful layer can return after the interrupt has closed its
	// input. Give it halves whose Close shares the interrupt's owner.
	lower := newHalfOwner(p)
	if !releasePipe(p, lower.closeAll) {
		return PipeIO{}, net.ErrClosed
	}
	var taken sync.Once
	lower.taken = func() { taken.Do(func() { markTaken(p) }) }
	input := takeoverPipe(p, nil, lower)
	input = owned(input)
	wait.pipe = input
	s.raw, s.input, s.wrapping = p, input, true
	var q PipeIO
	var refusal *closeReason // the close of an authenticated refusal
	take := func() bool {
		return safeLog(l.cfg.Logger, "CarrierTaken", lower.taken)
	}
	// fail decides a failed transform. Diagnostic callbacks cannot change
	// an already decided refusal. Only an authenticated client is told of
	// it, after a delivered Reply or by a RefusalError; any other carrier
	// closes silently, unless OnReject stalls it.
	fail := func(err error) (PipeIO, error) {
		cancelled := wait.cancellation(setup)
		take()
		inner, authenticated := s.inner, s.dispatch == dispatchEstablish
		report := authenticated && (wait.boot.replied() || cancelled == nil && refusal != nil && refusal.app)
		rej, rejected := errors.AsType[*RejectError](err)
		expired := wait.clock.expired(l.clk.Now())
		switch {
		case rejected:
			info := RejectInfo{Profile: rej.Profile, RecordMode: rej.RecordMode, Reason: rej.Reason, Src: hint.Source, Err: rej.Err}
			action := RejectClose
			if !authenticated && rej.Profile != join.ProfileJoin {
				action = RejectStall
			}
			target := wait
			if report {
				target = nil // diagnostic only
			}
			l.onReject(wait.pipe, target, info, action)
			err = errRejected
		case expired != boundNone && (!report || refusal == nil):
			// A transform that outlasts any setup deadline, its own
			// handshake included, timed out rather than failed.
			err = expired.err()
		default:
			err = setupFailed(fmt.Errorf("zmux: WrapPipe: %w", err))
		}
		if report {
			// Keep the authenticated framing for I/O. All close paths, including
			// the linger deadline, go through the current owner.
			inner.own = wait.pipe.own
			wait.clock.endHandshake(l.clk.Now())
			o := closeOutcome(refusal, err)
			switch {
			case refusal == nil:
				o = wait.boot.failureOutcome(err, cancelled)
			case cancelled != nil:
				o.close = nil
			case refusal.app:
				o = refuseOutcome(refusal, err)
			}
			wait.boot.finish(inner, o, nil)
		}
		return PipeIO{}, err
	}
	phase, stopPhase := l.watchLayer(setup, wait, input, s)
	defer stopPhase()
	if err := phase.Err(); err != nil {
		s.stopInterrupt()
		return fail(err)
	}
	hint.Setup = s
	var wrapErr error
	callErr := hostCall(l.cfg.Logger, "ListenerConfig.WrapPipe", func() error {
		q, wrapErr = wrap.WrapPipe(phase, input, hint)
		return nil
	})
	// From here on the transform's calls change nothing.
	misuse := s.finish()
	refusal = hostRefusal(wrapErr)
	switch {
	case callErr != nil:
		refusal = &closeReason{code: wire.InternalError}
		wrapErr = callErr
	case refusal != nil:
	case wrapErr == nil && misuse != nil:
		wrapErr = misuse
	case wrapErr == nil && s.dispatch == dispatchEstablish:
		// A successful return after Authenticate commits the Establish.
		wait.clock.endHandshake(l.clk.Now())
		wait.boot.identified()
		if wait.pair == nil {
			wait.policy = l.drainPolicy()
		}
	}
	q, survived := s.handoff(q)
	if wrapErr == nil && q.R == nil && q.W == nil {
		wrapErr = errors.New("no pipe halves")
	}
	// Take the outer resources even when cancellation won. In that case
	// their lower Close is already spent, so retain the guarded halves.
	if wrapErr == nil {
		q.own = nil
		if (p.R == nil) != (q.R == nil) || (p.W == nil) != (q.W == nil) {
			wrapErr = fmt.Errorf("%w: WrapPipe changed carrier directions", ErrInvalidConfig)
			// Roll back the returned halves together with any input
			// the wrapper omitted. The input views share lower's closer.
			if q.R == nil {
				q.R = input.R
			}
			if q.W == nil {
				q.W = input.W
			}
		}
		wait.pipe = owned(q)
	} else if s.dispatch == dispatchEstablish {
		inner := s.inner
		inner.own = nil
		wait.pipe = owned(inner)
	}
	if !survived {
		return fail(context.Cause(phase))
	}
	if wrapErr != nil {
		return fail(wrapErr)
	}
	q = wait.pipe
	if !carrierio.SameHalf(unprefixed(q.R), unprefixed(p.R)) && !take() {
		return fail(errRejected)
	}
	if err := q.validate(); err != nil {
		return fail(err)
	}
	// Only an authenticated result may introduce a secure record mode.
	// Framing may change unless carried parameters bound it (checkCarried).
	if mode, secure := secureFirstMode(q); secure && s.dispatch != dispatchEstablish {
		if before, ok := secureFirstMode(p); !ok || before != mode {
			return fail(fmt.Errorf("%w: WrapPipe introduced a secure record mode without SetupControl.Authenticate", ErrInvalidConfig))
		}
	}
	if s.dispatch == dispatchEstablish {
		if q.R == nil || q.W == nil {
			return fail(fmt.Errorf("%w: Establish needs both pipe halves", ErrInvalidConfig))
		}
	} else if wait.clock.expired(l.clk.Now()) != boundNone {
		return fail(context.DeadlineExceeded)
	}
	if wait.boot.replied() {
		if err := wait.boot.checkCarried(q); err != nil {
			return fail(err)
		}
	}
	// Only newly introduced halves can still need a handshake.
	newHalves := q
	if carrierio.SameHalf(unprefixed(q.R), unprefixed(p.R)) {
		newHalves.R = nil
	}
	if carrierio.SameHalf(unprefixed(q.W), unprefixed(p.W)) {
		newHalves.W = nil
	}
	// A half that still needs its handshake enters a handshake phase.
	if pendingHandshake(newHalves) != nil || len(pendingHandshakes(newHalves)) != 0 {
		wait.clock.beginHandshake(l.clk.Now())
	}
	deadline, _ := wait.clock.Deadline()
	when, err := l.carrierHandshake(setup, newHalves, deadline, nil)
	if err != nil {
		return fail(err)
	}
	wait.clock.endHandshake(when)
	q.Carrier, q.Label, q.FateGroup = p.Carrier, p.Label, p.FateGroup
	if q.Variant == "" {
		q.Variant = p.Variant
	}
	return q, nil
}

// handleAdmitted is HandlePipe for an admitted carrier. A setup that
// returns an error without deciding its outcome ends here.
func (l *Listener) handleAdmitted(ctx context.Context, hint PipeHint, wait *attachment) error {
	wait.ctx = ctx
	setup, cancel := l.stopContext(ctx)
	defer cancel()
	bp := l.newBootstrap(wait)
	err := hostCall(l.cfg.Logger, "carrier setup", func() error {
		return l.classify(setup, hint, wait)
	})
	if err != nil {
		bp.finish(wait.pipe, bp.failureOutcome(err, wait.cancellation(setup)), nil)
		// A Join or lane that failed leaves its carrier to this close.
		if wait.rollback() {
			closePipe(wait.pipe)
		}
	}
	bp.dispose()
	wait.boot = nil
	wait.ctx = nil
	wait.parentsEnded = nil
	wait.pipe = PipeIO{}
	if err == nil {
		wait.leave()
	}
	return err
}

func (l *Listener) classify(ctx context.Context, hint PipeHint, wait *attachment) error {
	started := l.clk.Now()
	bp := wait.boot
	var flight core.ReaderFlight
	if wait.pipe.R != nil && !flight.Classify(l.budget, classificationSpace) {
		return ErrMemoryBudget
	}
	wait.classification = &flight
	defer func() { wait.classification = nil; flight.Release() }()
	wait.identity = identitySource{source: hint.Source, entry: hint.Admitted}
	preSend := func() error { return bp.sendShared(ctx, wait) }
	if wait.clock.current() < clockFirst {
		var early func() error
		if l.cfg.WrapPipe == nil && wait.pipe.R != nil && wait.pipe.W != nil && wait.head == nil {
			if _, secure := secureFirstMode(wait.pipe); !secure {
				early = preSend
			}
		}
		if err := l.awaitHandshake(ctx, wait, early); err != nil {
			return err
		}
	}
	wait.identity.info = l.carrierInfo(wait.pipe, hint.Source)
	s := &SetupControl{l: l, wait: wait, ctx: ctx}
	// A caller can supply an already established first pipe directly.
	if _, secured := secureFirstMode(wait.pipe); secured && l.cfg.WrapPipe == nil {
		s.Authenticate(wait.pipe)
		if wait.pair == nil {
			wait.policy = l.drainPolicy()
		}
	}
	p, err := l.wrapPipe(ctx, wait.pipe, hint, wait, s)
	kind := s.dispatch
	if log := l.cfg.Logger; log != nil && l.cfg.WrapPipe != nil {
		log.DebugContext(ctx, "zmux: carrier transform completed", "elapsed", l.clk.Now().Sub(started), "error", err)
	}
	if err != nil {
		if bp.phase < bootIdentified {
			bp.finish(wait.pipe, silentOutcome(err), nil)
		}
		return err
	}
	wait.pipe = p
	var admitted any
	establish := func() error {
		id := l.identity(wait)
		admitted = id.Admitted
		return bp.establish(ctx, wait, id)
	}
	switch kind {
	case dispatchExisting:
		// A Join or lane uses the session identified by its first record.
	case dispatchEstablish:
		if p.R == nil || p.W == nil {
			return errRejected
		}
		if err := establish(); err != nil {
			return err
		}
		wait.clock.awaitFirst()
	case dispatchShared:
		if _, secured := secureFirstMode(p); !secured && wait.head == nil && p.R != nil && p.W != nil && (!bp.proposed || l.cfg.WrapPipe != nil) {
			if err := preSend(); err != nil {
				err = l.preSendError(ctx, wait, err)
				bp.finish(p, silentOutcome(err), nil)
				return err
			}
		}
	}
	deadline, bound := wait.clock.Deadline()
	stop := l.stopCtx
	if kind == dispatchEstablish {
		// This is already a new session. Shutdown can interrupt its first read.
		stop = l.shutdownCtx
	}
	first, cls, err := readFirstWithin(ctx, stop, l.clk, deadline, bound.err(), p, kind, bp)
	if err != nil {
		if log := l.cfg.Logger; log != nil {
			log.DebugContext(ctx, "zmux: first carrier record rejected", "elapsed", l.clk.Now().Sub(started), "error", err)
		}
		return err
	}
	defer first.release()
	var classified time.Time
	if cls == core.ClassJoin {
		classified = l.clk.Now()
	} else if cls == core.ClassSession && kind == dispatchShared && wait.pair == nil {
		wait.policy = l.drainPolicy()
	}
	if log := l.cfg.Logger; log != nil {
		log.DebugContext(ctx, "zmux: first carrier record classified", "elapsed", l.clk.Now().Sub(started), "class", cls)
	}
	if (cls == core.ClassSession || cls == core.ClassJoin) && (p.R == nil || p.W == nil) {
		return errRejected
	}
	if cls == core.ClassJoin || cls == core.ClassLane {
		if err := wait.cancellation(ctx); err != nil {
			return err
		}
		if cls == core.ClassLane {
			if err := bp.awaitWrite(ctx); err != nil {
				bp.finish(p, silentOutcome(err), nil)
				return err
			}
		}
		// The Join or lane owns the carrier and counts its result.
		bp.finish(p, setupOutcome{kind: setupHandoff}, nil)
	}
	if cls == core.ClassSession {
		if kind == dispatchShared {
			if err := establish(); err != nil {
				return err
			}
		}
		if !safeLog(l.cfg.Logger, "CarrierTaken", func() { markTaken(p) }) {
			bp.finish(p, closeOutcome(&closeReason{code: wire.InternalError}, errRejected), nil)
			return errRejected
		}
	}
	// A provisional session owns the writer until setupCore adopts it or
	// sends the close. Cancellation must not close underneath it.
	if cls != core.ClassSession || bp.phase != bootInstalled {
		stop := wait.watch(ctx, p)
		defer stop()
	}
	switch cls {
	case core.ClassSession:
		wait.pipe = first.replay(p)
		return l.startSession(ctx, wait.pipe, admitted, hint.Admitted, wait)
	case core.ClassJoin:
		if p.Framing == FramingRecords {
			p = withMessageEnd(p, first.message.end)
		} else {
			p = withBytePrefix(p, nil, 0, first.prefixEnd())
		}
		return l.join(ctx, p, first.takeBytes(), hint, wait, classified)
	case core.ClassLane:
		return handleLane(ctx, l, first.replay(p), first.laneBody, wait)
	case core.ClassMore, core.ClassReject:
	}
	bp.finish(p, closeOutcome(nil, errRejected), nil)
	return errRejected
}

// carrierHandshake drives active handshakes and waits for all asynchronous
// halves under one deadline. Only a plain bootstrap can pre-send parameters.
func (l *Listener) carrierHandshake(ctx context.Context, p PipeIO, limit time.Time, preSend func() error) (time.Time, error) {
	active := pendingHandshake(p)
	if active != nil || len(pendingHandshakes(p)) != 0 {
		hctx, cancel := timeshim.WithDeadline(ctx, l.clk, limit)
		defer cancel()
		if err := carrierio.CheckDeadline(hctx, l.clk); err != nil {
			return time.Time{}, err
		}
		if active != nil {
			if err := hostCall(l.cfg.Logger, "HandshakeContext", func() error { return active(hctx) }); err != nil {
				return time.Time{}, err
			}
			if err := carrierio.CheckDeadline(hctx, l.clk); err != nil {
				return time.Time{}, err
			}
		}
		if preSend != nil && len(pendingHandshakes(p)) != 0 {
			if err := preSend(); err != nil {
				return time.Time{}, err
			}
		}
		if err := awaitCarrierHandshake(hctx, p); err != nil {
			return time.Time{}, err
		}
		ctx = hctx
	}
	// The same sample that admits completion starts the following phase,
	// including when an adapter hands off an already completed carrier.
	now := l.clk.Now()
	if err := context.Cause(ctx); err != nil {
		return now, err
	}
	if !now.Before(limit) {
		return now, context.DeadlineExceeded
	}
	return now, nil
}

// awaitHandshake completes the outer handshake of a carrier that no
// admission decides any more, its arrival accepted, and starts its first
// record on completion. A failure ends the setup silently.
func (l *Listener) awaitHandshake(ctx context.Context, wait *attachment, preSend func() error) error {
	wait.clock.decided()
	limit, _ := wait.clock.Deadline()
	when, err := l.carrierHandshake(ctx, wait.pipe, limit, preSend)
	if err == nil && !wait.clock.outerComplete(when) {
		err = context.DeadlineExceeded
	}
	if err != nil {
		err = l.preSendError(ctx, wait, err)
		wait.boot.finish(wait.pipe, silentOutcome(err), nil)
	}
	return err
}

// preSendError classifies a failure before the first record: a refused
// OfferConfig selection, a setup deadline that passed on the listener's
// clock, whatever error the carrier reported for it, else a carrier that
// never became a pipe input.
func (l *Listener) preSendError(ctx context.Context, wait *attachment, err error) error {
	if errors.Is(err, errOfferSelection) {
		return err
	}
	if wait.cancellation(ctx) == nil {
		if expired := wait.clock.expired(l.clk.Now()); expired != boundNone {
			return expired.err()
		}
	}
	return setupFailed(err)
}

// readFirstWithin reads the first record until deadline on clk, whose
// expiry reports timeout. Cancellation and listener stop also abandon the
// carrier. Any failure finishes the setup.
func readFirstWithin(ctx, stop context.Context, clk timeshim.Clock, deadline time.Time, timeout error, p PipeIO, kind setupDispatch, bp *bootstrap) (firstInput, core.Class, error) {
	if !clk.Now().Before(deadline) {
		bp.finish(p, bp.lapseOutcome(timeout), nil)
		return firstInput{}, core.ClassReject, timeout
	}
	readDone := make(chan struct{})
	var mu sync.Mutex // orders an abandonment before the reader's decision
	var abandoned chan struct{}
	taken := false // the reader decided: a later abandonment is too late
	abandon := func(err func() error) func() {
		return func() {
			why := err()
			if !clk.Now().Before(deadline) {
				why = timeout
			}
			mu.Lock()
			defer mu.Unlock()
			if taken || !bp.decide(bp.lapseOutcome(why)) {
				return
			}
			// Closing may wait for another clock tick (writer or linger).
			// Never block the clock callback that published abandonment.
			done := make(chan struct{})
			abandoned = done
			go func() {
				defer close(done)
				bp.finish(p, setupOutcome{}, readDone)
			}()
		}
	}
	t := timeshim.AfterFuncAt(clk, deadline, abandon(func() error { return timeout }))
	stopCtx := context.AfterFunc(ctx, abandon(ctx.Err))
	stopListener := context.AfterFunc(stop, abandon(func() error { return net.ErrClosed }))
	var b firstInput
	var cls core.Class
	err := hostCall(nil, "first record", func() error { var e error; b, cls, e = readFirstRecord(p, kind); return e })
	// Publish the read before timer cleanup, which may itself run a queued expiry.
	mu.Lock()
	taken = true
	if !clk.Now().Before(deadline) {
		bp.decide(bp.lapseOutcome(timeout))
	}
	mu.Unlock()
	close(readDone)
	t.Stop()
	stopCtx()
	stopListener()
	switch {
	case errors.Is(err, errFirstProtocol), errors.Is(err, ErrMessageTooLarge):
		// A protocol error in the first record of a new session: its
		// parameters, then the close.
		bp.decide(refuseOutcome(&closeReason{code: wire.ProtocolViolation}, err))
	case err != nil:
		if tlsSetupFailed(p) {
			err = setupFailed(err)
		}
		bp.decide(closeOutcome(nil, err))
	}
	if o := bp.decided(); o.kind != 0 {
		if abandoned != nil {
			// Join the abandonment so that caller cleanup cannot close
			// the carrier while it delivers the refusal or drains input.
			<-abandoned
		}
		bp.finish(p, o, nil)
		b.release()
		return firstInput{}, core.ClassReject, o.err
	}
	return b, cls, nil
}

type firstInput struct {
	prefix   *bytePrefix
	joinUnit []byte
	message  ReceivedMessage
	laneBody wire.Parts
}

func (f *firstInput) release() {
	f.prefix.release()
	f.message.Release()
}

func (f *firstInput) prefixEnd() error {
	p := f.prefix
	for p != nil && p.next != nil {
		p = p.next
	}
	if p != nil {
		return p.end
	}
	return nil
}

func (f *firstInput) replay(p PipeIO) PipeIO {
	if f.message.span.Buf != nil {
		m := f.message
		f.message = ReceivedMessage{}
		return withFirstMessage(p, m)
	}
	x := f.prefix
	f.prefix = nil
	return withOwnedPrefix(p, x)
}

func (f *firstInput) takeBytes() []byte {
	if f.message.span.Buf != nil {
		return f.message.TakeBytes()
	}
	return f.joinUnit
}

// firstReadChunk is the size of readFirstRecord's reads.
const firstReadChunk = 512

// MaxUntakenRead bounds what the listener reads of a byte-stream carrier
// before it is classified: a whole record of MaxRecordSize with its
// length, and one read beyond. A adapter.CarrierTaker keeps at most this much.
const MaxUntakenRead = MaxRecordSize + 8 + firstReadChunk

// markTaken tells p's receiving half, through its views, that the
// listener took the carrier: a session, a join or a lane attaches it.
func markTaken(p PipeIO) {
	if t, ok := p.R.(adapter.CarrierTaker); ok {
		t.CarrierTaken()
	}
}

var errFirstProtocol = fmt.Errorf("zmux: invalid first record: %w", errRejected)

// A prefix that contradicts a completed Establish is conclusive. Do not
// wait for the rest of a Join Hello or lane header.
func firstConflict(kind setupDispatch, cls core.Class) bool {
	return cls == core.ClassReject || kind == dispatchExisting && cls == core.ClassSession ||
		kind == dispatchEstablish && cls != core.ClassMore && cls != core.ClassSession
}

// readFirstRecord reads a carrier's first record.
func readFirstRecord(p PipeIO, kind setupDispatch) (firstInput, core.Class, error) {
	if p.R == nil {
		return firstInput{}, core.ClassReject, errRejected
	}
	if p.Framing == FramingRecords {
		m, err := readMessage(p.R, MaxRecordSize)
		if err != nil {
			return firstInput{}, core.ClassReject, err
		}
		b := m.Bytes()
		cls := core.ClassifyMessage(b, MaxRecordSize)
		if firstConflict(kind, cls) || cls == core.ClassMore {
			m.Release()
			return firstInput{}, core.ClassReject, errFirstProtocol
		}
		return firstInput{laneBody: wire.Parts{Head: b}, message: m}, cls, nil
	}
	var head, last, fill *bytePrefix
	defer func() { head.release() }()
	var spans core.ReceiveSpans
	add := func(x *bytePrefix) {
		if last == nil {
			head = x
		} else {
			last.next = x
		}
		last = x
		spans.Append(x.view, false)
	}
	for {
		var err error
		if x := takeBytePrefix(p.R); x != nil {
			add(x)
			err = x.end
		} else {
			size := min(firstReadChunk, MaxUntakenRead-spans.Len())
			if size <= 0 {
				return firstInput{}, core.ClassReject, errRejected
			}
			fresh := fill == nil || fill.view.End == len(fill.view.Buf.B)
			if fresh {
				capacity := firstReadChunk
				if spans.Len() > 0 {
					capacity = MaxUntakenRead - spans.Len()
				}
				fill = &bytePrefix{view: core.GetRecvBuf(capacity).Span(0, 0)}
				add(fill)
			}
			v := &fill.view
			size = min(size, len(v.Buf.B)-v.End)
			n, e := p.R.Read(v.Buf.B[v.End : v.End+size : v.End+size])
			if n < 0 || n > size {
				return firstInput{}, core.ClassReject, errRejected
			}
			v.End += n
			fill.end, err = e, e
			if n > 0 {
				if v.End == n {
					spans.Append(*v, false)
				} else {
					spans.Extend(n)
				}
			}
		}
		b := spans.Input().Bytes()
		cls, rl := core.ClassifyParts(b, MaxRecordSize)
		switch {
		case firstConflict(kind, cls):
			return firstInput{}, cls, errFirstProtocol
		case cls == core.ClassJoin:
			// A joiner sends nothing after a Hello until it has the Reply.
			unit := b.Contiguous()
			if unit == nil {
				unit = b.AppendTo(nil)
			}
			if _, _, e := join.ParseHelloExact(unit, join.Stream); p.W == nil || !errors.Is(e, join.ErrIncomplete) {
				f := firstInput{joinUnit: unit, prefix: head}
				head = nil
				return f, cls, nil // the parser's verdict is the listener's to act on
			}
		case cls != core.ClassMore && rl > 0:
			f := firstInput{prefix: head}
			if cls == core.ClassLane {
				_, n := b.Varint()
				f.laneBody = b.Slice(n, rl)
			}
			head = nil
			return f, cls, nil
		}
		if err != nil {
			return firstInput{}, core.ClassReject, err
		}
	}
}

func (l *Listener) pipeAttachedLocked(c *Conn, id uint64, end *pipeEnd) {
	if cb := l.cfg.OnPipeAttached; cb != nil {
		p := &Pipe{c: c, id: id, end: end}
		go func() {
			c.peek(func() {})
			safeLog(l.cfg.Logger, "ListenerConfig.OnPipeAttached", func() { cb(c, p) })
		}()
	}
}

// KnownJoin reports, for use in Admission.Decide, whether prefix begins a
// Join Hello (the first byte of a join) whose Locator names a session of l
// at this moment. A prefix that is not a Join, or is malformed (a suite this
// process does not have, reserved mode bits, a zero Locator length), gives
// false, 0.
// When prefix ends before the Locator and the nonce that follows it (the
// head of the Hello), need is the total prefix length required, to
// return as Decision.Need with VerdictMore; Admission.MaxPeek must allow
// it: at most 259 bytes plus the suite's nonce length (32 for the suites
// defined), 291 in all. On a message-framed carrier the prefix is the whole
// message and need > 0 means it is too short.
//
// The answer is advisory: the join still authenticates, and a session that
// ended meanwhile gets OnReject as for any unknown Locator. l.mu is held
// for the lookup only.
func (a *ListenerAdapter) KnownJoin(prefix []byte) (known bool, need int) {
	l := (*Listener)(a)
	if !l.ok() {
		return false, 0
	}
	if !join.IsHello(prefix) {
		return false, 0
	}
	h, n, err := join.ParseHelloHead(prefix, join.Stream)
	if errors.Is(err, join.ErrIncomplete) {
		return false, n
	}
	if err != nil {
		return false, 0
	}
	ok := l.registry.lookup(string(h.Locator)) != nil
	return ok, 0
}

// joinReason applies the same precedence before a Join has an authorized
// outcome. Waking from a pending locator or a parameter write decides nothing.
func (a *attachment) joinReason(ctx context.Context, deadline time.Time, err error) error {
	if stopped := a.cancellation(ctx); stopped != nil {
		return stopped
	}
	if errors.Is(err, errTimedOut) || !a.listener.clk.Now().Before(deadline) {
		return ErrJoinTimeout
	}
	return err
}

// join runs the acceptor's side of a Hello. The carrier keeps its
// pending slot until it is Confirmed.
func (l *Listener) join(ctx context.Context, p PipeIO, b []byte, hint PipeHint, wait *attachment, classified time.Time) error {
	jf := join.Stream
	if p.Framing == FramingRecords {
		jf = join.Message
	}
	reject := func(mode RecordMode, reason string, cause error) error {
		l.rejectedBy(cause)
		l.onReject(p, wait, RejectInfo{Profile: join.ProfileJoin, RecordMode: mode, Reason: reason, Src: hint.Source}, RejectClose)
		return cause
	}
	h, _, err := join.ParseHelloExact(b, jf)
	var t *sessionTicket
	tv := ticketView{state: ticketDropped}
	if err == nil {
		if t = l.registry.joinTarget(string(h.Locator)); t != nil {
			tv = t.state()
		}
	}
	// A published session bounds its joins; a locator of a session not
	// yet published is bounded by the listener.
	timeout := l.cfg.Config.Timeouts.JoinTimeout
	switch tv.state {
	case ticketPublished:
		timeout = tv.conn.cfg.joinTimeout()
	case ticketPending:
		timeout = wait.lim.pendingJoin()
	default:
	}
	wait.clock.enterJoin(classified.Add(timeout))
	deadline, _ := wait.clock.Deadline()
	// Nothing of the Join can precede the provisional parameters.
	if err := wait.joinReason(ctx, deadline, wait.boot.awaitWrite(ctx)); err != nil {
		closePipe(p)
		l.rejectedBy(err)
		return err
	}
	if errors.Is(err, join.ErrUnknownSuite) {
		return reject(0, "unknown_suite", errUnknownSuite)
	}
	if err != nil {
		return reject(0, "malformed", errRejected)
	}
	if tv.state == ticketPending {
		tv = l.awaitTicket(ctx, t, deadline)
	}
	if err := wait.joinReason(ctx, deadline, nil); err != nil {
		closePipe(p)
		l.rejectedBy(err)
		return err
	}
	switch tv.state {
	case ticketPublished:
	case ticketRefused:
		closePipe(p)
		l.rejectedBy(tv.err)
		return tv.err
	default:
		return reject(RecordMode(h.Mode), "unknown_locator", errRejected)
	}
	// Closing the listener ends the handshake, not an attached pipe.
	err = tv.conn.acceptHello(ctx, p, h, hint.Admitted, wait, deadline)
	if err != nil {
		if errors.Is(err, ErrMemoryBudget) {
			return reject(RecordMode(h.Mode), "memory_pressure", err)
		}
		if errors.Is(err, errUnknownSuite) {
			return reject(RecordMode(h.Mode), "unknown_suite", err)
		}
		if errors.Is(err, ErrJoinAuthorizationChanged) && !errors.Is(err, errRefused) {
			return reject(RecordMode(h.Mode), "authorization_changed", err)
		}
		if errors.Is(err, errJoinDenied) {
			return reject(RecordMode(h.Mode), "denied", err)
		}
		if errors.Is(err, errRejected) && !errors.Is(err, errRefused) {
			return reject(RecordMode(h.Mode), "auth", err)
		}
		if errors.Is(err, errRefusalSent) {
			l.lingerClose(ctx, p)
		} else {
			closePipe(p)
		}
		l.rejectedBy(err)
		return err
	}
	l.st.joins.Add(1)
	return nil
}

// joinLinger bounds how long a carrier that carried a refusal is read
// after its write side ended: the carrier linger bound.
const joinLinger = carrierio.MaxLinger

// lingerClose closes a carrier whose last write the peer must read: it
// ends the write side gracefully (TCP FIN, TLS close_notify) and reads and
// discards what the peer still sends until the peer ends it, joinLinger
// passes or the listener stops, so that unread data does not turn the
// close into a reset that destroys the write at the peer. A carrier without a half-close is closed after the reads.
func (l *Listener) lingerClose(ctx context.Context, p PipeIO) {
	ctx, cancel := l.stopContext(ctx)
	defer cancel()
	ctx, cancelT := timeshim.WithTimeout(ctx, l.clk, joinLinger)
	defer cancelT()
	// A blocked half-close or read ends with the carrier.
	stop := interruptOnCancel(ctx, func() { closePipe(p) })
	defer stop()
	if cw, ok := p.W.(adapter.CloseWriter); ok {
		_ = cw.CloseWrite()
	}
	if p.R != nil {
		discard(p.R)
	}
	closePipe(p)
}

// onReject decides the response to a rejected carrier, OnReject or the
// default (RejectStall for an Establish refused before authentication,
// RejectClose otherwise), and stalls it if so. The
// caller closes p.
func (l *Listener) onReject(p PipeIO, wait *attachment, info RejectInfo, act RejectAction) {
	rejected := l.clk.Now() // the time OnReject takes does not extend the stall
	if f := l.cfg.OnReject; f != nil && !safeLog(l.cfg.Logger, "ListenerConfig.OnReject", func() { act = f(info) }) {
		act = RejectClose
	}
	if act == RejectStall && wait != nil {
		l.stall(wait.ctx, p, wait, info, rejected)
	}
}

// stall holds a rejected carrier, silent, in a stall slot of its source:
// a source whose share of stalled carriers is full has it closed at once,
// whatever the reason. A rejected join ends at the join timeout of the
// listener's Config, whether or not it named a session, counted from the
// rejection; a transform's rejection at the handshake timeout, at most the
// listener's stall bound (Admission.StallMax; without one drawn when the
// listener was made).
func (l *Listener) stall(ctx context.Context, p PipeIO, wait *attachment, info RejectInfo, rejected time.Time) {
	if wait == nil {
		return
	}
	markTaken(p)
	deadline := rejected.Add(l.cfg.Config.Timeouts.JoinTimeout)
	if info.Profile != join.ProfileJoin {
		deadline = earlierDeadline(rejected.Add(l.stallMax), wait.clock.carrierDeadline())
	}
	wait.stall(ctx, deadline, nil, true, func(ctx context.Context) { <-ctx.Done(); closePipe(p) })
}

// sessionSuspended records a suspension and returns the sessions to close
// beyond MaxSuspended (closed by the caller outside every lock).
func (l *Listener) sessionSuspended(c *Conn) []suspension {
	l.suspMu.Lock()
	defer l.suspMu.Unlock()
	l.dropSuspended(c)
	c.suspGeneration++
	c.inSusp.Store(true)
	c.suspPrev, c.suspNext = l.suspTail, nil
	if l.suspTail == nil {
		l.suspHead = c
	} else {
		l.suspTail.suspNext = c
	}
	l.suspTail = c
	l.suspN++
	return l.trimSuspended()
}

// trimSuspended drops the longest-suspended sessions beyond MaxSuspended
// and returns them, for the caller to close outside every lock. Under suspMu.
func (l *Listener) trimSuspended() []suspension {
	var over []suspension
	for l.suspN > l.lim.Load().MaxSuspended {
		old := l.suspHead
		l.dropSuspended(old)
		over = append(over, suspension{old, old.suspGeneration})
	}
	return over
}

func (l *Listener) sessionResumed(c *Conn) {
	l.suspMu.Lock()
	defer l.suspMu.Unlock()
	l.dropSuspended(c)
}

func (l *Listener) dropSuspended(c *Conn) {
	if !c.inSusp.Load() {
		return
	}
	if c.suspPrev == nil {
		l.suspHead = c.suspNext
	} else {
		c.suspPrev.suspNext = c.suspNext
	}
	if c.suspNext == nil {
		l.suspTail = c.suspPrev
	} else {
		c.suspNext.suspPrev = c.suspPrev
	}
	c.inSusp.Store(false)
	c.suspPrev, c.suspNext = nil, nil
	l.suspN--
}

// ---- split bootstrap ----

// The half holds its slots until the pair is complete, and the pair goes
// on with those of the half that completed it; release gives them back.
func (l *Listener) handlePair(ctx context.Context, p PipeIO, hint PipeHint, wait *attachment) error {
	reject := func() error {
		closePipe(p)
		l.st.rejected.Add(1)
		return errRejected
	}
	var t [16]byte
	readOnly := p.R != nil && p.W == nil
	writeOnly := p.W != nil && p.R == nil
	if len(hint.Pair) != base64.RawURLEncoding.EncodedLen(len(t)) || hint.Uplink && !readOnly || !hint.Uplink && !writeOnly {
		return reject()
	}
	n, err := base64.RawURLEncoding.Strict().Decode(t[:], []byte(hint.Pair))
	if err != nil || n != len(t) {
		return reject()
	}
	// A half is paired only once its own handshake is complete; until then
	// it holds no unpaired slot.
	if wait.clock.current() < clockFirst {
		setup, cancel := l.stopContext(ctx)
		err := l.awaitHandshake(setup, wait, nil)
		cancel()
		if err != nil {
			return err
		}
	}
	me := &pairWait{ctx: ctx, p: p, admitted: hint.Admitted, wait: wait, done: make(chan pairResult, 1)}
	l.mu.Lock()
	now := l.clk.Now()
	wait.clock.awaitPartner(now)
	if old, ok := l.pairing.Waiting(t).(*pairWait); ok {
		l.expirePairLocked(t, old, now)
	}
	if err := wait.cancellation(ctx); err != nil {
		l.mu.Unlock()
		closePipe(p)
		l.rejectedBy(err)
		return err
	}
	res, partner := l.pairing.Offer(t, hint.Uplink, me)
	if res == core.PairDone {
		other := partner.(*pairWait)
		wait.clock.pair(&other.wait.clock, now)
		wait.policy = drainPolicy{l.drainReason, l.draining}
	}
	l.mu.Unlock()
	switch res {
	case core.PairReject:
		return reject()
	case core.PairWait:
		deadline, _ := wait.clock.Deadline()
		timer := timeshim.NewTimerAt(l.clk, deadline)
		defer timer.Stop()
		var result pairResult
		select {
		case result = <-me.done:
		case <-timer.C:
		case <-ctx.Done():
		case <-l.stopCtx.Done():
		}
		if !result.paired && result.err == nil {
			l.mu.Lock()
			l.expirePairLocked(t, me, l.clk.Now())
			l.mu.Unlock()
			result = <-me.done
		}
		if !result.paired {
			closePipe(p)
			l.rejectedBy(result.err)
		}
		return result.err
	case core.PairDone:
	}
	other := partner.(*pairWait)
	mePrincipal, meBound := me.admitted.(carrierio.BoundPrefixPrincipal)
	otherPrincipal, otherBound := other.admitted.(carrierio.BoundPrefixPrincipal)
	if p.Framing != other.p.Framing || meBound != otherBound || mePrincipal != otherPrincipal {
		closePipe(other.p)
		err := reject()
		l.mu.Lock()
		l.pairing.Forget(t)
		l.mu.Unlock()
		other.done <- pairResult{err: err, paired: true}
		return err
	}
	other.wait.pipe = PipeIO{}
	other.wait.leave() // The pair keeps the completing half's slots.
	up, down, admitted := p, other.p, hint.Admitted
	if !hint.Uplink {
		up, down, admitted = other.p, p, other.admitted
	}
	// up and down are named for the peer: this end writes on down. What describes the
	// write is the writing half's.
	both := owned(PipeIO{R: up.R, W: down.W, Framing: up.Framing, Label: up.Label, Carrier: up.Carrier, FateGroup: up.FateGroup,
		ReceiveSource: up.ReceiveSource, SendSource: down.SendSource, HandshakeWrites: down.HandshakeWrites,
		WriteOverhead: down.WriteOverhead, MaxRecord: down.MaxRecord, Variant: up.Variant})
	// Once paired, neither individual request can cancel the combined setup.
	first, second := other.ctx, ctx
	ctx, cancel := l.stopContext(context.WithoutCancel(second))
	abandon := func() {
		if first.Err() != nil && second.Err() != nil {
			cancel()
		}
	}
	stopFirst := context.AfterFunc(first, abandon)
	stopSecond := context.AfterFunc(second, abandon)
	unlink := func() { stopFirst(); stopSecond(); cancel() }
	abandon()
	inner := PipeHint{Admitted: admitted, Source: hint.Source}
	partnerOwner := other.wait
	// The driver is reserved by the completing attachment. Each half
	// contributes one reference, released only after its own request
	// tail and all exclusive work have ended.
	pair := newAttachment(l, other.wait.done != nil || wait.done != nil)
	pair.refs.Store(2) // initialized before either half can release it
	pair.onEnd = func() { l.mu.Lock(); l.pairing.Forget(t); l.mu.Unlock() }
	partnerOwner.pair, wait.pair = pair, pair
	if firstHead := partnerOwner.head; firstHead != nil {
		secondHead := wait.head
		wait.head = func(ctx context.Context) error {
			if err := firstHead(ctx); err != nil {
				return err
			}
			if secondHead != nil {
				return secondHead(ctx)
			}
			return nil
		}
		partnerOwner.head = nil
	}
	partnerOwner.onEnd, wait.onEnd = pair.release, pair.release
	wait.parentsEnded = func() bool { return first.Err() != nil && second.Err() != nil }
	wait.pipe = both
	err = l.handleAdmitted(ctx, inner, wait)
	if wait.state.Load() == setupStalled {
		wait.onEnd = func() { unlink(); pair.release() }
	} else {
		unlink()
	}
	other.done <- pairResult{err: err, paired: true}
	return err
}

// expirePairLocked arbitrates the timer and a competing arrival under mu.
// Withdrawal leaves physical cleanup with the waiting half.
func (l *Listener) expirePairLocked(token [16]byte, w *pairWait, now time.Time) {
	err := w.wait.cancellation(w.ctx)
	if w.wait.clock.expired(now) != boundNone {
		err = errTimedOut
	}
	if err != nil && l.pairing.Withdraw(token, w) {
		w.done <- pairResult{err: err}
	}
}

// ---- helpers ----

func withPrefix(p PipeIO, first []byte) PipeIO {
	if len(first) == 0 {
		return p
	}
	if p.Framing == FramingRecords {
		return withFirstMessage(p, OwnMessage(first))
	}
	return withBytePrefix(p, first, 0, nil)
}

func withBytePrefix(p PipeIO, owned []byte, used int, end error) PipeIO {
	if used == len(owned) && end == nil {
		return p
	}
	first := &bytePrefix{end: end}
	if used < len(owned) {
		first.view = core.NewBuf(owned).Span(used, len(owned))
	}
	return withOwnedPrefix(p, first)
}

func withOwnedPrefix(p PipeIO, first *bytePrefix) PipeIO {
	if first == nil {
		return p
	}
	r := &prefixReader{halfCaps: viewOf(p.R), r: prefixLower(p)}
	r.first.Store(first)
	p.R = r
	return p
}

func withFirstMessage(p PipeIO, first ReceivedMessage) PipeIO {
	r := prefixLower(p)
	v := &prefixMessages{halfCaps: viewOf(r), r: r}
	v.first.Store(&first)
	p.R = v
	return p
}

func withMessageEnd(p PipeIO, end error) PipeIO {
	if end != nil {
		return withFirstMessage(p, ReceivedMessage{end: end})
	}
	return p
}

func prefixLower(p PipeIO) io.ReadCloser {
	if carrierio.SameHalf(p.R, p.W) {
		return readOnly{halfCaps: viewOf(p.R), r: p.R}
	}
	return p.R
}

// halfReportsFailure reports whether h is a adapter.FailureReporter that reports.
func halfReportsFailure(h any) bool {
	f, ok := h.(adapter.FailureReporter)
	return ok && f.ReportsFailure()
}

// tlsSetupFailed reports whether p is a TLS connection whose handshake did
// not complete: the read failed below the carrier.
func tlsSetupFailed(p PipeIO) bool {
	switch c := unprefixed(p.R).(type) {
	case *tls.Conn:
		return !c.ConnectionState().HandshakeComplete
	case *secureTLSConn:
		return !c.ConnectionState().HandshakeComplete
	}
	return false
}
