package zmux

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/setting"
	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// Session defaults, which the zero values of Config fields select.
const (
	// DefaultKeepAlivePeriod is the default Liveness.KeepAlivePeriod.
	DefaultKeepAlivePeriod = time.Duration(core.DefaultKeepAlive)
	// DefaultMaxIdleTimeout is the default Config.MaxIdleTimeout.
	DefaultMaxIdleTimeout = time.Duration(core.DefaultIdleTimeout)
	// DefaultProbeJitter is the default Liveness.ProbeJitter.
	DefaultProbeJitter = core.DefaultProbeJitter
	// DefaultMaxLanes is the default Config.MaxLanes, the lanes accepted
	// per inbound pipe.
	DefaultMaxLanes = core.DefaultMaxLanes
	// DefaultRecoveryRatio is the default CapacityFloor.RecoveryRatio.
	DefaultRecoveryRatio = core.DefaultRecoveryRatio
	// DefaultMinInterval is the default QualityBand.MinInterval.
	DefaultMinInterval = time.Duration(core.DefaultMinInterval)
	// DefaultFirstRecordTimeout is the default ListenerConfig.FirstRecordTimeout,
	// and the time HandleLane waits for a lane's header.
	DefaultFirstRecordTimeout = time.Duration(core.DefaultFirstRecordTimeout)
	// DefaultJoinTimeout is the default Config.JoinTimeout and
	// ListenerLimits.PendingJoinTimeout.
	DefaultJoinTimeout = time.Duration(core.DefaultHandshakeTimeout)
	// MaxJoinTimeout is the longest Config.JoinTimeout,
	// ListenerLimits.PendingJoinTimeout, ChangeRequest.Timeout and
	// ControllerLimits.AttemptTimeout. An endpoint keeps accepting the previous
	// epoch for three of these after it moves to a new one, so a join that
	// started on the old epoch can still finish.
	MaxJoinTimeout = time.Duration(core.MaxJoinDeadline)
	// DefaultMinBackoff is the first wait for ordinary retries.
	// Each wait doubles up to DefaultMaxBackoff.
	DefaultMinBackoff = time.Second
	// DefaultMaxBackoff is the default Backoff.Max, the longest wait.
	DefaultMaxBackoff = 60 * time.Second
	// DefaultBackoffJitter is the default Backoff.Jitter: each wait is
	// reduced by a random fraction of up to it.
	DefaultBackoffJitter = 0.2
)

// MaxStreamCredit is the largest stream count credit the encoding allows,
// 2^60 (RFC 9000 Section 4.6): the value that grants the peer as many
// streams as the protocol can count, in effect no limit. It is the upper
// end of the range of Config.MaxIncomingStreams and MaxIncomingUniStreams
// and of Conn.RaiseIncomingStreams; those settings have no unlimited
// setting of their own, and their negative value stays "none".
const MaxStreamCredit int64 = 1 << 60

// DefaultMaxRecordSize is the max_record_size in effect while it is
// absent (16382 bytes): records are built at most this large before the
// peer's parameters arrive, and always on a TLS carrier.
const DefaultMaxRecordSize = wire.DefaultMaxRecordSize

// DefaultDatagramStreamBytes is the default Config.DatagramStreamBytes,
// the per-stream, per-direction datagram and packet budget.
const DefaultDatagramStreamBytes = core.DefaultDatagramStreamBytes

// Config configures a session; nil *Config means all defaults. Its fields
// follow the Settings rules of the package documentation: the zero value
// selects the stated default, a negative value is the off, none, no
// timeout or unlimited setting where the field says so and invalid
// (ErrInvalidConfig) otherwise, and a Switch turns off a feature that is on
// by default. A value out of range is an error, never corrected.
type Config struct {
	// RTTEvidenceValidity and MinRTTEvidenceValidity are the lifetimes of
	// current and minimum protocol RTT evidence. Zero uses 30 s and 300 s
	// respectively. Negative durations are invalid.
	RTTEvidenceValidity    time.Duration
	MinRTTEvidenceValidity time.Duration
	// QueueDelayWindow is the sliding ACK Time window. Zero uses 30 s.
	// Negative durations are invalid.
	QueueDelayWindow time.Duration
	// DatagramLimiter polices datagrams in each direction: a datagram
	// passes when TryAcquire(n, n) grants its payload of n bytes (refunded
	// when it is then not queued); otherwise it is dropped and counted.
	DatagramLimiter DatagramLimiter
	// Scheduler is the session's send policy (nil: SchedulerAffinity).
	Scheduler Scheduler
	// ReceiveScheduler is a local preference for the receive direction
	// (nil: SchedulerAffinity). The peer chooses how it sends.
	ReceiveScheduler Scheduler
	// CarrierCredential is presented on the carrier of a client session by the
	// functions that open one with this Config: Client, Dial and DialTLS
	// and the dialers of zmuxquic, zmuxws and zmuxh3 (nil: none). Pipes
	// opened otherwise, for explicit Join, present theirs where they
	// are dialed (PresentPipe, the adapters' options).
	CarrierCredential CarrierCredential
	// Shaping is the initial direction policy. Nil uses shaping.Lightweight
	// without machines. Conn.SetShaper(nil) disables shaping.
	Shaping *ShapingPolicy
	// RecordPolicy chooses the record mode of each carrier this endpoint joins; nil is
	// always Sealed. PipeOptions.RecordMode wins over it.
	RecordPolicy RecordPolicy
	// AllowRecordMode is the acceptor's check of a Hello's mode; nil passes only Sealed.
	AllowRecordMode AllowRecordMode
	// JoinReport reports each authorized incoming join and each outgoing
	// carrier exactly once, failures between authorization and attachment
	// included. A nil error means peer attachment; for an incoming join it
	// is reported after BeforeActive released the pipe. Calls can overlap
	// and run outside session locks on goroutines independent of
	// Conn.Wait. NextEvent and HandleEvents release a successful pipe's
	// events after its hook returns. Tracer may deliver earlier and drop
	// events. A hook can close and wait for its session. Draining its own
	// held event keys requires returning from the hook first.
	JoinReport func(c *Conn, r JoinReport)
	// BeforeActive, when set, runs once for each pipe this endpoint accepts
	// by Join and for the bootstrap pipe of a responder, after attachment
	// and before the first record other than the Join messages and the
	// local transport parameters. While it runs, zmux neither reads nor
	// writes that carrier (CONNECTION_CLOSE included), so the host can write
	// its own bytes below the PipeIO. For a Join, attachment is the verified
	// Confirm; for the bootstrap pipe, the written local parameters and the
	// processed parameters of the peer. A listener's refused bootstrap
	// skips this callback. A nil return releases the pipe. An
	// error retires a Join pipe, whose JoinReport carries ErrJoinRefused
	// wrapping it, or ends a bootstrap session; no record is written on the
	// pipe. ctx ends when the session ends or BeforeActiveTimeout passes,
	// not when a listener closes; zmux still waits for the return. The
	// held pipe is not waited for by Close and Wait, so the callback may
	// call them; it must not wait for this session's sends. The pipe's
	// local liveness timers start at release, so the callback should be
	// short: the peer already sees the pipe attached.
	BeforeActive func(ctx context.Context, p ActivePoint) error
	// BeforeActiveTimeout bounds each BeforeActive call by cancelling its
	// context: 0 selects 10 s, negative is unbounded.
	BeforeActiveTimeout time.Duration
	// Tracer receives session events on a goroutine of its own, through a
	// backlog of 256 events per session that is not configurable.
	Tracer *Tracer
	// Logger receives what the application would otherwise not see: a
	// warning when the last pipe of a direction is removed while streams
	// are open, a warning with EventResumeUnattended, and the failures of
	// host callbacks that zmux contains (a panic in a hook), and the pool
	// policy decisions rejected without a DecisionRejected callback. It is called
	// outside every lock and must not block; nil logs nothing. What the
	// events and the Tracer report is not logged again.
	Logger *slog.Logger
	// AllowConnectionWindowIncrease approves session window growth.
	AllowConnectionWindowIncrease func(delta uint64) bool
	// ClockDomain selects the session clock and its sharing identity. The
	// process default uses the host's monotonic clock.
	ClockDomain *ClockDomain
	// ShapingLimits are the application's bounds on shaping: they only
	// tighten what the Shaping budget allows (shaping.Limits).
	ShapingLimits shaping.Limits
	// PipeAuth configures the source of the session secret. Multipath
	// (SteadyAttachments above one) and resume need one: a PSK, a deferred PSK or the
	// exporter; on a secure first pipe the secure carrier is the source and
	// PipeAuth sets none of them. Without a source Start fails with
	// ErrInvalidConfig before a byte is written. A source is never dropped
	// because the peer did not offer it: flags that differ close the
	// session.
	PipeAuth PipeAuth
	// EarlyData enables early data: stream data before the peer's
	// transport parameters arrive.
	EarlyData EarlyData
	// DatagramDefaults are the outgoing session defaults for each Flow.
	DatagramDefaults DatagramSendOptions
	// SessionPolicy is the initial capacity and authorization policy.
	SessionPolicy SessionPolicy
	// Liveness are the keep-alive, failure detection and probe settings
	// of the session and the defaults of its pipes; Conn.SetLiveness
	// replaces them while the session runs.
	Liveness Liveness
	// SchedulerParams tune the scheduler and failure detection.
	SchedulerParams SchedulerParams
	Accounting      AccountingPolicy
	// HandshakeTimeout bounds the handshake of an outgoing session (Dial,
	// Client, Start), which completes only once the local transport
	// parameters are written and the peer's are processed. Zero selects
	// 10 s. A negative value disables the timeout. JoinTimeout bounds joins
	// separately. Inbound sessions take ListenerConfig.HandshakeTimeout; a
	// listener's Config and a SessionConfig result leave this zero.
	HandshakeTimeout time.Duration
	// JoinTimeout is the deadline of every join: a pipe this endpoint adds
	// (a Join without a context deadline), a pipe or
	// lane the peer adds until it is confirmed, a join held for the join
	// keys and a carrier stalled after a rejected join. Zero is
	// DefaultJoinTimeout (10 s); it cannot be no timeout, so a negative
	// value is invalid, and so is one above the maximum join deadline of 60 s,
	// on which epoch retention rests. It is independent of HandshakeTimeout.
	JoinTimeout time.Duration
	// EpochPeriod, EpochJoins, EpochAfterFirstPipe and EpochAfterResume
	// are the policy of session epochs, the key exchanges that evolve the
	// session secret. A multipath session advances its epoch after EpochPeriod
	// in one epoch, after EpochJoins joins in it, once when its first Sealed or
	// Bound pipe exists if its secret comes from a TLS exporter or a pre-shared
	// key (EpochAfterFirstPipe), and once after a suspension ends
	// (EpochAfterResume). Zero EpochPeriod and EpochJoins are the defaults,
	// every hour and every 65536 joins; a negative one turns that trigger
	// off. The two switches are on by default; SwitchOff turns theirs off.
	EpochPeriod time.Duration
	EpochJoins  int
	// MaxIdleTimeout is max_idle_timeout, the time without inbound
	// activity after which the session closes. Zero is 30 s; a negative
	// value announces no idle timeout; a positive one is at least 1 ms.
	MaxIdleTimeout time.Duration
	// InitialStreamReceiveWindow is the initial receive window of a
	// stream, in bytes. Zero is 256 KiB; a negative value is invalid.
	InitialStreamReceiveWindow int64
	// MaxStreamReceiveWindow caps the auto-tuning of a stream's window, in
	// bytes. Zero is automatic: a 64 MiB floor that grows within the memory
	// budget; a negative value is invalid.
	MaxStreamReceiveWindow int64
	// LatencyBudget is the B of window auto-tuning. Zero is 100 us (tuning
	// needs a positive budget); a negative value is invalid.
	LatencyBudget time.Duration
	// InitialConnectionReceiveWindow is the initial session window, in
	// bytes. Zero is 1 MiB; a negative value is invalid.
	InitialConnectionReceiveWindow int64
	// MaxConnectionReceiveWindow caps the session window, in bytes. Zero
	// is automatic: a 96 MiB floor; a negative value is invalid.
	MaxConnectionReceiveWindow int64
	// MemoryBudget shares memory commitments with other sessions and listeners.
	// Nil gives each standalone session its own 1 GiB budget.
	MemoryBudget *MemoryBudget
	// MaxIncomingStreams bounds concurrent peer bidirectional streams.
	// Zero is 256; a negative value
	// grants none; otherwise at most MaxStreamCredit.
	// A finite memory budget grants them in funded batches.
	MaxIncomingStreams int64
	// MaxIncomingUniStreams bounds concurrent peer unidirectional streams.
	// Zero stages the credit: 16 at first, with up to 256 granted from the
	// first AcceptUniStream or HandleUniStreams. A negative value grants
	// none; otherwise at most MaxStreamCredit. A finite memory
	// budget grants them in funded batches.
	MaxIncomingUniStreams int64
	// DatagramSendQueue, DatagramReceiveQueue, DatagramStreamQueue (per
	// stream) and DatagramReceiveBytes size the datagram queues. Zero is
	// 64, 128, 32 and 1 MiB (an empty queue would drop every datagram). A
	// negative DatagramStreamQueue sets no per-stream count, leaving the
	// session bounds; a negative value of the others is invalid.
	// DatagramReceiveBytes bounds payload across the session queue, all
	// streams, unopened streams and datagrams awaiting a limiter decision.
	// DatagramSendQueue counts queued originals, committed unsent capsules,
	// pending copies and unsettled native submissions. The eviction rules
	// for DatagramSendBytes also apply to the count. DatagramStreamQueue
	// counts a stream's datagrams and capsules together, one entry each.
	DatagramSendQueue int
	// DatagramFrameSize caps the encoded incoming DATAGRAM frame. Zero
	// uses the default. It applies when EnableDatagrams is set.
	DatagramFrameSize int
	// DatagramWindow is the receive deduplication window. Zero selects 1024.
	DatagramWindow int
	// DatagramCopyLimit caps the total sends of an original datagram, including
	// replicas. Zero uses the configured default of two. One disables replicas.
	DatagramCopyLimit int
	// CopyBudgetPercent sets the outgoing discretionary replica budget rate.
	// The default is 20. Explicit zero disables extra copies.
	CopyBudgetPercent    Change[int]
	DatagramReceiveQueue int
	DatagramStreamQueue  int
	DatagramReceiveBytes int64
	// DatagramSendBytes limits payload across session and stream queues,
	// including unsent capsules, pending replicas and native submissions.
	// The oldest eligible originals leave first. When protected entries
	// prevent admission, ordinary datagrams are refused without eviction.
	// Packet streams instead evict all eligible entries and keep the new
	// packet even if protected entries put the session over its limits.
	// An oversized datagram may occupy the queue alone. Replicas never
	// displace originals. Zero selects 1 MiB. Negative values are invalid.
	DatagramSendBytes int64
	// DatagramStreamBytes bounds the payload bytes each stream holds per
	// direction: its received datagram queue, and on the send side its
	// queued and in-flight datagrams together with its PacketStream
	// capsules not yet written. A packet that would exceed it drops the
	// oldest droppable entries until it fits, each counted as dropped; a
	// single packet larger than it is kept alone. Zero is
	// DefaultDatagramStreamBytes (512 KiB); a negative value is unlimited,
	// leaving the counts and the session limits as the bounds.
	DatagramStreamBytes int64
	// DatagramQueueDelay is the target queueing delay of every datagram
	// queue (the send queue, the session receive queue and each stream's):
	// once the datagrams leaving a queue have waited longer than it for
	// 100 ms, CoDel (RFC 8289) drops some as they leave, more the longer
	// the standing delay lasts, each counted as dropped; a datagram alone
	// in its queue is never dropped for its delay. The count and byte
	// bounds stay as memory bounds. Zero is 20 ms; a negative value turns
	// the delay bound off.
	DatagramQueueDelay time.Duration
	// ReceiveLoanBudget bounds backing bytes retained by ReadChunk and
	// writes forwarded from it. Zero uses 8 MiB. Ordinary Read does not
	// reserve loan budget.
	ReceiveLoanBudget int64
	// SendBuffer bounds unsent stream bytes across the session. Zero selects 4 MiB.
	SendBuffer int64
	// MaxLanes is the lanes accepted per inbound pipe. Zero is
	// DefaultMaxLanes (258); 1
	// accepts the stream lane only.
	MaxLanes int
	// ResumeTimeout enables resume with this grace period, at least 1 ms
	// (a fraction of a millisecond is rounded up). Zero is no resume; a
	// negative value is invalid. Resume needs a secret source (PipeAuth),
	// and a server session a Listener. The client can restore coverage with
	// a session controller or an explicit capacity change.
	ResumeTimeout time.Duration
	// JoinEarlyHello is the size of a Hello's first batch in bytes: 0 takes
	// 8 KiB; a negative value sends no first batch. Larger batches outgrow
	// the first congestion window and delay both the Hello and the Reply.
	JoinEarlyHello int
	// PeerQuality negotiates peer reports of receive-direction quality.
	PeerQuality bool
	// ReturnBeforeEstablished allows Start to return during the parameter
	// exchange. A listener always waits for both directions before publication.
	ReturnBeforeEstablished bool
	EpochAfterFirstPipe     Switch
	EpochAfterResume        Switch
	// EnableDatagrams announces max_datagram_frame_size for incoming datagrams.
	EnableDatagrams bool
	// ShapingPreciseTimer meets shaping deadlines in place: the session's
	// timer is armed ahead by the host timer's observed lateness, at most
	// 2 ms, and its callback yields in a loop until the deadline, which costs
	// CPU time up to that lead on one goroutine per deadline. Off: deadlines
	// are met as the host timer allows.
	ShapingPreciseTimer bool
}

// DatagramLimiter holds the limiters of the two datagram directions.
type DatagramLimiter struct {
	Send, Receive Limiter
}

// SchedulerParams tune multipath scheduling, under the rules of Config.
type SchedulerParams struct {
	// Probation is the base of a pipe's probation. Zero is the default
	// (from the RTT and the pipe's history); a negative value turns
	// probation off. PipeOptions.Probation overrides it per pipe.
	Probation time.Duration
	// OverflowDelay is how long higher tiers stay saturated before a
	// lower tier takes data. Zero is 1 s; a negative value is invalid.
	OverflowDelay time.Duration
	// SpreadChunk is the unit the spreading policies split data into, in
	// bytes. Zero is 16 KiB; explicit sizes are from 1 to 2^31 - 1.
	SpreadChunk int64
	// Redundancy sends the data of urgent stream directions (urgency 0
	// to 2) and the first chunk after an idle period redundantly on a
	// second pipe. It is on by default; SwitchOff turns it off.
	Redundancy Switch
}

// EarlyData permits STREAM frames in a carrier's plain QMux-02 resumption
// context, under the remembered parameters of that context.
type EarlyData struct {
	// Remembered are parameters for this specific plain QMux resumption
	// context. A remembered zmux block cannot authorize early data.
	Remembered []byte
	// PlainQMux declares that the carrier's resumption context is bound to
	// plain QMux. Set it only when the carrier can prove that binding. On a
	// client it authorizes sending early data with Remembered; on a server
	// it is the evidence for early data the carrier accepted
	// (EarlyServerCarrier): without it every application frame of that
	// early data closes the session with PROTOCOL_VIOLATION, and with it
	// only STREAM frames of a plain QMux peer are taken.
	PlainQMux bool
	// Replayable permits carrier early data to be replayed.
	Replayable bool
	// HoldFirstFlight holds the initial client write until ReleaseFirstFlight.
	HoldFirstFlight bool
}

// PipeAuth configures the secret sources of joins. EndToEnd is no source:
// it says the bootstrap carrier ends at the peer, which the exporter and a
// deferred PSK need to be trusted. A secure first pipe supplies its own
// join secret after Establish and ignores PipeAuth.
type PipeAuth struct {
	// PSK is a pre-shared key of at least 16 bytes.
	PSK []byte
	// Exporter derives the join secret from the exporter of the innermost
	// end-to-end handshake on pipe 0 (Exporter: a half implementing
	// KeyingMaterialExporter, or TLS/QUIC this process terminates), read
	// when the peer's parameters arrive; a failed read closes the session
	// with INTERNAL_ERROR. A carrier without an exporter (no TLS, or TLS
	// ended at a proxy, and no transform of its own) makes Start fail with
	// ErrInvalidConfig. An intermediary that terminates TLS on both sides
	// leaves the ends with different exporters, so that joins fail: the
	// binding to the exporter, or a client that pins the server, is what
	// proves the handshake end to end, not the presence of TLS.
	Exporter bool
	// DeferredPSK offers a PSK (the P flag) that the application supplies
	// after establishment with Conn.SetJoinSecret, for example once it
	// authenticated the peer over the session. Until then no join key
	// exists: local joins fail with ErrJoinPending and the peer's
	// joins are held (ConnectionStats.JoinPending) for at most
	// JoinTimeout, then closed silently; a session that loses its
	// pipes before the secret cannot resume. It combines with Exporter
	// as a static PSK does, and the peer may have the same bytes as a
	// static PSK. It must not be combined with PSK.
	DeferredPSK bool
	// EndToEnd declares in advance what Conn.DeclareEndToEnd declares: the
	// host knows pipe 0 ends at the peer before the session starts, such as
	// on a pinned connection. Without it, and without the secure carrier,
	// there are no join keys. It is no secret source of its own, and on a
	// secure first pipe it is accepted and has no effect, so that one
	// Config serves both.
	EndToEnd bool
}

// Clone returns a shallow copy (nil means defaults): slices such as
// PipeAuth.PSK and EarlyData.Remembered and the function fields are shared.
func (c *Config) Clone() *Config {
	if c == nil {
		return &Config{}
	}
	cp := *c
	if c.Shaping != nil {
		p := *c.Shaping
		cp.Shaping = &p
	}
	cp.ShapingLimits = c.ShapingLimits.Clone()
	return &cp
}

// handshakeTimeout is the effective HandshakeTimeout; c may be nil.
func (c *Config) handshakeTimeout() time.Duration {
	if c == nil {
		return time.Duration(core.DefaultHandshakeTimeout)
	}
	return setting.Timeout(c.HandshakeTimeout, time.Duration(core.DefaultHandshakeTimeout))
}

// joinTimeout is the effective JoinTimeout; c may be nil (a negative
// value does not pass coreConfig).
func (c *Config) joinTimeout() time.Duration {
	if c == nil || c.JoinTimeout <= 0 {
		return DefaultJoinTimeout
	}
	return c.JoinTimeout
}

func dur(d, def time.Duration) core.Duration {
	if d == 0 {
		d = def
	}
	return core.Duration(d)
}

// Switch turns a feature that is on by default off or on. The zero value
// is the default; SwitchOff, or any negative value, turns the feature off,
// and SwitchOn, or any positive value, on.
type Switch int8

// The settings of a Switch other than the default.
const (
	SwitchOff Switch = -1
	SwitchOn  Switch = 1
)

// On reports whether a feature that is on by default is on.
func (x Switch) On() bool { return x >= 0 }

// checkProbeInterval reports a probe interval that is neither 0 (the
// default), negative (off) nor at least 1 s.
func checkProbeInterval(v time.Duration, what string) error {
	if v > 0 && v < time.Second {
		return fmt.Errorf("%w: %s %v neither 0 nor at least 1 s", ErrInvalidConfig, what, v)
	}
	return nil
}

// checkProbeJitter reports a probe jitter of 1 or more, or NaN (a negative
// jitter is 0).
func checkProbeJitter(v float64, what string) error {
	if !(v < 1) { // NaN included
		return fmt.Errorf("%w: %s %v not below 1", ErrInvalidConfig, what, v)
	}
	return nil
}

// checkLimits reports shaping limits outside their ranges.
func checkLimits(l *shaping.Limits) error {
	if err := l.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	return nil
}

var errConfigPanic = errors.New("configuration callback panicked")

// resolve draws the direction budget before entering the session owner: the
// budget in force, Lightweight for none.
func (p *ShapingPolicy) resolve(l *slog.Logger, transport core.Role) (shaping.Budget, error) {
	var b shaping.Budget
	draw := p.Budget
	if draw == nil && p.DirectionBudget != nil {
		var role Role
		switch transport {
		case core.RoleInitiator:
			role = RoleClient
		case core.RoleResponder:
			role = RoleServer
		case core.RoleAuto: // the direction is not known yet
		}
		if role != 0 && !safeLog(l, "ShapingPolicy.DirectionBudget", func() { draw = p.DirectionBudget(role) }) {
			return b, fmt.Errorf("%w: shaping direction budget callback failed: %w", ErrInvalidConfig, errConfigPanic)
		}
	}
	if draw != nil && !safeLog(l, "ShapingPolicy.Budget", func() { b = draw() }) {
		return b, fmt.Errorf("%w: shaping budget callback failed: %w", ErrInvalidConfig, errConfigPanic)
	}
	if err := b.Validate(); err != nil {
		return b, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	return b.Resolved().Clone(), nil
}

// coreConfig validates c and resolves it for the core.
func (c *Config) coreConfig(role, transport core.Role) (core.Config, error) {
	if c == nil {
		return new(Config).coreConfig(role, transport)
	}
	cc, err := c.coreSettings(role, transport)
	if err != nil {
		return cc, err
	}
	randomizeParams(&cc.Local)
	err = c.configureShaping(&cc)
	return cc, err
}

// coreSettings resolves the static session settings, including local limits.
// The listener can offer them before the session's shaping policy is known.
func (c *Config) coreSettings(role, transport core.Role) (core.Config, error) {
	cc := core.DefaultConfig()
	cc.Role, cc.TransportRole = role, transport
	if c.RTTEvidenceValidity < 0 || c.MinRTTEvidenceValidity < 0 {
		return cc, fmt.Errorf("%w: negative RTT evidence validity", ErrInvalidConfig)
	}
	if c.RTTEvidenceValidity != 0 {
		cc.RTTEvidenceValidity = core.Duration(c.RTTEvidenceValidity)
	}
	if c.MinRTTEvidenceValidity != 0 {
		cc.MinRTTEvidenceValidity = core.Duration(c.MinRTTEvidenceValidity)
	}
	cc.PathAdvice = c.Tracer != nil && c.Tracer.Event != nil
	cc.TraceStreams = c.Tracer != nil && c.Tracer.Event != nil && c.Tracer.StreamEvents
	l := &cc.Local
	if c.PeerQuality {
		l.Has |= wire.HasPeerQuality
	}
	if c.QueueDelayWindow < 0 {
		return cc, fmt.Errorf("%w: negative QueueDelayWindow", ErrInvalidConfig)
	}
	cc.QueueDelayWindow = core.Duration(c.QueueDelayWindow)
	p := &c.SchedulerParams
	if c.LatencyBudget < 0 || c.InitialStreamReceiveWindow < 0 || c.MaxStreamReceiveWindow < 0 ||
		c.InitialConnectionReceiveWindow < 0 || c.MaxConnectionReceiveWindow < 0 || c.ReceiveLoanBudget < 0 || c.SendBuffer < 0 ||
		c.DatagramSendQueue < 0 || c.DatagramReceiveQueue < 0 || c.DatagramReceiveBytes < 0 || c.DatagramSendBytes < 0 ||
		c.MaxLanes < 0 || c.ResumeTimeout < 0 ||
		c.JoinTimeout < 0 ||
		p.OverflowDelay < 0 ||
		p.SpreadChunk < 0 {
		return cc, fmt.Errorf("%w: negative Config count, size or duration", ErrInvalidConfig)
	}
	if uint64(c.MaxLanes) > varint.MaxVarint || c.InitialStreamReceiveWindow > varint.MaxVarint || c.InitialConnectionReceiveWindow > varint.MaxVarint {
		return cc, fmt.Errorf("%w: lane count or initial receive window exceeds the wire limit", ErrInvalidConfig)
	}
	if !validScheduler(c.Scheduler) || !validScheduler(c.ReceiveScheduler) {
		return cc, fmt.Errorf("%w: unsupported scheduler", ErrInvalidConfig)
	}
	if p.SpreadChunk > math.MaxInt32 {
		return cc, fmt.Errorf("%w: SpreadChunk %d above %d", ErrInvalidConfig, p.SpreadChunk, math.MaxInt32)
	}
	if c.ResumeTimeout > 0 && c.ResumeTimeout < time.Millisecond {
		return cc, fmt.Errorf("%w: ResumeTimeout %v below 1 ms", ErrInvalidConfig, c.ResumeTimeout)
	}
	if c.JoinTimeout > MaxJoinTimeout {
		return cc, fmt.Errorf("%w: JoinTimeout %v above the maximum join deadline %v", ErrInvalidConfig, c.JoinTimeout, MaxJoinTimeout)
	}
	if c.Accounting.SourceLimit < 0 {
		return cc, fmt.Errorf("%w: negative AccountingPolicy.SourceLimit", ErrInvalidConfig)
	}
	cc.HandshakeTimeout = core.Duration(c.handshakeTimeout())
	cc.JoinTimeout = core.Duration(c.joinTimeout())
	cc.EpochPeriod, cc.EpochJoins = core.Duration(c.EpochPeriod), int64(c.EpochJoins)
	cc.NoEpochAfterFirstPipe, cc.NoEpochAfterResume = !c.EpochAfterFirstPipe.On(), !c.EpochAfterResume.On()
	switch {
	case c.MaxIdleTimeout < 0:
		// No idle timeout: neither sent nor applied locally.
		l.Has &^= wire.HasIdle
		l.MaxIdleTimeout = 0
	case c.MaxIdleTimeout > 0 && c.MaxIdleTimeout < time.Millisecond:
		// The parameter is in milliseconds and its 0 means none.
		return cc, fmt.Errorf("%w: MaxIdleTimeout %v below 1 ms", ErrInvalidConfig, c.MaxIdleTimeout)
	case c.MaxIdleTimeout > 0:
		cc.IdleTimeout = core.Duration(c.MaxIdleTimeout)
		l.MaxIdleTimeout = wireMilliseconds(c.MaxIdleTimeout)
	}
	clv, err := c.Liveness.core()
	if err != nil {
		return cc, err
	}
	cc.SetLiveness(clv)
	if v := uint64(c.InitialStreamReceiveWindow); v != 0 {
		l.MaxStreamDataBidiLoc, l.MaxStreamDataBidiRem, l.MaxStreamDataUni = v, v, v
	}
	if v := uint64(c.InitialConnectionReceiveWindow); v != 0 {
		l.InitialMaxData = v
	}
	cc.StreamWindowCap = uint64(c.MaxStreamReceiveWindow)
	cc.ConnWindowCap = uint64(c.MaxConnectionReceiveWindow)
	if c.LatencyBudget > 0 {
		cc.LatencyBudget = core.Duration(c.LatencyBudget)
	}
	if c.MemoryBudget != nil {
		cc.Budget = c.MemoryBudget.ledger()
	}
	switch {
	case c.MaxIncomingStreams < 0:
		l.MaxStreamsBidi = 0
	case c.MaxIncomingStreams > 0:
		if c.MaxIncomingStreams > MaxStreamCredit {
			return cc, fmt.Errorf("%w: MaxIncomingStreams above MaxStreamCredit", ErrInvalidConfig)
		}
		l.MaxStreamsBidi = uint64(c.MaxIncomingStreams)
	}
	switch {
	case c.MaxIncomingUniStreams < 0:
		cc.StagedUni, l.MaxStreamsUni = false, 0
	case c.MaxIncomingUniStreams > MaxStreamCredit:
		return cc, fmt.Errorf("%w: MaxIncomingUniStreams above MaxStreamCredit", ErrInvalidConfig)
	case c.MaxIncomingUniStreams > 0:
		cc.StagedUni, l.MaxStreamsUni = false, uint64(c.MaxIncomingUniStreams)
	}
	// The preamble limit: 4096, or the initial stream window when smaller
	// (at most the sender's own initial stream windows).
	l.Preamble = min(l.Preamble, l.MaxStreamDataBidiRem, l.MaxStreamDataUni)
	if c.DatagramFrameSize < 0 || c.DatagramFrameSize > wire.MaxRecordSize {
		return cc, fmt.Errorf("%w: DatagramFrameSize outside the protocol limit", ErrInvalidConfig)
	}
	if c.DatagramFrameSize > 0 {
		cc.DatagramFrameCap = uint64(c.DatagramFrameSize)
	}
	if c.EnableDatagrams {
		l.Has |= wire.HasDatagram
		l.MaxDatagramFrameSize = cc.DatagramFrameCap
	}
	setInt := func(dst *int, v int) {
		if v > 0 {
			*dst = v
		}
	}
	if c.DatagramWindow != 0 && (c.DatagramWindow < 64 || c.DatagramWindow > 16384) {
		return cc, fmt.Errorf("%w: DatagramWindow outside [64, 16384]", ErrInvalidConfig)
	}
	if err := c.DatagramDefaults.validate(); err != nil {
		return cc, err
	}
	if c.DatagramCopyLimit < 0 {
		return cc, fmt.Errorf("%w: negative DatagramCopyLimit", ErrInvalidConfig)
	}
	if c.DatagramCopyLimit > 0 {
		cc.DatagramCopyLimit = c.DatagramCopyLimit
	}
	if rate, set := c.CopyBudgetPercent.get(); set {
		if rate < 0 || rate > 100 {
			return cc, fmt.Errorf("%w: CopyBudgetPercent outside [0, 100]", ErrInvalidConfig)
		}
		cc.ReplicaPercent = rate
	}
	setInt(&cc.DgramWindow, c.DatagramWindow)
	setInt(&cc.DgramSendQ, c.DatagramSendQueue)
	setInt(&cc.DgramRecvQ, c.DatagramReceiveQueue)
	if c.DatagramStreamQueue < 0 {
		cc.DgramStreamQ = -1 // no per-stream count
	} else {
		setInt(&cc.DgramStreamQ, c.DatagramStreamQueue)
	}
	if c.DatagramReceiveBytes > 0 {
		cc.DgramRecvSize = uint64(c.DatagramReceiveBytes)
	}
	if c.DatagramSendBytes > 0 {
		cc.DatagramSendBytes = int(min(c.DatagramSendBytes, math.MaxInt))
	}
	switch {
	case c.DatagramStreamBytes < 0:
		cc.DgramStreamSize = 0 // unlimited
	case c.DatagramStreamBytes > 0:
		cc.DgramStreamSize = uint64(c.DatagramStreamBytes)
	}
	switch {
	case c.DatagramQueueDelay < 0:
		cc.DgramTarget = 0 // off
	case c.DatagramQueueDelay > 0:
		cc.DgramTarget = core.Duration(c.DatagramQueueDelay)
	}
	if c.ReceiveLoanBudget > 0 {
		cc.ReceiveLoanBudget = c.ReceiveLoanBudget
	}
	if c.SendBuffer > 0 {
		cc.SendBuffer = uint64(c.SendBuffer)
	}
	if c.MaxLanes > 0 {
		l.MaxLanes = uint64(c.MaxLanes)
	}
	policy, err := c.SessionPolicy.resolve()
	if err != nil {
		return cc, err
	}
	cc.SessionPolicy = policy
	cc.Resume = core.Duration(c.ResumeTimeout)
	switch {
	case p.Probation < 0:
		cc.Probation = 0
	case p.Probation > 0:
		cc.Probation = core.Duration(p.Probation)
	}
	cc.OverflowDelay = dur(p.OverflowDelay, time.Second)
	cc.Redundancy = p.Redundancy.On()
	if p.SpreadChunk > 0 {
		cc.SpreadChunk = int(p.SpreadChunk)
	}
	if c.Scheduler != nil {
		cc.Policy = c.Scheduler.policy()
	}
	a := &c.PipeAuth
	cc.Declared = a.EndToEnd
	cc.JoinEarlyHello = 8 << 10
	switch {
	case c.JoinEarlyHello < 0:
		cc.JoinEarlyHello = 0
	case c.JoinEarlyHello > 0:
		cc.JoinEarlyHello = c.JoinEarlyHello
	}
	cc.DeferredPSK = a.DeferredPSK
	cc.PSK = a.PSK
	if cc.SessionPolicy.Limits.SteadyAttachments > 1 || cc.Resume > 0 {
		l.Has |= wire.HasMultipath | wire.HasSessionCrypto
		l.SessionCrypto = join.LocalCrypto()
		if a.Exporter {
			l.SecretFlags |= wire.SecretExporter
		}
		if len(a.PSK) > 0 || a.DeferredPSK {
			l.SecretFlags |= wire.SecretPSK
		}
		if cc.Resume > 0 {
			l.Has |= wire.HasResume
			l.ResumeGrace = wireMilliseconds(c.ResumeTimeout)
		}
	}
	if role == core.RoleAuto {
		l.Has |= wire.HasRole
		l.Role = wire.RoleAuto
	}
	cc.DgramRecvLimited = c.DatagramLimiter.Receive != nil
	if c.EarlyData.PlainQMux && c.EarlyData.Replayable {
		cc.EarlyPlainQMux = true
		cc.EarlyRemembered = decodeRemembered(c.EarlyData.Remembered)
	}

	if e := &c.EarlyData; e.HoldFirstFlight {
		if role != core.RoleInitiator {
			return cc, fmt.Errorf("%w: EarlyData.HoldFirstFlight requires an initiator", ErrInvalidConfig)
		}
		cc.HoldFirstFlight = true
	}
	return cc, checkLimits(&c.ShapingLimits)
}

func (c *Config) configureShaping(cc *core.Config) error {
	cc.ShapeLimits = c.ShapingLimits.Clone()
	cc.ShapeBudget = shapeacct.LightweightBudget()
	selected := cc.ShapeBudget
	if c.Shaping != nil {
		budget, err := c.Shaping.resolve(c.Logger, cc.TransportRole)
		if err != nil {
			return err
		}
		selected = &budget
	}
	checked := *selected
	if cc.Local.Has&wire.HasPreamble != 0 {
		checked = checked.WithPreamble(wire.MaxPreambleSize)
	}
	if !checked.Fits(cc.ShapeLimits) || selected.Boundary > shaping.BoundaryCarrierInterface {
		return fmt.Errorf("%w: invalid shaping budget", ErrInvalidConfig)
	}
	cc.ShapeBudget = selected
	return nil
}

// randomizeParams draws each session's keys, nonces and GREASE once.
func randomizeParams(l *wire.Params) {
	_, _ = rand.Read(l.LaneKey[:])
	if l.Has&wire.HasMultipath != 0 {
		_, _ = rand.Read(l.SessionNonce[:])
	}
	if l.Role == wire.RoleAuto {
		var b [8]byte
		_, _ = rand.Read(b[:])
		for _, x := range b {
			l.RoleNonce = l.RoleNonce<<8 | uint64(x)
		}
	}
	// The GREASE transport parameter.
	var g [3]byte
	_, _ = rand.Read(g[:])
	n := uint64(g[0])<<8 | uint64(g[1])
	l.GreaseID = 31*n + 27
	l.GreaseValue = make([]byte, int(g[2])%17)
	_, _ = rand.Read(l.GreaseValue)
}

// wireMilliseconds rounds up without adding to the configured duration.
func wireMilliseconds(d time.Duration) uint64 {
	ms := d / time.Millisecond
	if d%time.Millisecond != 0 {
		ms++
	}
	return min(uint64(ms), varint.MaxVarint)
}
