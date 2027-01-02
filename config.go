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
	// DefaultMaxPreamble is the default Config.MaxPreamble.
	DefaultMaxPreamble = core.DefaultPreamble
	// DefaultMaxIdleTimeout is the default Config.Timeouts.MaxIdleTimeout.
	DefaultMaxIdleTimeout = time.Duration(core.DefaultIdleTimeout)
	// DefaultProbeJitter is the default Liveness.ProbeJitter.
	DefaultProbeJitter = core.DefaultProbeJitter
	// DefaultMaxLanes is the default Config.Multipath.MaxLanes, the lanes accepted
	// per inbound pipe.
	DefaultMaxLanes = core.DefaultMaxLanes
	// DefaultRecoveryRatio is the default CapacityFloor.RecoveryRatio.
	DefaultRecoveryRatio = core.DefaultRecoveryRatio
	// DefaultMinInterval is the default QualityBand.MinInterval.
	DefaultMinInterval = time.Duration(core.DefaultMinInterval)
	// DefaultFirstRecordTimeout is the default ListenerConfig.Limits.FirstRecordTimeout,
	// and the time carrier.HandleLane waits for a lane's header.
	DefaultFirstRecordTimeout = time.Duration(core.DefaultFirstRecordTimeout)
	// DefaultJoinTimeout is the default Config.Timeouts.JoinTimeout and
	// ListenerLimits.PendingJoinTimeout.
	DefaultJoinTimeout = time.Duration(core.DefaultHandshakeTimeout)
	// MaxJoinTimeout is the longest a join may take from its first message,
	// and so the longest Config.Timeouts.JoinTimeout and
	// ListenerLimits.PendingJoinTimeout. An endpoint keeps accepting the previous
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
// 2^60 (RFC 9000): the value that grants the peer as many
// streams as the protocol can count, in effect no limit. It is the upper
// end of the range of Config.MaxIncomingStreams and MaxIncomingUniStreams
// and of Conn.Tuning().RaiseIncomingStreams; those settings have no unlimited
// setting of their own, and their negative value stays "none".
const MaxStreamCredit int64 = 1 << 60

// DefaultMaxRecordSize is the max_record_size in effect while it is
// absent (16382 bytes): records are built at most this large before the
// peer's parameters arrive, and always on a TLS carrier.
const DefaultMaxRecordSize = wire.DefaultMaxRecordSize

// DefaultDatagramStreamBytes is the default Config.Datagram.StreamReceiveBytes,
// the per-stream, per-direction datagram and packet budget.
const DefaultDatagramStreamBytes = core.DefaultDatagramStreamBytes

// Config configures a session; nil *Config means all defaults. Its fields
// follow the Settings rules of the package documentation: the zero value
// selects the stated default, a negative value is the off, none, no
// timeout or unlimited setting where the field says so and invalid
// (ErrInvalidConfig) otherwise, and a Switch turns off a feature that is on
// by default. A value out of range is an error, never corrected.
type Config struct {
	// MemoryBudget shares memory commitments with other sessions and listeners.
	// Nil gives each standalone session its own 1 GiB budget. Leave nil on
	// inbound sessions and set ListenerConfig.MemoryBudget instead.
	MemoryBudget *MemoryBudget
	// MaxIncomingStreams bounds concurrent peer bidirectional streams.
	// Zero is 256; a negative value
	// grants none; otherwise at most MaxStreamCredit.
	// A finite memory budget grants them in funded batches.
	MaxIncomingStreams int64
	// MaxIncomingUniStreams bounds concurrent peer unidirectional streams.
	// Zero stages the credit: 16 at first, with up to 256 granted from the
	// first AcceptUni or HandleUniStreams. A negative value grants
	// none; otherwise at most MaxStreamCredit. A finite memory
	// budget grants them in funded batches.
	MaxIncomingUniStreams int64
	// MaxPreamble is the largest preamble (open info and TLVs, encoded)
	// accepted on a stream the peer opens, which the peer learns in the
	// handshake. Zero is DefaultMaxPreamble (4096); the maximum is 8160.
	// A smaller initial stream receive window lowers it to that window.
	MaxPreamble int
	// EnableDatagrams announces max_datagram_frame_size for incoming datagrams.
	EnableDatagrams bool
	Scheduling      Scheduling
	Datagram        DatagramConfig
	Shaping         ShapingConfig
	Security        SecurityConfig
	Hooks           Hooks
	Runtime         RuntimeConfig
	Multipath       MultipathConfig
	Timeouts        Timeouts
	Windows         Windows
}

// Scheduling controls stream placement and path monitoring.
type Scheduling struct {
	// QueueDelayWindow is the sliding ACK Time window. Zero uses 30 s.
	// Negative durations are invalid.
	QueueDelayWindow time.Duration
	// Scheduler is the session's send policy (nil: SchedulerAffinity).
	Scheduler Scheduler
	// ReceiveScheduler is a local preference for the receive direction
	// (nil: SchedulerAffinity). The peer chooses how it sends.
	ReceiveScheduler Scheduler
	// Liveness are the keep-alive, failure detection and probe settings
	// of the session and the defaults of its pipes; Conn.Tuning().SetLiveness
	// replaces them while the session runs.
	Liveness Liveness
	// PeerQuality negotiates peer reports of receive-direction quality: the
	// peer's delivery windows and the loss its carrier counters show. While
	// this endpoint delivers data it samples the counters of its own carriers
	// for its reports, at most once a second and in the background, whether or
	// not the host reads statistics.
	PeerQuality bool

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

// DatagramConfig configures session datagram settings.
type DatagramConfig struct {
	// Limiter polices datagrams in each direction: a datagram
	// passes when TryAcquire(n, n) grants its payload of n bytes (refunded
	// when it is then not queued); otherwise it is dropped and counted.
	Limiter DatagramLimiter
	// Defaults are the outgoing session defaults for each Flow.
	Defaults DatagramSendOptions
	// SendQueue, ReceiveQueue and StreamQueue (per stream) add a bound on
	// the number of datagrams to the byte bounds below. Zero or a negative
	// value sets no count, so that bursts of small packets are limited by
	// the memory they take. To keep a given number of datagrams, set the
	// count here and leave the bytes at their default.
	// SendQueue counts queued originals, committed unsent capsules,
	// pending copies and unsettled native submissions. The eviction rules
	// for SendBytes also apply to the count. StreamQueue
	// counts a stream's datagrams and capsules together, one entry each.
	SendQueue int
	// FrameSize caps the encoded incoming DATAGRAM frame. Zero
	// uses the default. It applies when EnableDatagrams is set.
	FrameSize int
	// DedupWindow is the receive deduplication window in datagrams. Zero
	// follows the datagrams received during the last seconds, within the
	// memory budget. A positive value of at least 64 fixes the window. While
	// the memory budget refuses that width, the window is narrower.
	DedupWindow int
	// CopyLimit caps the total sends of an original datagram, including
	// replicas. Zero sets no cap. One disables replicas.
	CopyLimit int
	// CopyBudgetPercent limits the copies that DatagramAdaptive and stream
	// redundancy decide on, as a share of the outgoing payload. The default
	// is 20. Explicit zero disables them. DatagramDuplicate is a request by
	// the application and takes nothing from this budget.
	CopyBudgetPercent Change[int]
	ReceiveQueue      int
	StreamQueue       int
	// ReceiveBytes bounds the session queue, all streams, unopened
	// streams and datagrams awaiting a limiter decision. Every datagram
	// takes its payload plus a fixed overhead of a few hundred bytes, here
	// and in SendBytes and StreamReceiveBytes. Zero is 1 MiB.
	ReceiveBytes int64
	// SendBytes limits the memory of session and stream queues, payload and
	// the overhead described at ReceiveBytes,
	// including unsent capsules, pending replicas and native submissions.
	// The oldest eligible originals leave first. When protected entries
	// prevent admission, ordinary datagrams are refused without eviction.
	// Packet streams instead evict all eligible entries and keep the new
	// packet even if protected entries put the session over its limits.
	// An oversized datagram may occupy the queue alone. Replicas never
	// displace originals, and waiting ones leave first.
	// Zero selects 1 MiB. Negative values are invalid.
	SendBytes int64
	// StreamReceiveBytes bounds the memory each stream holds per
	// direction, payload and the overhead described at ReceiveBytes: its received datagram queue, and on the send side its
	// queued and in-flight datagrams together with its PacketStream
	// capsules not yet written. A packet that would exceed it drops the
	// oldest droppable entries until it fits, each counted as dropped; a
	// single packet larger than it is kept alone. Zero is
	// DefaultDatagramStreamBytes (512 KiB); a negative value is unlimited,
	// leaving the session limits as the bounds.
	StreamReceiveBytes int64
	// QueueDelay is the target queueing delay of every datagram
	// queue (the send queue, the session receive queue and each stream's):
	// once the datagrams leaving a queue have waited longer than it for
	// 100 ms, CoDel (RFC 8289) drops some as they leave, more the longer
	// the standing delay lasts, each counted as dropped; a datagram alone
	// in its queue is never dropped for its delay. The count and byte
	// bounds stay as memory bounds. Zero is 20 ms; a negative value turns
	// the delay bound off.
	QueueDelay time.Duration
}

// ShapingConfig configures session shaping settings.
type ShapingConfig struct {
	// Shaper is the initial direction policy. Nil uses shaping.Lightweight
	// without machines. Conn.Shaping().SetShaper(nil) disables shaping.
	Shaper *ShapingPolicy
	// Limits are the application's bounds on shaping: they only
	// tighten what the Shaping budget allows (shaping.Limits).
	Limits shaping.Limits
	// PreciseTimer meets shaping deadlines in place: the session's
	// timer is armed ahead by the host timer's observed lateness, at most
	// 2 ms, and its callback yields in a loop until the deadline, which costs
	// CPU time up to that lead on one goroutine per deadline. Off: deadlines
	// are met as the host timer allows.
	PreciseTimer bool
}

// SecurityConfig configures session security settings.
type SecurityConfig struct {
	// RecordPolicy chooses the record mode of each carrier this endpoint joins; nil is
	// always Sealed. PipeOptions.RecordMode wins over it.
	RecordPolicy RecordPolicy
	// AllowRecordMode is the acceptor's check of a Hello's mode; nil passes only Sealed.
	AllowRecordMode AllowRecordMode
	// EarlyData enables early data: stream data before the peer's
	// transport parameters arrive.
	EarlyData   EarlyData
	EpochPolicy EpochPolicy
}

// Hooks collects session callbacks and logging.
type Hooks struct {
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
	// backlog of Tracer.Backlog events per session.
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
}

// RuntimeConfig configures session runtime settings.
type RuntimeConfig struct {
	// ClockDomain selects the session clock and its sharing identity. The
	// process default uses the host's monotonic clock.
	// Tests and simulations that advance their own clock must set a domain
	// from NewClockDomain on every session: a nil domain follows the host
	// clock, not the simulated one.
	ClockDomain *ClockDomain
	Accounting  AccountingPolicy
}

// MultipathConfig configures session multipath settings.
type MultipathConfig struct {
	// PipeAuth configures the source of the session secret. Multipath
	// (SteadyAttachments above one) and resume need one: a PSK, a deferred PSK or the
	// exporter; on a secure first pipe the secure carrier is the source and
	// PipeAuth sets none of them. Without a source Start fails with
	// ErrInvalidConfig before a byte is written. A source is never dropped
	// because the peer did not offer it: flags that differ close the
	// session.
	PipeAuth PipeAuth
	// MaxLanes is the lanes accepted per inbound pipe. Zero is
	// DefaultMaxLanes (258); 1
	// accepts the stream lane only.
	MaxLanes int
	// ResumeTimeout enables resume with this grace period, at least 1 ms
	// (a fraction of a millisecond is rounded up). Zero is no resume; a
	// negative value is invalid. Resume needs a secret source (PipeAuth),
	// and a server session a Listener. The client can restore coverage with
	// a session controller or an explicit capacity change. The
	// controller dials as soon as the last pipe does not answer. That pipe
	// stays until the new one delivers, or for Liveness.DeadTimeout. The
	// grace period begins once the last pipe is gone.
	ResumeTimeout time.Duration
	// JoinEarlyHello is the size of a Hello's first batch in bytes: 0 takes
	// 8 KiB; a negative value sends no first batch. Larger batches outgrow
	// the first congestion window and delay both the Hello and the Reply.
	JoinEarlyHello int
	// SteadyAttachments defaults to one. Larger values offer multipath.
	SteadyAttachments int
	// JoinHeadroom defaults to eight. A pointer to zero disables headroom.
	JoinHeadroom *int
	// LocalCarriers defaults to twice the attachment limit, or twice
	// the unretired attachments of both ends while they exceed it.
	LocalCarriers int
	// PendingPeerJoins bounds the peer's Joins that wait for confirmation,
	// and the AuthorizeJoin calls in progress; a further Join waits for a
	// call to end within its join timeout. It defaults to
	// SteadyAttachments + JoinHeadroom, at least four.
	PendingPeerJoins int
	StabilityPolicy  StabilityPolicy
	AuthorizeJoin    JoinAuthorizer
	Topology         []CandidateRule
	Revision         uint64
}

// Timeouts bounds session setup, joins and inactivity.
type Timeouts struct {
	// HandshakeTimeout bounds the handshake of an outgoing session (Start), which completes only once the local transport
	// parameters are written and the peer's are processed. Zero selects
	// 10 s. A negative value disables the timeout. JoinTimeout bounds joins
	// separately. Inbound sessions take ListenerConfig.Limits.HandshakeTimeout; a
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
	// MaxIdleTimeout is max_idle_timeout, the time without inbound
	// activity after which the session closes. Zero is 30 s; a negative
	// value announces no idle timeout; a positive one is at least 1 ms.
	MaxIdleTimeout time.Duration
}

// EpochPolicy controls session key rotation.
type EpochPolicy struct {
	// Period, Joins, AfterFirstPipe and AfterResume
	// are the policy of session epochs, the key exchanges that evolve the
	// session secret. A multipath session advances its epoch after Period
	// in one epoch, after Joins joins in it, once when its first Sealed or
	// Bound pipe exists if its secret comes from a TLS exporter or a pre-shared
	// key (AfterFirstPipe), and once after a suspension ends
	// (AfterResume). Zero Period and Joins are the defaults,
	// every hour and every 65536 joins; a negative one turns that trigger
	// off. The two switches are on by default; SwitchOff turns theirs off.
	Period         time.Duration
	Joins          int
	AfterFirstPipe Switch
	AfterResume    Switch
}

// Windows sizes flow control and buffering.
type Windows struct {
	// InitialStreamReceiveWindow is the initial receive window of a
	// stream, in bytes. Zero is 256 KiB; a negative value is invalid.
	InitialStreamReceiveWindow int64
	// MaxStreamReceiveWindow caps the auto-tuning of a stream's window, in
	// bytes. Zero is automatic: a 64 MiB floor that grows within the memory
	// budget; a negative value is invalid.
	MaxStreamReceiveWindow int64
	// LatencyBudget is the queueing below the session that the sender's
	// limiter allows. Zero is 100 us; a negative value is invalid.
	LatencyBudget time.Duration
	// InitialConnectionReceiveWindow is the initial session window, in
	// bytes. Zero is 1 MiB; a negative value is invalid.
	InitialConnectionReceiveWindow int64
	// MaxConnectionReceiveWindow caps the session window, in bytes. Zero
	// is automatic: a 96 MiB floor; a negative value is invalid.
	MaxConnectionReceiveWindow int64
	// ReceiveLoanBudget bounds backing bytes retained by ReadChunk and
	// writes forwarded from it. Zero uses 8 MiB. Ordinary Read does not
	// reserve loan budget.
	ReceiveLoanBudget int64
	// SendBuffer bounds unsent stream bytes across the session. Zero selects 4 MiB.
	SendBuffer int64
}

// DatagramLimiter holds the limiters of the two datagram directions.
type DatagramLimiter struct {
	Send, Receive Limiter
}

// EarlyData permits STREAM frames in a carrier's plain QMux-02 resumption
// context, under the remembered parameters of that context.
type EarlyData struct {
	// Remembered are parameters for this specific plain QMux resumption
	// context. A remembered zmux block cannot authorize early data.
	Remembered []byte

	// ReturnBeforeEstablished allows Start to return during the parameter
	// exchange. A listener always waits for both directions before publication.
	ReturnBeforeEstablished bool
	// PlainQMux declares that the carrier's resumption context is bound to
	// plain QMux. Set it only when the carrier can prove that binding. On a
	// client it authorizes sending early data with Remembered; on a server
	// it is the evidence for early data the carrier accepted
	// (adapter.EarlyServerCarrier): without it every application frame of that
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
	// adapter.KeyingMaterialExporter, or TLS/QUIC this process terminates), read
	// when the peer's parameters arrive; a failed read closes the session
	// with INTERNAL_ERROR. A carrier without an exporter (no TLS, or TLS
	// ended at a proxy, and no transform of its own) makes Start fail with
	// ErrInvalidConfig. An intermediary that terminates TLS on both sides
	// leaves the ends with different exporters, so that joins fail: the
	// binding to the exporter, or a client that pins the server, is what
	// proves the handshake end to end, not the presence of TLS.
	Exporter bool
	// DeferredPSK offers a PSK (the P flag) that the application supplies
	// after establishment with Conn.Security().SetJoinSecret, for example once it
	// authenticated the peer over the session. Until then no join key
	// exists: local joins fail with ErrJoinPending and the peer's
	// joins are held (JoinDetails.WaitedForKeys) for at most
	// JoinTimeout, then closed silently; a session that loses its
	// pipes before the secret cannot resume. It combines with Exporter
	// as a static PSK does, and the peer may have the same bytes as a
	// static PSK. It must not be combined with PSK.
	DeferredPSK bool
	// EndToEnd declares in advance what Conn.Security().DeclareEndToEnd declares: the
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
	if c.Shaping.Shaper != nil {
		p := *c.Shaping.Shaper
		cp.Shaping.Shaper = &p
	}
	cp.Shaping.Limits = c.Shaping.Limits.Clone()
	return &cp
}

// handshakeTimeout is the effective HandshakeTimeout; c may be nil.
func (c *Config) handshakeTimeout() time.Duration {
	if c == nil {
		return time.Duration(core.DefaultHandshakeTimeout)
	}
	return setting.Timeout(c.Timeouts.HandshakeTimeout, time.Duration(core.DefaultHandshakeTimeout))
}

// joinTimeout is the effective JoinTimeout; c may be nil (a negative
// value does not pass coreConfig).
func (c *Config) joinTimeout() time.Duration {
	if c == nil || c.Timeouts.JoinTimeout <= 0 {
		return DefaultJoinTimeout
	}
	return c.Timeouts.JoinTimeout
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
		return fmt.Errorf("%w: %s=%v, use zero, a negative duration or at least 1 s", ErrInvalidConfig, what, v)
	}
	return nil
}

// checkProbeJitter reports a probe jitter of 1 or more, or NaN (a negative
// jitter is 0).
func checkProbeJitter(v float64, what string) error {
	if !(v < 1) { // NaN included
		return fmt.Errorf("%w: %s=%v, use a number below 1", ErrInvalidConfig, what, v)
	}
	return nil
}

// checkLimits reports shaping limits outside their ranges.
func checkLimits(l *shaping.Limits) error {
	if err := l.Validate(); err != nil {
		return fmt.Errorf("%w: Config.Shaping.Limits: %w", ErrInvalidConfig, err)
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
			return b, fmt.Errorf("%w: Config.Shaping.Shaper.DirectionBudget: direction budget callback panicked, return a valid budget: %w", ErrInvalidConfig, errConfigPanic)
		}
	}
	if draw != nil && !safeLog(l, "ShapingPolicy.Budget", func() { b = draw() }) {
		return b, fmt.Errorf("%w: Config.Shaping.Shaper.Budget: budget callback panicked, return a valid budget: %w", ErrInvalidConfig, errConfigPanic)
	}
	if err := b.Validate(); err != nil {
		return b, fmt.Errorf("%w: Config.Shaping.Shaper budget: %w", ErrInvalidConfig, err)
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

func configRange(path string, value, high any) error {
	return fmt.Errorf("%s=%v: use a value in [0, %v]: %w", path, value, high, ErrInvalidConfig)
}

func configError(format string, args ...any) error {
	return fmt.Errorf(format+": %w", append(args, ErrInvalidConfig)...)
}

func configNonnegative(path string, value any) error {
	return fmt.Errorf("%s=%v: use zero or a positive value: %w", path, value, ErrInvalidConfig)
}

// coreSettings resolves the static session settings, including local limits.
// The listener can offer them before the session's shaping policy is known.
func (c *Config) coreSettings(role, transport core.Role) (core.Config, error) {
	cc := core.DefaultConfig()
	cc.Role, cc.TransportRole = role, transport
	cc.PathAdvice = c.Hooks.Tracer != nil && c.Hooks.Tracer.Event != nil
	cc.TraceStreams = c.Hooks.Tracer != nil && c.Hooks.Tracer.Event != nil && c.Hooks.Tracer.StreamEvents
	l := &cc.Local
	if c.Scheduling.PeerQuality {
		l.Has |= wire.HasPeerQuality
	}
	p := &c.Scheduling
	cc.QueueDelayWindow = core.Duration(p.QueueDelayWindow)
	if c.Scheduling.QueueDelayWindow < 0 {
		return cc, configNonnegative("Config.Scheduling.QueueDelayWindow", c.Scheduling.QueueDelayWindow)
	}
	if c.Windows.LatencyBudget < 0 {
		return cc, configNonnegative("Config.Windows.LatencyBudget", c.Windows.LatencyBudget)
	}
	if c.Windows.InitialStreamReceiveWindow < 0 || c.Windows.InitialStreamReceiveWindow > varint.MaxVarint {
		return cc, configRange("Config.Windows.InitialStreamReceiveWindow", c.Windows.InitialStreamReceiveWindow, int64(varint.MaxVarint))
	}
	if c.Windows.MaxStreamReceiveWindow < 0 {
		return cc, configNonnegative("Config.Windows.MaxStreamReceiveWindow", c.Windows.MaxStreamReceiveWindow)
	}
	if c.Windows.InitialConnectionReceiveWindow < 0 || c.Windows.InitialConnectionReceiveWindow > varint.MaxVarint {
		return cc, configRange("Config.Windows.InitialConnectionReceiveWindow", c.Windows.InitialConnectionReceiveWindow, int64(varint.MaxVarint))
	}
	if c.Windows.MaxConnectionReceiveWindow < 0 {
		return cc, configNonnegative("Config.Windows.MaxConnectionReceiveWindow", c.Windows.MaxConnectionReceiveWindow)
	}
	if c.Windows.ReceiveLoanBudget < 0 {
		return cc, configNonnegative("Config.Windows.ReceiveLoanBudget", c.Windows.ReceiveLoanBudget)
	}
	if c.Windows.SendBuffer < 0 {
		return cc, configNonnegative("Config.Windows.SendBuffer", c.Windows.SendBuffer)
	}
	if c.Datagram.ReceiveBytes < 0 {
		return cc, configNonnegative("Config.Datagram.ReceiveBytes", c.Datagram.ReceiveBytes)
	}
	if c.Datagram.SendBytes < 0 {
		return cc, configNonnegative("Config.Datagram.SendBytes", c.Datagram.SendBytes)
	}
	if c.Multipath.MaxLanes < 0 || uint64(c.Multipath.MaxLanes) > varint.MaxVarint {
		return cc, configRange("Config.Multipath.MaxLanes", c.Multipath.MaxLanes, int64(varint.MaxVarint))
	}
	if c.Multipath.ResumeTimeout < 0 {
		return cc, configNonnegative("Config.Multipath.ResumeTimeout", c.Multipath.ResumeTimeout)
	}
	if c.Timeouts.JoinTimeout < 0 || c.Timeouts.JoinTimeout > MaxJoinTimeout {
		return cc, configRange("Config.Timeouts.JoinTimeout", c.Timeouts.JoinTimeout, MaxJoinTimeout)
	}
	if c.Scheduling.OverflowDelay < 0 {
		return cc, configNonnegative("Config.Scheduling.OverflowDelay", c.Scheduling.OverflowDelay)
	}
	if c.Scheduling.SpreadChunk < 0 || c.Scheduling.SpreadChunk > math.MaxInt32 {
		return cc, configRange("Config.Scheduling.SpreadChunk", c.Scheduling.SpreadChunk, math.MaxInt32)
	}
	if c.Runtime.Accounting.SourceLimit < 0 {
		return cc, configNonnegative("Config.Runtime.Accounting.SourceLimit", c.Runtime.Accounting.SourceLimit)
	}
	if t := c.Hooks.Tracer; t != nil && t.Backlog < 0 {
		return cc, configNonnegative("Config.Hooks.Tracer.Backlog", t.Backlog)
	}
	if !validScheduler(p.Scheduler) {
		return cc, fmt.Errorf("%w: Config.Scheduling.Scheduler=%T, use nil or a scheduler constructor", ErrInvalidConfig, p.Scheduler)
	}
	if !validScheduler(p.ReceiveScheduler) {
		return cc, fmt.Errorf("%w: Config.Scheduling.ReceiveScheduler=%T, use nil or a scheduler constructor", ErrInvalidConfig, p.ReceiveScheduler)
	}
	if c.Multipath.ResumeTimeout > 0 && c.Multipath.ResumeTimeout < time.Millisecond {
		return cc, fmt.Errorf("%w: Config.Multipath.ResumeTimeout=%v, use zero or at least 1 ms", ErrInvalidConfig, c.Multipath.ResumeTimeout)
	}
	cc.HandshakeTimeout = core.Duration(c.handshakeTimeout())
	cc.JoinTimeout = core.Duration(c.joinTimeout())
	cc.EpochPeriod, cc.EpochJoins = core.Duration(c.Security.EpochPolicy.Period), int64(c.Security.EpochPolicy.Joins)
	cc.NoEpochAfterFirstPipe, cc.NoEpochAfterResume = !c.Security.EpochPolicy.AfterFirstPipe.On(), !c.Security.EpochPolicy.AfterResume.On()
	switch {
	case c.Timeouts.MaxIdleTimeout < 0:
		// No idle timeout: neither sent nor applied locally.
		l.Has &^= wire.HasIdle
		l.MaxIdleTimeout = 0
	case c.Timeouts.MaxIdleTimeout > 0 && c.Timeouts.MaxIdleTimeout < time.Millisecond:
		// The parameter is in milliseconds and its 0 means none.
		return cc, fmt.Errorf("%w: Config.Timeouts.MaxIdleTimeout=%v, use zero or at least 1 ms", ErrInvalidConfig, c.Timeouts.MaxIdleTimeout)
	case c.Timeouts.MaxIdleTimeout > 0:
		cc.IdleTimeout = core.Duration(c.Timeouts.MaxIdleTimeout)
		l.MaxIdleTimeout = wireMilliseconds(c.Timeouts.MaxIdleTimeout)
	}
	clv, err := c.Scheduling.Liveness.coreAt("Config.Scheduling.Liveness")
	if err != nil {
		return cc, err
	}
	cc.SetLiveness(clv)
	if v := uint64(c.Windows.InitialStreamReceiveWindow); v != 0 {
		l.MaxStreamDataBidiLoc, l.MaxStreamDataBidiRem, l.MaxStreamDataUni = v, v, v
	}
	if v := uint64(c.Windows.InitialConnectionReceiveWindow); v != 0 {
		l.InitialMaxData = v
	}
	cc.StreamWindowCap = uint64(c.Windows.MaxStreamReceiveWindow)
	cc.ConnWindowCap = uint64(c.Windows.MaxConnectionReceiveWindow)
	if c.Windows.LatencyBudget > 0 {
		cc.LatencyBudget = core.Duration(c.Windows.LatencyBudget)
	}
	if c.MemoryBudget != nil {
		cc.Budget = c.MemoryBudget.ledger()
	}
	switch {
	case c.MaxIncomingStreams < 0:
		l.MaxStreamsBidi = 0
	case c.MaxIncomingStreams > 0:
		if c.MaxIncomingStreams > MaxStreamCredit {
			return cc, fmt.Errorf("%w: Config.MaxIncomingStreams=%d, use at most %d", ErrInvalidConfig, c.MaxIncomingStreams, MaxStreamCredit)
		}
		l.MaxStreamsBidi = uint64(c.MaxIncomingStreams)
	}
	switch {
	case c.MaxIncomingUniStreams < 0:
		cc.StagedUni, l.MaxStreamsUni = false, 0
	case c.MaxIncomingUniStreams > MaxStreamCredit:
		return cc, fmt.Errorf("%w: Config.MaxIncomingUniStreams=%d, use at most %d", ErrInvalidConfig, c.MaxIncomingUniStreams, MaxStreamCredit)
	case c.MaxIncomingUniStreams > 0:
		cc.StagedUni, l.MaxStreamsUni = false, uint64(c.MaxIncomingUniStreams)
	}
	if c.MaxPreamble < 0 || c.MaxPreamble > wire.MaxPreambleSize {
		return cc, configRange("Config.MaxPreamble", c.MaxPreamble, wire.MaxPreambleSize)
	}
	if c.MaxPreamble > 0 {
		l.Preamble = uint64(c.MaxPreamble)
	}
	// The protocol wants at most the sender's own initial stream windows.
	l.Preamble = min(l.Preamble, l.MaxStreamDataBidiRem, l.MaxStreamDataUni)
	if c.Datagram.FrameSize < 0 || c.Datagram.FrameSize > wire.MaxRecordSize {
		return cc, configRange("Config.Datagram.FrameSize", c.Datagram.FrameSize, wire.MaxRecordSize)
	}
	if c.Datagram.FrameSize > 0 {
		cc.DatagramFrameCap = uint64(c.Datagram.FrameSize)
	}
	if c.EnableDatagrams {
		l.Has |= wire.HasDatagram
		l.MaxDatagramFrameSize = cc.DatagramFrameCap
	}
	if c.Datagram.DedupWindow != 0 && c.Datagram.DedupWindow < 64 {
		return cc, fmt.Errorf("%w: Config.Datagram.DedupWindow=%d, use zero or at least 64", ErrInvalidConfig, c.Datagram.DedupWindow)
	}
	if err := c.Datagram.Defaults.validateAt("Config.Datagram.Defaults"); err != nil {
		return cc, err
	}
	if c.Datagram.CopyLimit < 0 {
		return cc, configNonnegative("Config.Datagram.CopyLimit", c.Datagram.CopyLimit)
	}
	cc.DatagramCopyLimit = c.Datagram.CopyLimit
	if rate, set := c.Datagram.CopyBudgetPercent.get(); set {
		if rate < 0 || rate > 100 {
			return cc, configRange("Config.Datagram.CopyBudgetPercent", rate, 100)
		}
		cc.ReplicaPercent = rate
	}
	cc.DgramWindow = c.Datagram.DedupWindow
	cc.DgramSendQ = max(0, c.Datagram.SendQueue)
	cc.DgramRecvQ = max(0, c.Datagram.ReceiveQueue)
	cc.DgramStreamQ = max(0, c.Datagram.StreamQueue)
	if c.Datagram.ReceiveBytes > 0 {
		cc.DgramRecvSize = uint64(c.Datagram.ReceiveBytes)
	}
	if c.Datagram.SendBytes > 0 {
		cc.DatagramSendBytes = int(min(c.Datagram.SendBytes, math.MaxInt))
	}
	switch {
	case c.Datagram.StreamReceiveBytes < 0:
		cc.DgramStreamSize = 0 // unlimited
	case c.Datagram.StreamReceiveBytes > 0:
		cc.DgramStreamSize = uint64(c.Datagram.StreamReceiveBytes)
	}
	switch {
	case c.Datagram.QueueDelay < 0:
		cc.DgramTarget = 0 // off
	case c.Datagram.QueueDelay > 0:
		cc.DgramTarget = core.Duration(c.Datagram.QueueDelay)
	}
	if c.Windows.ReceiveLoanBudget > 0 {
		cc.ReceiveLoanBudget = c.Windows.ReceiveLoanBudget
	}
	if c.Windows.SendBuffer > 0 {
		cc.SendBuffer = uint64(c.Windows.SendBuffer)
	}
	if c.Multipath.MaxLanes > 0 {
		l.MaxLanes = uint64(c.Multipath.MaxLanes)
	}
	policy, err := c.Multipath.policy().resolve("Config.Multipath")
	if err != nil {
		return cc, err
	}
	cc.SessionPolicy = policy
	cc.Resume = core.Duration(c.Multipath.ResumeTimeout)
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
	if c.Scheduling.Scheduler != nil {
		cc.Policy = c.Scheduling.Scheduler.policy()
	}
	a := &c.Multipath.PipeAuth
	cc.Declared = a.EndToEnd
	cc.JoinEarlyHello = 8 << 10
	switch {
	case c.Multipath.JoinEarlyHello < 0:
		cc.JoinEarlyHello = 0
	case c.Multipath.JoinEarlyHello > 0:
		cc.JoinEarlyHello = c.Multipath.JoinEarlyHello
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
			l.ResumeGrace = wireMilliseconds(c.Multipath.ResumeTimeout)
		}
	}
	if role == core.RoleAuto {
		l.Has |= wire.HasRole
		l.Role = wire.RoleAuto
	}
	cc.DgramRecvLimited = c.Datagram.Limiter.Receive != nil
	if c.Security.EarlyData.PlainQMux && c.Security.EarlyData.Replayable {
		cc.EarlyPlainQMux = true
		cc.EarlyRemembered = decodeRemembered(c.Security.EarlyData.Remembered)
	}

	if e := &c.Security.EarlyData; e.HoldFirstFlight {
		if role != core.RoleInitiator {
			return cc, fmt.Errorf("%w: Config.Security.EarlyData.HoldFirstFlight=true, use false unless initiating", ErrInvalidConfig)
		}
		cc.HoldFirstFlight = true
	}
	return cc, checkLimits(&c.Shaping.Limits)
}

func (c *Config) configureShaping(cc *core.Config) error {
	cc.ShapeLimits = c.Shaping.Limits.Clone()
	cc.ShapeBudget = shapeacct.LightweightBudget()
	selected := cc.ShapeBudget
	if c.Shaping.Shaper != nil {
		budget, err := c.Shaping.Shaper.resolve(c.Hooks.Logger, cc.TransportRole)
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
		return fmt.Errorf("%w: Config.Shaping.Shaper budget is invalid, supply a valid budget or leave it unset", ErrInvalidConfig)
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
