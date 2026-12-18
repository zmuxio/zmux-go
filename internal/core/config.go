package core

import (
	"reflect"
	"time"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
)

// Role is the role argument of session creation.
type Role uint8

const (
	RoleInitiator Role = iota
	RoleResponder
	RoleAuto
)

// Policy names a built-in scheduling policy.
type Policy uint8

const (
	PolicyAffinity Policy = iota
	PolicySessionAffinity
	PolicySpreadETA
	PolicySpreadRoundRobin
	PolicySpreadRateWeighted
	PolicyCustom
)

// Config is the resolved configuration of a session. The public package
// fills it from zmux.Config; the trace runner from a profile. Durations
// are nanoseconds; Never-like values are math.MaxInt64.
type Config struct {
	sessionSettings
	// EarlyRemembered are the peer parameters remembered from an earlier
	// session: a client sends early streams in carrier early data under
	// them; nil: none.
	EarlyRemembered   *wire.Params
	HandshakeDeadline *time.Time // listener deadline including time spent selecting the session
	ShapeFactory      Factory    // initial factory, installed with ShapeBudget
	SessionPolicy     SessionPolicy
	// HoldHandshake leaves the handshake deadline unarmed until
	// ArmHandshake: a listener's provisional session, whose setup judges
	// the deadline until the session adopts its carrier.
	HoldHandshake bool
	// Test hooks; never set from production configuration.
	Test TestHooks
	// UniTarget: see StagedUni.
	UniTarget         uint64
	joinHold          uint64
	receiveSlots      [2]uint64 // peer direction commitments at bootstrap
	receiveTargets    [2]uint64 // desired peer concurrency after bootstrap
	ReceiveLoanBudget int64     // zero: defaultLoanCap
	// Declared: pipe 0 is end to end from the start (a secure first pipe, or the
	// host declared it in configuration). Otherwise DeclareEndToEnd says so.
	Declared bool
	// StagedUni: initial_max_streams_uni is a staged value raised to
	// UniTarget on the first AcceptUni.
	StagedUni      bool
	EarlyPlainQMux bool
	// EarlyCarrier: the bootstrap carrier reports a verdict on its early
	// data (the zmux floor's early sends then wait for it, as remembered
	// parameters' do).
	EarlyCarrier bool
	// HoldFirstFlight: pipe 0 writes nothing until ReleaseFirstFlight.
	HoldFirstFlight bool
}

// sessionSettings excludes admission reservations, the early-data
// transcript, and the initial policy (promoted to Session.policy).
type sessionSettings struct {
	RTTEvidenceValidity, MinRTTEvidenceValidity Duration

	Budget *Budget // session or listener budget
	// Exporter reads the exporter of pipe 0's innermost end-to-end
	// handshake (E flag); called once, while the peer's parameters are
	// processed; nil: none.
	Exporter    func() ([]byte, error)
	ShapeLimits shaping.Limits
	ShapeBudget *shaping.Budget // nil at creation: Lightweight; nil after ConfigureShaper: disabled
	// LocatorPrefix is the instance identifier that begins every local Locator.
	LocatorPrefix []byte
	PSK           []byte
	// Local is exactly what the endpoint sends (GREASE included).
	Local             wire.Params
	DatagramOptions   DatagramOptions
	ReplicaPercent    int
	DatagramFrameCap  uint64 // configured frame cap, also used by stream-only replica accounting
	DatagramCopyLimit int
	HandshakeTimeout  Duration
	JoinTimeout       Duration // the deadline of joins and lane confirmations
	KeepAlive         Duration // 0 = off; capped at half the effective idle timeout
	StreamWindowCap   uint64   // 0 = auto (64 MiB floor + budget)
	ConnWindowCap     uint64   // 0 = auto (96 MiB floor + budget)
	LatencyBudget     Duration // B of auto-tuning
	receiveHold       uint64   // physical commitment taken before publishing Local.InitialMaxData
	SendBuffer        uint64
	DgramWindow       int
	// DatagramSendBytes bounds the send payload bytes (send_bytes).
	DatagramSendBytes int
	DgramSendQ        int
	DgramRecvQ        int
	// DgramStreamQ counts a stream's queued datagrams per direction, capsules
	// included on the send side; negative sets no count.
	DgramStreamQ  int
	DgramRecvSize uint64
	// DgramStreamSize bounds the payload bytes a stream holds per
	// direction: its received datagram queue, and its send charge
	// (streamSendCharge); 0 = unlimited.
	DgramStreamSize uint64
	// DgramTarget is the CoDel target of every datagram queue: a datagram
	// whose queue has held datagrams longer than it for an interval is
	// dropped as it leaves; 0 = off.
	DgramTarget      Duration
	Resume           Duration
	IdleTimeout      Duration // exact local override; zero uses Local.MaxIdleTimeout
	SpreadChunk      int
	SuspectFloor     Duration
	DeadTimeout      Duration // 0 = default; <0 = stall-based failure off
	Probation        Duration // <0 = default
	OverflowDelay    Duration
	StandbyProbe     Duration
	ProbeInterval    Duration
	ProbeJitter      float64 // 0 <= j < 1; 0: a fixed schedule
	EpochPeriod      Duration
	EpochJoins       int64
	ClockOrigin      time.Time // host monotonic origin for carrier counter times
	QueueDelayWindow Duration  // zero uses measurementWindow
	// JoinEarlyHello is the size of a Hello's first batch; 0 sends none.
	JoinEarlyHello  int
	ReplicaStandby  bool
	DatagramUrgency uint8
	// DeferredPSK: the PSK (P flag) is supplied after establishment
	// (SetJoinSecret); until then no join key exists.
	DeferredPSK bool
	// SecureFirstPipe: the first pipe uses the secure carrier.
	SecureFirstPipe bool
	// FirstPipeMode is the record mode of a secure first pipe.
	FirstPipeMode join.Mode
	// EpochPeriod and EpochJoins are the epoch policy: an exchange after this
	// time or this many joins in one epoch; zero is the default, negative off.
	// NoEpochAfterFirstPipe and NoEpochAfterResume turn off the exchange after
	// the first Sealed or Bound pipe of a session whose secret does not come
	// from the secure carrier, and the one after a suspension ends.
	NoEpochAfterFirstPipe bool
	NoEpochAfterResume    bool
	// The one-byte fields, together at the end for the layout, in the
	// order of the groups above.
	Role Role
	// TransportRole is the carrier role used when role negotiation is not in
	// use (who dialled the bootstrap carrier).
	TransportRole Role
	NoAutotune    bool // fixed windows (tests)
	// WindowPredicate: session window growth waits for the application's
	// predicate (the driver runs it).
	WindowPredicate bool
	// DgramRecvLimited: received datagrams wait for the driver's receive
	// limiter before they are queued.
	DgramRecvLimited bool
	Policy           Policy
	Redundancy       bool
	PathAdvice       bool // a host consumes sustained path quality events
	TraceStreams     bool // opt-in stream placement and receive-gap tracing
}

// RuntimeConfig holds settings still in use after admission. Treat it as read-only outside the session.
type RuntimeConfig struct {
	sessionSettings
	Test *TestHooks
}

var noTestHooks TestHooks

func (c *Config) runtimeConfig() RuntimeConfig {
	h := &noTestHooks
	if !reflect.ValueOf(&c.Test).Elem().IsZero() {
		hooks := c.Test
		h = &hooks
	}
	return RuntimeConfig{sessionSettings: c.sessionSettings, Test: h}
}

// TestHooks are the trace runner's deterministic values.
type TestHooks struct {
	DatagramHoldCount *int
	GreaseTLV         *wire.TLV
	PipeRTT           map[uint64]Duration
	// EpochLocatorPrefix, when set, makes the Locator of epoch e this prefix and
	// e in decimal ASCII, for traces.
	EpochLocatorPrefix []byte
	DatagramSequence   uint64
	DatagramHoldTime   Duration
	PingSeqStart       uint64
	RTT                Duration
	PipeCap            int
	// Seed seeds the session's random source of non-secret draws (probe
	// jitter); 0: a random seed. Honoured without Enabled.
	Seed           uint64
	NoPrefixRepair bool
	Enabled        bool
}

const defaultDatagramCopyLimit = 2

// DefaultDatagramStreamBytes is the default DgramStreamSize.
const DefaultDatagramStreamBytes = 512 << 10

// DefaultConfig returns the default configuration with the local
// parameters a zmux endpoint sends.
func DefaultConfig() Config {
	c := Config{
		RTTEvidenceValidity:    measurementWindow,
		MinRTTEvidenceValidity: 300 * Second,

		ReplicaPercent:    20,
		DatagramCopyLimit: defaultDatagramCopyLimit,
		DatagramFrameCap:  wire.MaxRecordSize,
		Role:              RoleInitiator,
		TransportRole:     RoleInitiator,
		HandshakeTimeout:  DefaultHandshakeTimeout,
		JoinTimeout:       DefaultHandshakeTimeout,
		KeepAlive:         DefaultKeepAlive,
		StagedUni:         true,
		UniTarget:         256,
		LatencyBudget:     100 * Microsecond,
		SendBuffer:        4 << 20,
		DgramWindow:       1024,
		DatagramUrgency:   3,
		DatagramSendBytes: 1 << 20,
		DgramSendQ:        64,
		DgramRecvQ:        128,
		DgramStreamQ:      32,
		DgramRecvSize:     1 << 20,
		DgramStreamSize:   DefaultDatagramStreamBytes,
		DgramTarget:       DefaultDgramTarget,
		SessionPolicy:     SessionPolicy{Limits: DefaultCapacityLimits()},
		SpreadChunk:       16384,
		SuspectFloor:      250 * Millisecond,
		Probation:         -1,
		OverflowDelay:     Second,
		StandbyProbe:      Second,
		ProbeInterval:     15 * Second,
		ProbeJitter:       DefaultProbeJitter,
		Redundancy:        true,
	}
	p := &c.Local
	p.Has = wire.HasIdle | wire.HasMaxData | wire.HasBidiLocal | wire.HasBidiRemote | wire.HasUni |
		wire.HasStreamsBidi | wire.HasStreamsUni | wire.HasResetAt | wire.HasRecordSize |
		wire.HasFamily | wire.HasGoAway | wire.HasPreamble | wire.HasPriority | wire.HasPipeAck | wire.HasAckTime | wire.HasLanes
	p.MaxIdleTimeout = uint64(DefaultIdleTimeout / Millisecond)
	p.InitialMaxData = 1 << 20
	p.MaxStreamDataBidiLoc = defaultStreamWindow
	p.MaxStreamDataBidiRem = defaultStreamWindow
	p.MaxStreamDataUni = defaultStreamWindow
	p.MaxStreamsBidi = 256
	p.MaxStreamsUni = 16
	p.MaxRecordSize = wire.MaxRecordSize
	p.Preamble = 4096
	p.MaxLanes = DefaultMaxLanes
	return c
}

const defaultStreamWindow = 256 << 10
