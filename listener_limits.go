package zmux

import (
	"fmt"
	"net"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/setting"
)

// ListenerLimits are the bounds of a Listener that SetLimits changes while
// it runs; ListenerConfig embeds them for their initial values.
//
// The other settings are fixed for the listener's life: Backlog (the
// capacity of the accept queue), InstanceID, the callbacks and Config.
// The bounds of a session itself are its Config: SessionConfig, called for
// every new session, returns the Config current at the time; an established
// session keeps the Config it started with. The setup of an inbound carrier
// and its session is the listener's: HandshakeTimeout, FirstRecordTimeout
// and PendingJoinTimeout are fixed for a carrier on its arrival.
type ListenerLimits struct {
	// MaxSuspended bounds the suspended sessions it holds. Zero is 1024;
	// the longest-suspended are closed with ZMUX_RESUME_TIMEOUT.
	MaxSuspended int
	// MaxPending bounds the carriers of the listener before they belong to
	// a session: a carrier holds one of its slots from its arrival, through
	// its handshake, the admission, the inbound transform, a split half's
	// wait for its partner, the classification, join verification and the
	// exchange of transport parameters, and through a stall, until it
	// enters a session, is closed or is handed to a fallback. Zero is 1024;
	// a negative value is unlimited. When every slot is taken, a new
	// carrier closes the oldest stalled carrier to take its slot, or, with
	// none stalled, is closed at once (ListenerStats.Rejected). Stalled
	// carriers hold at most half of MaxPending; a carrier to be stalled
	// beyond that is closed (AdmissionStats.StallOverflow).
	MaxPending int
	// MaxPendingPerSource bounds those carriers per source (zero: 8),
	// stalled ones included: a new carrier beyond it is refused, and a
	// source holds at most MaxPendingPerSource - 1 stalled carriers, a
	// carrier to be stalled beyond that being closed. A source is a client
	// address aggregated to its source prefix (SourcePrefixV4,
	// SourcePrefixV6); deployments behind a carrier-grade NAT raise it.
	// The minimum is 2. Each half of a split bootstrap holds a slot
	// until the pair is complete.
	MaxPendingPerSource int
	// FirstRecordTimeout closes a carrier whose first record does not
	// arrive in time after the last handshake phase, the admission or
	// split pairing. WrapPipe shares the interval unless it runs a
	// handshake phase: an ordinary transform that only inspects the
	// carrier does not widen it. Zero selects 2 s, negative disables it.
	FirstRecordTimeout time.Duration
	// HandshakeTimeout bounds the setup of an inbound carrier and of the
	// session it makes. Measured from arrival, it bounds every handshake
	// phase: the outer handshake (TLS, an HTTP upgrade, QUIC), a secure
	// Establish from its identification until Commit, and the handshake
	// the listener runs on a half that WrapPipe introduces (such as an
	// unstarted *tls.Conn). The end of a handshake phase restarts the
	// first-record interval. Measured from the end of the last handshake
	// phase or from split pairing, it bounds a split half's wait for its
	// partner and the new session's parameter exchange, including
	// SessionConfig and shaping delays. Zero selects 10 s; a negative value
	// disables it. Outgoing sessions use Config.HandshakeTimeout instead,
	// which the listener's Config and every Config that OfferConfig or
	// SessionConfig returns must leave zero.
	HandshakeTimeout time.Duration
	// PendingJoinTimeout bounds a Join whose locator names a session this
	// listener has offered but not yet published, from classification of
	// the Join to its confirmation. A Join to a published session uses that
	// session's Config.JoinTimeout. Which one applies is fixed when the
	// Join looks up its locator: a Join that waits for a session keeps
	// PendingJoinTimeout after that session is published. Zero selects DefaultJoinTimeout (10 s);
	// it cannot be no timeout, so a negative value is invalid, and so is one
	// above the maximum join deadline of 60 s.
	PendingJoinTimeout time.Duration
	// SessionReceiveGrowthLimit bounds how many physical bytes a session
	// may add to its receive window reservation after admission. Zero uses
	// a quarter of the current MemoryBudget, or no cap if it is unlimited.
	// A negative value removes the per-session cap. MemoryBudget still
	// bounds all reservations.
	SessionReceiveGrowthLimit int64
	// SourcePrefixV4 and SourcePrefixV6 aggregate a source to its prefix:
	// an IPv4 source (an IPv4-mapped IPv6 one included) counts by its first
	// *SourcePrefixV4 bits (0 to 32; nil: 32, the address on its own), an
	// IPv6 source by its first *SourcePrefixV6 bits (0 to 128; nil: 64),
	// ports and zones ignored. An explicit 0 is valid and aggregates every
	// source of that family into one. This one aggregation is used by
	// everything the listener keeps per source: the MaxPendingPerSource
	// slots, the count of a source's stalled carriers and the stall
	// duration (ListenerAdapter.StallDuration). A shorter prefix groups
	// more clients into one share, which tightens the bound against one
	// network and lets its clients crowd each other out; the defaults suit
	// public listeners. A value beyond the address length is invalid.
	// After SetLimits, new carriers count at the new prefixes at once; a
	// carrier already held keeps the source it was counted under until it
	// leaves.
	SourcePrefixV4, SourcePrefixV6 *int
}

// resolvePrefix is the prefix length p sets, def for nil, in a pointer of
// its own; false beyond 0..maxBits.
func resolvePrefix(p *int, def, maxBits int) (*int, bool) {
	v := def
	if p != nil {
		v = *p
	}
	return &v, v >= 0 && v <= maxBits
}

// resolve validates the limits and fills in the defaults.
func (r ListenerLimits) resolve() (ListenerLimits, error) {
	if r.MaxSuspended < 0 {
		return r, fmt.Errorf("%w: negative ListenerConfig count", ErrInvalidConfig)
	}
	if r.MaxSuspended == 0 {
		r.MaxSuspended = defaultMaxSuspended
	}
	if r.MaxPending == 0 {
		r.MaxPending = core.DefaultMaxPending
	} else if r.MaxPending < 0 {
		r.MaxPending = -1
	}
	if r.MaxPendingPerSource == 0 {
		r.MaxPendingPerSource = core.DefaultMaxPendingPerSource
	} else if r.MaxPendingPerSource < 2 {
		return r, fmt.Errorf("%w: MaxPendingPerSource must be at least 2", ErrInvalidConfig)
	}
	if r.FirstRecordTimeout == 0 {
		r.FirstRecordTimeout = DefaultFirstRecordTimeout
	} else if r.FirstRecordTimeout < 0 {
		r.FirstRecordTimeout = -1
	}
	if r.HandshakeTimeout == 0 {
		r.HandshakeTimeout = time.Duration(core.DefaultHandshakeTimeout)
	} else if r.HandshakeTimeout < 0 {
		r.HandshakeTimeout = -1
	}
	if r.PendingJoinTimeout == 0 {
		r.PendingJoinTimeout = DefaultJoinTimeout
	} else if r.PendingJoinTimeout < 0 || r.PendingJoinTimeout > time.Duration(core.MaxJoinDeadline) {
		return r, fmt.Errorf("%w: PendingJoinTimeout beyond 0..%v", ErrInvalidConfig, time.Duration(core.MaxJoinDeadline))
	}
	var ok4, ok6 bool
	r.SourcePrefixV4, ok4 = resolvePrefix(r.SourcePrefixV4, defaultSourcePrefixV4, 32)
	r.SourcePrefixV6, ok6 = resolvePrefix(r.SourcePrefixV6, defaultSourcePrefixV6, 128)
	if !ok4 || !ok6 {
		return r, fmt.Errorf("%w: SourcePrefixV4 beyond 0..32 or SourcePrefixV6 beyond 0..128", ErrInvalidConfig)
	}

	if r.SessionReceiveGrowthLimit < 0 {
		r.SessionReceiveGrowthLimit = -1
	}
	return r, nil
}

// firstRecord is the effective FirstRecordTimeout of resolved limits.
func (r ListenerLimits) firstRecord() time.Duration {
	return setting.Timeout(r.FirstRecordTimeout, DefaultFirstRecordTimeout)
}

// handshake is the effective HandshakeTimeout of resolved limits.
func (r ListenerLimits) handshake() time.Duration {
	return setting.Timeout(r.HandshakeTimeout, time.Duration(core.DefaultHandshakeTimeout))
}

// pendingJoin is the effective PendingJoinTimeout of resolved limits.
func (r ListenerLimits) pendingJoin() time.Duration {
	if r.PendingJoinTimeout <= 0 {
		return DefaultJoinTimeout
	}
	return r.PendingJoinTimeout
}

// Limits returns the limits in effect, defaults filled in: a zero count
// or timeout reads as its default, no timeout as -1, unlimited
// MaxPending as -1, a nil source prefix as its length, so that a changed
// copy keeps the others' meaning. SessionReceiveGrowthLimit retains zero
// for the budget-relative default. The prefix pointers are the caller's own.
func (l *Listener) Limits() ListenerLimits {
	if !l.ok() {
		return ListenerLimits{}
	}
	r := *l.lim.Load()
	r.SourcePrefixV4, _ = resolvePrefix(r.SourcePrefixV4, 0, 32)
	r.SourcePrefixV6, _ = resolvePrefix(r.SourcePrefixV6, 0, 128)
	return r
}

// SetLimits replaces the listener's limits; invalid limits change nothing
// and return an error wrapping ErrInvalidConfig. New carriers and the next
// decisions on held ones use them at once: changed source prefixes count
// new carriers at once, while a held carrier keeps the source it was
// counted under until it leaves; lowered pending bounds refuse or
// displace new carriers until the count is below them, but close no
// carrier already held; a lowered MaxSuspended closes the
// longest-suspended sessions beyond it with ZMUX_RESUME_TIMEOUT; a changed
// FirstRecordTimeout, HandshakeTimeout or PendingJoinTimeout applies to
// carriers that arrive afterwards; a carrier keeps the values in effect on
// its arrival. A lower receive growth cap leaves their existing receive
// grants intact.
func (l *Listener) SetLimits(lim ListenerLimits) error {
	if !l.ok() {
		return net.ErrClosed
	}
	r, err := lim.resolve()
	if err != nil {
		return err
	}
	if over := l.applyLimits(&r); len(over) > 0 {
		go closeSuspended(over)
	}
	return nil
}

// applyLimits stores resolved limits and returns the suspended sessions
// beyond the new MaxSuspended, for the caller to close.
func (l *Listener) applyLimits(r *ListenerLimits) []suspension {
	l.pmu.Lock()
	l.budget.SetGrowthLimit(r.SessionReceiveGrowthLimit)
	l.storeAdmissionLimits(r)
	l.pmu.Unlock()

	l.suspMu.Lock()
	defer l.suspMu.Unlock()
	return l.trimSuspended()
}

// storeAdmissionLimits is used during construction and under pmu thereafter.
func (l *Listener) storeAdmissionLimits(r *ListenerLimits) {
	l.lim.Store(r)
	l.pending.MaxTotal, l.pending.MaxPerSource = r.MaxPending, r.MaxPendingPerSource
}
