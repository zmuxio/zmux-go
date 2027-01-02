package zmux

import (
	"fmt"
	"net"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/streamref"
)

// DatagramLossDelta describes authoritative finalized outcomes for originals
// on one outgoing path and representation. At uses the session clock.
type DatagramLossDelta struct {
	At              time.Time
	Generation      uint64 // nonzero source generation for this representation
	Finalized, Lost uint64
	Native          bool // true for the carrier channel, false for records
}

// ErrDatagramEvidence rejects stale or invalid outgoing outcome observations.
var ErrDatagramEvidence = core.ErrDatagramEvidence

// ErrDatagramStaleSource means the engine replaced the outgoing source.
// The provider must report from the replacement with a higher generation.
var ErrDatagramStaleSource = core.ErrDatagramStaleSource

// ReportDatagramLoss records a provider delta for Adaptive. Feed only
// finalized original outcomes from this pipe and representation. Missing ACKs
// and aggregate carrier loss do not establish a datagram outcome.
//
// Each representation starts with no registered source. Generation zero is
// invalid. A higher generation starts a fresh observation sequence, including
// timestamps. A higher generation with zero finalized outcomes declares the
// new source and may omit At. Such a declaration preserves existing evidence
// when it registers the first source. If the engine replaces the outgoing
// attachment or channel, a report using its expired generation returns
// ErrDatagramStaleSource.
func (a *PipeAdapter) ReportDatagramLoss(delta DatagramLossDelta) error {
	p := (*Pipe)(a)
	if !p.ok() {
		return net.ErrClosed
	}
	return p.updateDatagramSource(func(c *Conn) error {
		at := core.Never
		if !delta.At.IsZero() {
			at = core.Time(delta.At.Sub(c.clk.base))
		}
		return c.s.ReportDatagramLoss(p.id, delta.Generation, delta.Native, at, delta.Finalized, delta.Lost)
	})
}

// SetDatagramSourceGeneration explicitly replaces the outgoing evidence
// source for records or, when native is true, for the carrier channel.
// generation must be strictly higher than the representation's current
// generation. This clears its evidence, including when installing generation 1.
// Use a zero-count report to declare the first source while retaining evidence.
func (a *PipeAdapter) SetDatagramSourceGeneration(native bool, generation uint64) error {
	p := (*Pipe)(a)
	if !p.ok() {
		return net.ErrClosed
	}
	return p.updateDatagramSource(func(c *Conn) error {
		return c.s.SetDatagramSourceGeneration(p.id, native, generation)
	})
}

func (p *Pipe) updateDatagramSource(update func(*Conn) error) error {
	if !p.ok() {
		return net.ErrClosed
	}
	c := p.c
	return lockedError(c, func() error {
		if pd := c.pipes.get(p.id); pd == nil || pd.end != p.end || pd.retiring {
			return ErrPipeGone
		}
		c.s.SetNow(c.clk.now())
		return update(c)
	})
}

// DatagramCopyMode selects the local replica policy. Zero inherits.
type DatagramCopyMode uint8

// Datagram copy strategies.
const (
	DatagramSingle DatagramCopyMode = iota + 1
	DatagramDuplicate
	DatagramAdaptive
)

// DatagramCarrierMode selects the allowed carrier for a datagram. Zero inherits.
type DatagramCarrierMode uint8

// Datagram carrier requirements.
const (
	// DatagramPreferNative uses records for a datagram larger than the
	// carrier's datagrams are on the current path.
	DatagramPreferNative DatagramCarrierMode = iota + 1
	// DatagramRequireNative refuses such a datagram with a
	// DatagramTooLargeError.
	DatagramRequireNative
)

// DatagramDeadline applies to one hop. A zero value explicitly removes a
// deadline when set as an option.
type DatagramDeadline struct {
	at   time.Time
	ttl  time.Duration
	mode core.DatagramDeadlineMode
}

// DatagramAfter sets a relative deadline. Zero expires at admission.
func DatagramAfter(ttl time.Duration) DatagramDeadline {
	return DatagramDeadline{mode: core.DatagramDeadlineAfter, ttl: ttl}
}

// DatagramAt sets an absolute deadline on the connection's clock.
func DatagramAt(at time.Time) DatagramDeadline {
	return DatagramDeadline{mode: core.DatagramDeadlineAt, at: at}
}

// DatagramSendOptions overrides the defaults of a Flow and its sending session.
type DatagramSendOptions struct {
	Deadline                Change[DatagramDeadline]
	Copies                  int // total copies for DatagramDuplicate
	Urgent, IndependentFate Change[bool]
	Copy                    DatagramCopyMode
	Carrier                 DatagramCarrierMode
}

func (o DatagramSendOptions) validate() error {
	return o.validateAt("DatagramSendOptions")
}
func (o DatagramSendOptions) validateAt(path string) error {
	if o.Copy > DatagramAdaptive {
		return configRange(path+".Copy", o.Copy, DatagramAdaptive)
	}
	if o.Carrier > DatagramRequireNative {
		return configRange(path+".Carrier", o.Carrier, DatagramRequireNative)
	}
	if o.Copy == DatagramDuplicate && o.Copies < 1 || o.Copy != DatagramDuplicate && o.Copies != 0 {
		return fmt.Errorf("%w: %s.Copies=%d, use a positive count for DatagramDuplicate and zero otherwise", ErrInvalidConfig, path, o.Copies)
	}
	if d, ok := o.Deadline.get(); ok {
		if d.ttl < 0 {
			return configNonnegative(path+".Deadline", d.ttl)
		}
		if d.mode == core.DatagramDeadlineAt && d.at.IsZero() {
			return fmt.Errorf("%w: %s.Deadline is zero, pass a nonzero time to DatagramAt", ErrInvalidConfig, path)
		}
	}
	return nil
}

func (c clock) datagramOptions(o DatagramSendOptions) core.DatagramOptions {
	out := core.DatagramOptions{Copy: uint8(o.Copy), Copies: o.Copies, Carrier: uint8(o.Carrier)}
	out.Urgent, out.HasUrgent = o.Urgent.get()
	out.Independent, out.HasIndependent = o.IndependentFate.get()
	if d, set := o.Deadline.get(); set {
		out.DeadlineMode, out.TTL = d.mode, core.Duration(d.ttl)
		if d.mode == core.DatagramDeadlineInherit {
			out.DeadlineMode = core.DatagramDeadlineNever
		}
		if d.mode == core.DatagramDeadlineAt {
			out.Deadline = core.Time(d.at.Sub(c.base))
		}
	}
	return out
}

// SetDatagramDefaults changes the options inherited by subsequent sends on s.
func (s *Stream) SetDatagramDefaults(o DatagramSendOptions) error {
	if !s.ok() {
		return net.ErrClosed
	}
	if err := o.validate(); err != nil {
		return err
	}
	h := streamref.Get(s)
	return h.do(func(session *core.Session) error {
		return session.SetDatagramOptions(h.st, h.c.clk.datagramOptions(o))
	})
}

// DatagramPathQuality is bounded arrival evidence for one outgoing path
// and transport. RoundTrip includes the reverse path used by the report.
type DatagramPathQuality struct {
	SampledAt                            time.Time
	Tracking, Awaiting, Arrived, Expired uint64
	RoundTrip, Variation                 time.Duration
	Samples                              uint64
	// Incomplete reports that memory pressure or a full report left some
	// datagrams of the last 10 s without a record. The counts then miss
	// both arrivals and losses.
	Incomplete bool
}

// DatagramPath describes the current outgoing payload limits in bytes.
type DatagramPath struct {
	// MaxPayload is the structural ceiling before scheduling.
	MaxPayload int
	// PathPayload includes eligible record and native paths.
	PathPayload int
	// NativePayload is the payload limit on eligible native channels.
	NativePayload int
	// Native is true even when the only native payload that fits is empty.
	Native bool
}

// DatagramDropReason is why a datagram was dropped on the send side.
type DatagramDropReason core.DatagramDropReason

// Reasons a datagram can be dropped before carrier handoff.
const (
	DatagramDropDeadline     = DatagramDropReason(core.DatagramDropDeadline)
	DatagramDropNoNativePath = DatagramDropReason(core.DatagramDropNoNativePath)
	// DatagramDropNoEligiblePath indicates that a packet egress policy has no usable candidate.
	DatagramDropNoEligiblePath    = DatagramDropReason(core.DatagramDropNoEligiblePath)
	DatagramDropLimiter           = DatagramDropReason(core.DatagramDropLimiter)
	DatagramDropQueueOverflow     = DatagramDropReason(core.DatagramDropQueueOverflow)
	DatagramDropSequenceExhausted = DatagramDropReason(core.DatagramDropSequenceExhausted)
	// DatagramDropFlowClosed is the drop of a queued packet whose stream
	// ended its sending part, or whose session closed.
	DatagramDropFlowClosed = DatagramDropReason(core.DatagramDropFlowClosed)
	// DatagramDropCoDel is a queued datagram CoDel dropped as it left.
	DatagramDropCoDel = DatagramDropReason(core.DatagramDropCoDel)
	// DatagramDropTooLarge is a queued datagram that no path takes any
	// more, as after a smaller path MTU or a change of pipes. One that may use
	// records is offered to them first.
	DatagramDropTooLarge = DatagramDropReason(core.DatagramDropTooLarge)
	// DatagramDropMemory is a datagram the memory budget had no room for
	// when it was to leave the queue.
	DatagramDropMemory = DatagramDropReason(core.DatagramDropMemory)
	// DatagramDropCarrier is a datagram the carrier's channel refused.
	DatagramDropCarrier = DatagramDropReason(core.DatagramDropCarrier)
	// DatagramDropNotNegotiated is a datagram queued during the handshake
	// for a peer that then turned out not to take it.
	DatagramDropNotNegotiated = DatagramDropReason(core.DatagramDropNotNegotiated)
)

// DatagramDrops counts send-side datagram drops by reason. Every datagram
// submitted is queued, sent or counted here. A call that returned a
// [DatagramDroppedError] is counted, one that returned another error submitted
// nothing. Sent means handed to the
// carrier: a loss that the carrier keeps to itself, such as that of a QUIC
// DATAGRAM frame dropped in the QUIC library or on the network, is not a drop.
type DatagramDrops core.DatagramDrops

// CapsuleDrops counts dropped PacketStream capsules by reason.
type CapsuleDrops core.CapsuleDrops

// DatagramDroppedError describes a send which did not enter the queue.
type DatagramDroppedError struct{ Reason DatagramDropReason }

func (e DatagramDroppedError) Error() string {
	return core.DatagramDroppedError{Reason: core.DatagramDropReason(e.Reason)}.Error()
}
