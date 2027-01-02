package helpers

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/streamref"
)

// SpliceLimiter declares the largest atomic reservation a direction can make.
// MaxBurstBytes returns -1 for unlimited capacity. A zero or insufficient
// maximum rejects installation before either stream is bound.
type SpliceLimiter interface {
	zmux.Limiter
	MaxBurstBytes() int64
}

func validSpliceBurst(lim SpliceLimiter, required int) (valid bool) {
	if lim == nil {
		return true
	}
	defer func() {
		if recover() != nil {
			valid = false
		}
	}()
	maximum := lim.MaxBurstBytes()
	return maximum == -1 || maximum >= int64(required)
}

// SpliceOptions configure byte-stream and packet splices.
type SpliceOptions struct {
	// AtoB and BtoA limit the two directions (nil: none).
	AtoB, BtoA SpliceLimiter
	// MirrorAtoB and MirrorBtoA observe local policy and output events.
	MirrorAtoB, MirrorBtoA *SpliceMirror
	// Event observers run on the direction owner outside session locks.
	// They must return promptly and must not wait for this splice.
	// Event observers run on the direction owner. A panic detaches the observer.
	OnEventAtoB, OnEventBtoA func(SpliceEvent)
	// OnProgress, when set, receives cumulative completion snapshots of
	// both directions: after each completion that adds to a direction's
	// Bytes or DatagramBytes, and once with Final set, carrying the
	// direction result's values, when the direction ends. A byte or
	// datagram is complete when the target stream accepts it (into its
	// send buffer or datagram queue; for a capsule, its last byte), not on
	// delivery; bytes accepted and then discarded by a reset still count.
	// Calls for one direction are serialized and run outside session
	// locks; the two directions may run concurrently. Splice,
	// SplicePackets and SpliceController.Wait return after every call
	// returned. It must return promptly and must not wait for this
	// splice; a panic detaches it from that direction. Setting it alone
	// keeps the direct forwarding path.
	OnProgress func(SpliceProgress)
	// TagA and TagB are application labels for the splice endpoints.
	TagA, TagB string
	// Hooks are frozen when the splice starts.
	HooksAtoB, HooksBtoA SpliceHooks
	// DatagramAtoB and DatagramBtoA apply to their local forwarding hop.
	DatagramAtoB, DatagramBtoA zmux.DatagramSendOptions
	// PacketPolicyAtoB and PacketPolicyBtoA choose how packet splices
	// forward incoming datagrams. PacketPreferDatagram (zero) uses a
	// DATAGRAM capsule when the next hop lacks datagrams or its datagram
	// limit is too small. PacketDatagramOnly drops instead:
	// SpliceDropTooLarge above the limit, a path drop without datagrams.
	// PacketStreamOnly forwards datagrams as DATAGRAM capsules.
	// After source FIN, only datagram forwarding is possible.
	// Byte-stream splices require both fields to be zero.
	PacketPolicyAtoB, PacketPolicyBtoA zmux.PacketPolicy
	// Limits bounds the controlled splice and packet assembly.
	Limits SpliceLimits
	// Chunk caps each reliable stream read and byte-stream output item.
	// Zero selects 64 KiB. Reliable capsules have their own size limit.
	Chunk int
	// MaxPacketPayload and MaxOpaqueValue bound packet relay input and
	// replacements. Zero uses the ordinary packet and opaque defaults.
	MaxPacketPayload, MaxOpaqueValue int
}

// SpliceDirection is the result of one direction of a splice.
type SpliceDirection struct {
	// Cause is the original local or upstream error, when available.
	Cause error
	// Handoffs accounts for output while splice policy or a direction
	// limiter is active. It can still settle after the direction returns.
	Handoffs              *SpliceHandoffs
	End                   SpliceEnd // how the direction ended
	InputBytes, HookCalls uint64
	WaitTime              time.Duration
	// Bytes counts the reliable payload forwarded: the stream bytes of
	// Splice; for SplicePackets the Values of capsules other than
	// DATAGRAM, without any capsule header.
	Bytes               uint64
	CompleteOutputBytes uint64 // reliable bytes on the wire through the last complete output unit
	// DatagramBytes counts the payload of the datagrams forwarded, as
	// datagrams or as DATAGRAM capsules (once written whole, without the
	// capsule header).
	DatagramBytes uint64
	// Drops counts one reason per locally discarded datagram group.
	Drops                                                                            map[SpliceDropReason]uint64
	QueuedBytes, DelayedDatagrams, FallbackGroups, GroupPeakBytes, OutputDescriptors int
	PayloadCopyBytes, EncodeBytes, MirrorCopyBytes                                   uint64
	SourceBatches, WaitTimers, ReservedBytes                                         uint64
	LiveGroupRoots, DatagramCleanupInUse                                             int
	// DatagramsAsCapsules counts the datagrams SplicePackets forwarded
	// as DATAGRAM capsules on the stream, once written whole (their
	// payload is in DatagramBytes); 0 for Splice.
	DatagramsAsCapsules                                uint64
	InputUnits, OutputUnits, HookDropped, HookReplaced uint64
	MirrorDropped                                      uint64
}

// SpliceEndKind is the event that ended a direction of a splice.
type SpliceEndKind uint8

// The events that end a splice direction.
const (
	SpliceFinished       SpliceEndKind = iota // FIN read upstream and passed on
	SpliceReset                               // the upstream stream was reset with Code
	SpliceStopped                             // the downstream stream was stopped with Code
	SpliceUpstreamLost                        // the upstream stream's session closed or was lost, with Code
	SpliceDownstreamLost                      // the downstream stream's session closed or was lost, with Code
	SpliceCancelled                           // ctx ended, with Code
	SpliceLimiterFailed                       // the direction's Limiter failed in Acquire
	SpliceHookReset
	SpliceHookFailed
	SplicePacketError
	SpliceWaitTimeout
)

// String returns the kind's name ("finished").
func (k SpliceEndKind) String() string {
	switch k {
	case SpliceFinished:
		return "finished"
	case SpliceReset:
		return "reset"
	case SpliceStopped:
		return "stopped"
	case SpliceUpstreamLost:
		return "upstream_lost"
	case SpliceDownstreamLost:
		return "downstream_lost"
	case SpliceCancelled:
		return "cancelled"
	case SpliceLimiterFailed:
		return "limiter_failed"
	case SpliceHookReset:
		return "hook_reset"
	case SpliceHookFailed:
		return "hook_failed"
	case SplicePacketError:
		return "packet_error"
	case SpliceWaitTimeout:
		return "wait_timeout"
	}
	return "SpliceEndKind(?)"
}

// SpliceEnd is how a direction of a splice ended; Code is the
// application error code of SpliceReset and SpliceStopped, which travels
// unchanged to the other side, that of the context's cause for
// SpliceCancelled (ZMUX_CANCELLED for a plain cancel or deadline), the
// code for SpliceHookReset and SplicePacketError, or for SpliceUpstreamLost
// and SpliceDownstreamLost the code the other side is ended with: the
// session's CONNECTION_CLOSE application code when an application (either
// end) closed it with a nonzero code, else ZMUX_CARRIER_FAILED.
// Other kinds use zero. SpliceLimiterFailed resets the
// downstream and stops the upstream with ZMUX_CANCELLED; the other
// direction goes on.
type SpliceEnd struct {
	Kind SpliceEndKind
	Code zmux.StreamErrorCode
}

// String returns the end's kind, with its code for a reset, a stop or a
// cancellation ("reset 0x77").
func (e SpliceEnd) String() string {
	if e.hasCode() {
		return fmt.Sprintf("%v %#x", e.Kind, uint64(e.Code))
	}
	return e.Kind.String()
}

func (e SpliceEnd) hasCode() bool {
	switch e.Kind {
	case SpliceReset, SpliceStopped, SpliceCancelled, SpliceHookReset, SpliceUpstreamLost, SpliceDownstreamLost:
		return true
	case SpliceFinished, SpliceLimiterFailed, SpliceHookFailed, SplicePacketError, SpliceWaitTimeout:
		return false
	}
	return false
}

// spliceLostCode is the code a splice ends the other side with when err,
// the end of a session of it, comes: the nonzero CONNECTION_CLOSE code of an
// application close (local or remote), ZMUX_CARRIER_FAILED for any other end
// (a close without error, a transport error, an idle timeout, the carrier's
// loss): a reset with code 0 would hide that the stream was cut short.
func spliceLostCode(err error) zmux.StreamErrorCode {
	if ae, ok := errors.AsType[*zmux.ApplicationError](err); ok && ae.ErrorCode != 0 {
		return zmux.StreamErrorCode(ae.ErrorCode)
	}
	return zmux.StreamCarrierFailed
}

// isCtxErr reports whether err is the end of a context.
func isCtxErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// spliceEnd classifies the error that ended a direction: a remote reset
// (read side) or stop (write side) with its code, a cancellation, or the
// loss of the session on that side.
func spliceEnd(ctx context.Context, err error, write bool) SpliceEnd {
	var se *zmux.StreamError
	switch {
	case errors.As(err, &se) && se.Remote && !write:
		return SpliceEnd{Kind: SpliceReset, Code: se.ErrorCode}
	case errors.As(err, &se) && se.Remote:
		return SpliceEnd{Kind: SpliceStopped, Code: se.ErrorCode}
	case isCtxErr(err):
		return SpliceEnd{Kind: SpliceCancelled, Code: spliceCode(context.Cause(ctx))}
	case write:
		return SpliceEnd{Kind: SpliceDownstreamLost, Code: spliceLostCode(err)}
	}
	return SpliceEnd{Kind: SpliceUpstreamLost, Code: spliceLostCode(err)}
}

// SpliceResult is the result of a bidirectional splice.
type SpliceResult struct {
	AtoB, BtoA SpliceDirection
}

var errSpliceSelf = errors.New("zmux: cannot splice a stream into itself")

// Splice forwards two bidirectional streams into each other until both
// directions have ended: what arrives on a is sent on b and
// what arrives on b is sent on a. It shares eligible backing and copies
// bounded ranges otherwise. Peer credit carries backpressure across the
// relay hop by hop. Ends travel across: FIN finishes the
// other side after the data and the datagrams received before it, a reset resets it with its code after the bytes below its
// Reliable Size, a stop stops the upstream, a lost session fails the other
// side with the session's nonzero application close code (ZMUX_CARRIER_FAILED
// when it ended without one), and cancelling ctx ends both with the code
// of its cause (below), else ZMUX_CANCELLED.
//
// A ctx cancelled by context.WithCancelCause with a cause that is, or wraps,
// a *StreamError (CancelCause(code) makes one) ends both streams in both
// directions with its ErrorCode: the downstream sending sides are reset and
// the upstream receiving sides stopped with it, and each direction's End is
// SpliceCancelled with Code set (an explicit 0 included). Any other cause, a plain
// cancel and a deadline reset the downstream sending sides with ZMUX_CANCELLED
// (StreamCancelled) and stop the upstream receiving sides with 0, and Code is
// ZMUX_CANCELLED.
func Splice(ctx context.Context, a, b *zmux.Stream, opts *SpliceOptions) (SpliceResult, error) {
	relay, err := startSplice(ctx, a, b, opts, false, false)
	if err != nil {
		return SpliceResult{}, err
	}
	return relay.Wait(context.Background())
}

// lostCode is spliceLostCode of h's session's end (ZMUX_CARRIER_FAILED when
// none is recorded).
func lostCode(h *zmux.Stream) zmux.StreamErrorCode {
	var err error
	streamref.Get(h).Peek(func() {
		if e := streamref.Get(h).Core().Err(); e != nil {
			err = streamref.Get(h).APIError(e)
		}
	})
	return spliceLostCode(err)
}

// spliceCode is the stream code that cause carries (an explicit 0 too), else
// ZMUX_CANCELLED: a splice abandoned without a code is cancelled.
func spliceCode(cause error) zmux.StreamErrorCode {
	if se, ok := errors.AsType[*zmux.StreamError](cause); ok {
		return se.ErrorCode
	}
	return zmux.StreamCancelled
}
