package zmux

import (
	"strconv"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/shaping"
)

// PipeDiagnostics holds the history and the settings behind a PipeStats.
type PipeDiagnostics struct {
	// When the snapshot was taken.
	At time.Time
	// The pipe.
	PipeID PipeID
	// When the pipe was removed or the session ended. Zero before.
	EndedAt time.Time
	// Equal for pipes expected to fail together, 0 if not known.
	FateGroup uint64
	// The key epoch the pipe was added in. Nil if it is not known.
	Epoch *uint64
	// When the key policy wants the pipe replaced. Zero for never.
	ReplaceBy time.Time
	// The new pipe that took the place of this one and so ended it, as when no
	// more pipes were allowed. 0 if none did, also when the pipe was closed or
	// failed for good before a new one came.
	ReplacedBy PipeID
	// When the probation ends. Zero outside probation or if it has no set end.
	ProbationUntil time.Time
	// A hold set by this endpoint has taken full effect (Pipe.WaitHeld).
	HoldSettled bool
	// Who chose the sending priority in force.
	PrioritySource SettingSource
	// Who chose the sending standby setting in force.
	StandbySource SettingSource
	// What the peer last asked for. Nil if it never did.
	PeerRequest *PeerRequest
	// The priority this endpoint asked the peer to use.
	PriorityRequested uint64
	// The number of the latest request of this endpoint.
	RequestSeq uint64
	// All pipes of this priority are full, so the next priority is used as
	// well.
	TierSaturated bool
	// The latest advice of EventPipePathQuality.
	PathAdvice PipePathQualityReason
	// Where the round-trip times come from. The zero value before the first.
	RTTSource RTTSource
	// An estimate of the time to the peer without the way back. It is worked
	// out from the round trips of all pipes, not measured.
	OneWayDelay Reading[time.Duration]
	// When the peer's acknowledgement of the oldest unacknowledged data is due
	// at the latest, going by the round trips and the service seen so far. A time
	// that has passed means that the pipe is late. Zero if no data waits or the
	// pipe sends no more, if the service is not known yet, or in a session
	// without multipath.
	AckDueAt time.Time
	// When the pipe fails if nothing gets through until then. Progress moves it
	// back. With a working alternative a pipe that turned suspect fails
	// earlier. Zero if no data waits, if DeadTimeout turns this off, or in a
	// session without multipath.
	FailsAt time.Time
	// Times data waited past AckDueAt for its acknowledgement, the present one
	// included. This endpoint sees only what it sent itself: the peer counts
	// the other direction. A wait without an AckDueAt does not count.
	StallCount uint64
	// How long those waits lasted beyond AckDueAt in all, on the clock of the
	// session. Each lasts until the acknowledgement makes progress or nothing
	// waits any more, or until the pipe ends. In a present one the time since
	// AckDueAt is included.
	StallTime time.Duration
	// When the pipe last stopped responding and turned suspect. It stays set
	// after the pipe has recovered. Zero if it never did.
	LastSuspectAt time.Time
	// Times sending stopped making progress.
	SuspectCount uint64
	// Probes sent.
	PingsSent uint64
	// Probes answered.
	PingsAnswered uint64
	// Records sent.
	RecordsSent uint64
	// Records received.
	RecordsReceived uint64
	// Stream data of this pipe sent again on other pipes.
	BytesReinjected uint64
	// Extra copies sent early on this pipe to avoid waiting for a slower one.
	BytesOpportunistic uint64
	// Second copies sent on this pipe on purpose.
	BytesRedundant uint64
	// Stream data received here that had arrived before.
	BytesDuplicate uint64
	// Bytes sent and not acknowledged when the pipe failed. It has no value if
	// it did not fail or the peer does not acknowledge. Other pipes send the
	// stream data again.
	BytesUnackedAtFailure Reading[uint64]
	// The same as a number of records, worked out from the average record size.
	// It has no value when BytesUnackedAtFailure has none.
	RecordsLost Reading[uint64]
	// What the peer reported about datagrams sent inside zmux records. Nil
	// without reports.
	DatagramsInRecords *DatagramFeedback
	// The same for datagrams sent as datagrams of the carrier. Nil without
	// reports.
	DatagramsNative *DatagramFeedback
}

// SettingSource tells who chose a setting.
type SettingSource uint8

const (
	// SettingDefault means that nobody chose it: it is the default.
	SettingDefault SettingSource = iota
	// SettingLocal means that this endpoint chose it.
	SettingLocal
	// SettingPeer means that the peer asked for it.
	SettingPeer
)

// RTTSource tells how round-trip times are measured.
type RTTSource uint8

const (
	// RTTFromNone means that nothing was measured.
	RTTFromNone RTTSource = iota
	// RTTFromAcks means from the peer's acknowledgements.
	RTTFromAcks
	// RTTFromPings means from answered pings.
	RTTFromPings
)

// PeerRequest is how the peer asked this endpoint to use a pipe.
type PeerRequest struct {
	// The priority it asked for.
	Priority uint64
	// Whether it asked to keep the pipe in reserve.
	Standby bool
}

// DatagramFeedback is what the peer reported about datagrams sent on a pipe.
type DatagramFeedback struct {
	// Datagrams being followed (now).
	Tracking uint64
	// Of these, those without a report yet (now).
	Awaiting uint64
	// Of these, those reported as arrived (now).
	Arrived uint64
	// Of these, those without a report in time. They may have arrived (now).
	Expired uint64
	// Lack of memory or a full report left some datagrams of the last 10 s
	// without a record. The counts then miss both arrivals and losses.
	Incomplete bool
	// Round trips measured.
	Samples uint64
	// The time until the report came back.
	RoundTrip Reading[time.Duration]
	// How much these times differ.
	Variation Reading[time.Duration]
}

// CarrierSample is a look at the operating system's or the QUIC library's own
// counters of one connection. It is read from time to time and can be older
// than the snapshot it is in. The loss between two samples is the difference of Lost in Counters
// divided by that of Sent. If CarrierID or Restarts changed in between,
// the counters began anew: start again from the later sample. If Lost went
// down, which QUIC corrections can cause, take the difference as 0.
type CarrierSample struct {
	// When the counters were read.
	At time.Time
	// The connection.
	CarrierID CarrierID
	// Who keeps the counters.
	Source CarrierSource
	// Times the counters started over or could not be read. Do not compare
	// counters across it.
	Restarts uint64
	// The counters as of At. It has no value if this source has none.
	Counters Reading[CarrierCounters]
	// The smallest round trip the operating system has seen on this connection.
	// It goes only as far as the connection does: with a proxy in between it is
	// shorter than PipeRTT.Base.
	MinRTT Reading[time.Duration]
}

// CarrierCounters is the totals of one connection since it was made.
type CarrierCounters struct {
	// What is counted.
	Unit LossUnit
	// Units sent.
	Sent uint64
	// Units lost or sent again. For QUIC it goes down when a packet thought
	// lost arrives after all.
	Lost uint64
}

// SessionDiagnostics holds details of a session for finding out why it behaves
// as it does. Counts start at 0 and only grow. Fields marked "now" are current
// amounts.
type SessionDiagnostics struct {
	// When the snapshot was taken.
	At time.Time
	// When the session ended. Zero before.
	EndedAt time.Time
	// Records passed to carriers.
	RecordsSent uint64
	// Records received from carriers.
	RecordsReceived uint64
	// Times the data of a pipe was sent again on others.
	Reinjections uint64
	// Stream data sent again, BytesOpportunistic included.
	BytesReinjected uint64
	// Stream data sent again early to avoid waiting for a slower pipe.
	BytesOpportunistic uint64
	// Stream data sent twice on purpose.
	BytesRedundant uint64
	// Stream data received that had arrived before.
	BytesDuplicate uint64
	// Holes in received stream data that data from other pipes overtook.
	// Counted only with Tracer.StreamEvents, as are the next two.
	StreamGapsStarted uint64
	// Holes filled since.
	StreamGapsFilled uint64
	// The time the filled holes took.
	StreamGapWait time.Duration
	// Times a pipe was avoided for slowing others down.
	SlowdownPenalties uint64
	// Frames that arrived on a pipe on hold.
	FramesOnHeldPipes uint64
	// Datagrams in detail.
	Datagrams DatagramDetails
	// Packets sent inside packet streams.
	Capsules CapsuleDetails
	// Attempts to add pipes.
	Joins JoinDetails
	// Memory held for the session (now).
	Memory SessionMemory
	// Answers of a custom scheduler that were applied.
	SchedulerAnswers uint64
	// Answers of a custom scheduler that were replaced by the default choice.
	SchedulerFallbacks uint64
	// Quality reports of the peer that did not add up.
	QualityReportsDiscarded uint64
	// Frames without effect still tolerated from the peer (now).
	NoEffectBudget uint64
	// 1 if held early data was released by a timeout.
	FirstFlightTimeouts uint64
	// Log lines lost because the logger was too slow.
	LogLinesDropped uint64
}

// DatagramDetails describes the datagrams of a session in detail.
type DatagramDetails struct {
	// Of the datagrams sent, those sent as datagrams of the carrier.
	SentNatively uint64
	// Of the datagrams received, those that arrived so.
	ReceivedNatively uint64
	// Datagrams dropped before they were sent, by reason.
	SendDrops DatagramDrops
	// Datagrams dropped after they arrived, by reason.
	ReceiveDrops DatagramDrops
	// Datagrams received and refused by the limiter.
	DroppedByReceiveLimiter uint64
	// Datagrams received and dropped for lack of memory.
	DroppedForMemory uint64
	// Datagrams and capsules not accepted for sending for lack of memory. One
	// that waits for memory is not counted.
	RefusedForMemory uint64
	// Datagrams received again and discarded.
	Duplicates uint64
	// Datagrams that came too late to tell whether they were new, and were
	// discarded.
	TooOld uint64
	// Extra copies sent for reliability.
	CopiesSent uint64
	// Payload of these copies.
	CopyBytesSent uint64
	// Copies asked for and not sent because the copy budget was used up.
	CopiesSkippedForBudget uint64
	// Copies not sent because no pipe could take them.
	CopiesSkippedForPath uint64
	// Copies not sent because no pipe was independent enough of the first.
	CopiesSkippedForIndependence uint64
}

// CapsuleDetails counts the packets that packet streams sent inside their
// stream.
type CapsuleDetails struct {
	// Packets sent.
	Sent uint64
	// Their payload.
	BytesSent uint64
	// Packets dropped before they were sent, by reason.
	Drops CapsuleDrops
}

// JoinDetails counts attempts to add pipes to a session.
type JoinDetails struct {
	// Own attempts that failed since the last success (now).
	FailuresInARow uint64
	// Own attempts the peer refused.
	Refused uint64
	// Attempts of the peer held until the keys were known.
	WaitedForKeys uint64
	// Attempts of the peer that failed authentication.
	NotAuthentic uint64
	// Attempts of the peer refused as repeated or too late.
	Replayed uint64
	// Frames dropped from the start of an attempt.
	FramesDropped uint64
}

// PipeShapingStats is what traffic shaping did on a pipe.
type PipeShapingStats struct {
	// When the snapshot was taken.
	At time.Time
	// When the pipe was removed or the session ended. Zero before.
	EndedAt time.Time
	// Requests to send cover traffic, by outcome.
	Injections shaping.InjectionStats
	// Records split for shaping.
	RecordSplits uint64
	// Splits refused by the overhead limit.
	RecordSplitsRejected uint64
	// The accounts of the budget in force, by name.
	Accounts map[string]shaping.AccountMeters
	// The accounts of the local limits, by name.
	LocalAccounts map[string]shaping.AccountMeters
	// Padding asked for and not paid.
	BytesClipped uint64
}

// Diagnostics returns details for finding out why a pipe behaves as it does.
// Once the pipe has ended it returns the last ones, with EndedAt set. Everyday
// monitoring needs only Stats.
func (p *Pipe) Diagnostics() (out PipeDiagnostics) {
	if !p.ok() {
		return out
	}
	c := p.c
	c.peek(func() {
		v := c.pipeViewLocked()
		if v.core.Pipe(p.id, &v.x) {
			v.diagnose(&out)
		} else if f := p.end.final; f != nil {
			out = f.diagnostics.clone()
		} else {
			at := c.forgottenAt()
			out.PipeID, out.At, out.EndedAt = PipeID(p.id), at, at
		}
	})
	return out
}

func (v *pipeView) diagnose(out *PipeDiagnostics) {
	c, clk, now := v.c, v.c.clk, v.now
	d, _ := v.core.Details(v.x.ID)
	*out = PipeDiagnostics{
		At: clk.wall(now), PipeID: PipeID(v.x.ID), EndedAt: clk.since(v.x.EndedAt), FateGroup: d.FateGroup,
		ReplaceBy: clk.before(d.ReplaceBy), ReplacedBy: PipeID(d.ReplacedBy), ProbationUntil: clk.before(d.ProbationUntil), HoldSettled: d.HoldSettled,
		PrioritySource: settingSourceOf(d.PrioritySource), StandbySource: settingSourceOf(d.StandbySource),
		PriorityRequested: d.RequestedPriority, RequestSeq: d.RequestSeq,
		TierSaturated: d.Saturated, PathAdvice: PipePathQualityReason(d.Advice), RTTSource: RTTSource(d.RTTSource),
		OneWayDelay: durationReading(clk, now, d.OneWayDelay),
		AckDueAt:    clk.before(d.AckDueAt), FailsAt: clk.before(d.FailsAt), LastSuspectAt: clk.since(d.SuspectAt),
		StallCount: d.Stalls, StallTime: time.Duration(d.StallTime),
		SuspectCount: d.Suspects, PingsSent: d.PingsSent, PingsAnswered: d.PingsAnswered,
		RecordsSent: d.RecordsSent, RecordsReceived: d.RecordsReceived,
		BytesReinjected: d.Reinjected, BytesOpportunistic: d.Opportunistic, BytesRedundant: d.Redundant, BytesDuplicate: d.Duplicate,
		BytesUnackedAtFailure: bytesReading(clk, now, d.UnackedAtFailure), RecordsLost: countReading(clk, now, d.RecordsLost),
		DatagramsInRecords: c.datagramFeedbackLocked(v.x.ID, false, now), DatagramsNative: c.datagramFeedbackLocked(v.x.ID, true, now),
	}
	if d.EpochKnown {
		out.Epoch = &d.Epoch
	}
	if d.PeerRequest {
		out.PeerRequest = &PeerRequest{Priority: d.PeerPriority, Standby: d.PeerStandby}
	}
}

func settingSourceOf(s string) SettingSource {
	switch s {
	case core.SourceLocal:
		return SettingLocal
	case core.SourcePeer:
		return SettingPeer
	}
	return SettingDefault
}

// The time of a report's round trip expires like the other reports.
func (c *Conn) datagramFeedbackLocked(id uint64, native bool, now core.Time) *DatagramFeedback {
	q, ok := c.s.DatagramQuality(id, native)
	if !ok {
		return nil
	}
	out := &DatagramFeedback{Tracking: q.Tracking, Awaiting: q.Awaiting, Arrived: q.Arrived, Expired: q.Expired, Incomplete: q.Incomplete, Samples: q.Samples}
	if q.Samples != 0 {
		r := core.Reading[core.Duration]{Value: q.RoundTrip, At: q.SampledAt, Until: q.SampledAt.Add(core.Duration(c.qualityWindowLocked())), Has: true}
		out.RoundTrip = durationReading(c.clk, now, r)
		r.Value = q.Variation
		out.Variation = durationReading(c.clk, now, r)
	}
	return out
}

// Diagnostics returns details for finding out why the session behaves as it
// does. Once the session has ended it returns the last ones, with EndedAt set.
// Everyday monitoring needs only Stats.
func (c *Conn) Diagnostics() (out SessionDiagnostics) {
	if !c.ok() {
		return out
	}
	c.peek(func() {
		now := c.snapshotTimeLocked()
		s := c.s.StatsAt(now)
		out = SessionDiagnostics{
			At: c.clk.wall(now), EndedAt: c.clk.since(c.s.EndedAt()), RecordsSent: s.RecordsSent, RecordsReceived: s.RecordsReceived,
			Reinjections: s.Reinjections, BytesReinjected: s.BytesReinjected, BytesOpportunistic: s.BytesOpportunistic,
			BytesRedundant: s.BytesRedundant, BytesDuplicate: s.BytesDuplicateReceived,
			StreamGapsStarted: s.StreamGapsStarted, StreamGapsFilled: s.StreamGapsFilled, StreamGapWait: time.Duration(s.StreamGapWait),
			SlowdownPenalties: s.Penalties, FramesOnHeldPipes: s.HeldArrivals,
			Datagrams: DatagramDetails{
				SentNatively: s.DatagramsSentChannel, ReceivedNatively: s.DatagramsReceivedChannel,
				SendDrops: DatagramDrops(s.DatagramSendDrops), ReceiveDrops: DatagramDrops(s.DatagramReceiveDrops),
				DroppedByReceiveLimiter: s.DatagramsDroppedLimit, DroppedForMemory: s.DatagramsDroppedResource,
				RefusedForMemory: s.PacketResourceRefusals, Duplicates: s.DatagramDuplicatesDropped, TooOld: s.DatagramStaleDropped,
				CopiesSent: s.DatagramCopiesSent, CopyBytesSent: s.DatagramCopyBytes, CopiesSkippedForBudget: s.DatagramCopyBudgetDropped,
				CopiesSkippedForPath: s.DatagramCopyPathDropped, CopiesSkippedForIndependence: s.DatagramCopyIndependenceDropped,
			},
			Capsules: CapsuleDetails{Sent: s.CapsulesSent, BytesSent: s.CapsuleBytesSent, Drops: CapsuleDrops(s.CapsulesDroppedSend)},
			Joins: JoinDetails{
				FailuresInARow: c.s.JoinFailures(), Refused: s.JoinRefusals, WaitedForKeys: s.JoinPending,
				NotAuthentic: s.JoinAuthFailures, Replayed: s.JoinReplays, FramesDropped: s.JoinBatchDropped,
			},
			Memory: SessionMemory(c.s.Memory()), SchedulerAnswers: s.SchedulerAnswers, SchedulerFallbacks: s.SchedulerFallbacks,
			QualityReportsDiscarded: s.QualityDeliveryDiscarded, NoEffectBudget: c.s.BudgetTokens(),
			FirstFlightTimeouts: c.firstTimeouts, LogLinesDropped: c.hk.logLinesDropped(),
		}
	})
	return out
}

// ShapingStats returns what traffic shaping did on the pipe. Once the pipe has
// ended it returns the last values, with EndedAt set.
func (p *Pipe) ShapingStats() (out PipeShapingStats) {
	if !p.ok() {
		return out
	}
	c := p.c
	c.peek(func() {
		var ok bool
		if out, ok = c.shapingLocked(p.id); ok {
			return
		}
		if f := p.end.final; f != nil {
			out = f.shaping.clone()
		} else {
			out.At = c.forgottenAt()
			out.EndedAt = out.At
		}
	})
	return out
}

func (c *Conn) shapingLocked(id uint64) (PipeShapingStats, bool) {
	x, ok := c.s.PipeShaping(id)
	if !ok {
		return PipeShapingStats{}, false
	}
	return PipeShapingStats{At: c.clk.wall(c.snapshotTimeLocked()), EndedAt: c.clk.since(c.s.EndedAt()), Injections: x.Injections, RecordSplits: x.RecordSplits.Splits, RecordSplitsRejected: x.RecordSplits.Rejected,
		Accounts: x.Accounts.Accounts, LocalAccounts: x.Accounts.Local, BytesClipped: x.Accounts.ClippedBytes}, true
}

// String formats the counters, for example "3 of 1000 tcp segments lost".
func (x CarrierCounters) String() string {
	return strconv.FormatUint(x.Lost, 10) + " of " + strconv.FormatUint(x.Sent, 10) + " " + x.Unit.String() + " lost"
}

// String returns the name in lower case, for example "default".
func (x SettingSource) String() string {
	switch x {
	case SettingDefault:
		return "default"
	case SettingLocal:
		return "local"
	case SettingPeer:
		return "peer"
	}
	return "SettingSource(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name in lower case, for example "acks".
func (x RTTSource) String() string {
	switch x {
	case RTTFromNone:
		return "none"
	case RTTFromAcks:
		return "acks"
	case RTTFromPings:
		return "pings"
	}
	return "RTTSource(" + strconv.FormatUint(uint64(x), 10) + ")"
}
