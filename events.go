package zmux

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/shaping"
)

// EventKind is the kind of a session event. The comment of each kind
// names the Event fields it sets; the other fields are zero.
type EventKind uint8

const (
	// EventPipeAdded reports that a local outbound pipe direction appeared
	// (Pipe, Direction).
	EventPipeAdded EventKind = iota + 1
	// EventPipeJoined reports that an outbound pipe direction became active
	// (Pipe, Direction).
	EventPipeJoined
	// EventPipeSuspect reports that an outbound pipe direction stopped making
	// progress (Pipe, Direction).
	EventPipeSuspect
	// EventPipeRecovered reports that a suspect outbound direction is active
	// again (Pipe, Direction).
	EventPipeRecovered
	// EventPipeFailed reports that an outbound pipe direction failed (Pipe,
	// Direction).
	EventPipeFailed
	// EventPipeClosed reports that a pipe direction ended: the outbound
	// one closed (DirectionSendOnly) or the inbound one ended (DirectionReceiveOnly)
	// (Pipe, Direction). Retirement is reported by EventPipesRetired.
	EventPipeClosed
	// EventPipePriorityChanged reports that the effective tier, standby state
	// or weight of an outbound pipe changed (Pipe, Priority, Standby, Weight,
	// Source).
	EventPipePriorityChanged
	// EventTierSaturation reports that the usable pipes of a tier became
	// saturated or stopped being so (Priority, Saturated).
	EventTierSaturation
	// EventJoinAuthFailed reports that joins failed authentication for a
	// Reason (Reason, Count: the failures of that reason since the event
	// was last read).
	EventJoinAuthFailed
	// EventSessionSuspended reports that every pipe of a direction was lost and
	// the session waits for a resume (no fields).
	EventSessionSuspended
	// EventSessionResumed reports that a suspended session has a pipe again (no
	// fields).
	EventSessionResumed
	// EventGoAwayReceived reports that the peer sent GOAWAY (GoAway).
	EventGoAwayReceived
	// EventResumeUnattended follows EventSessionSuspended when nothing in
	// the library will dial for the session: it can rejoin (the peer gave
	// a Session Locator) with no session controller. It ends at its resume
	// timeout unless the application adds a pipe (no fields). It is also
	// logged as a warning (Config.Hooks.Logger). Applications that resume with
	// AddPipe can react to EventSessionSuspended. An unread event leaves
	// the queue when EventSessionResumed occurs.
	EventResumeUnattended
	// EventPipeQualityChanged reports that a pipe (PipeID) has new
	// measurements. It means only: read the pipe's statistics again. The first
	// measurement is reported too, and a new subscriber is told once about
	// every pipe that already has some. Unread events merge into one per pipe.
	// There is at most one per pipe per second unless its quality band says
	// otherwise. One also follows when a change of the network has discarded
	// the measurements. Nothing tells that a measurement expired: an
	// application that shows readings also reads them from time to time.
	EventPipeQualityChanged
	// EventCapacityBelow reports that the outbound capacity fell below the
	// CapacityFloor (Capacity).
	EventCapacityBelow
	// EventCapacityRestored reports that the outbound capacity is back above
	// the CapacityFloor (Capacity).
	EventCapacityRestored
	// EventCarrierCandidate reports a carrier candidate observation
	// (Carrier, Outcome).
	EventCarrierCandidate
	// EventCarrierChosen reports the selected bootstrap kind, and every
	// later switch to another kind (Carrier).
	EventCarrierChosen
	// EventPipesRetired is the one report of retirement (Retired, Failed,
	// Closed, Last): it enters the queue at the first retirement after the
	// previous one was read and accumulates until it is read, the unread
	// events of each retired pipe leaving the queue for it.
	EventPipesRetired
	// EventEpochCommitted reports that the session committed an epoch (Epoch):
	// its secret is known, and joins of it are accepted.
	EventEpochCommitted
	// EventEpochDeleted reports that an epoch (Epoch), its keys and its
	// Locators were deleted.
	EventEpochDeleted
	// EventDatagramPathChanged reports new session datagram limits.
	// DatagramPath (DatagramPayload): the carrier's datagram size
	// changed (path MTU discovery), another pipe carries the datagrams, or
	// they moved between the carrier's datagrams and records. It is
	// noticed when the session sends or its pipes change.
	EventDatagramPathChanged
	// EventStreamPlaced reports a STREAM range handed to a multipath
	// carrier, including copies and retransmissions.
	EventStreamPlaced
	// EventStreamGapStarted reports the leading missing offset. PipeID is
	// the pipe of the arriving STREAM that exposed the gap.
	EventStreamGapStarted
	// EventStreamGapFilled reports that the leading missing byte arrived.
	// PipeID is the pipe of that arrival and GapWait is the elapsed time.
	EventStreamGapFilled
	// EventPipePathQuality reports evidence for local replacement or shared
	// path deterioration, and when the observed deterioration clears.
	EventPipePathQuality
	// EventPipeHealthChanged carries a direction transition in Health.
	EventPipeHealthChanged
	// EventShaping is a tracing event for a committed or completed cover request.
	EventShaping
	// EventTargetChanged reports a committed controller revision.
	EventTargetChanged
	// EventBatchReserved reports a capacity reservation.
	EventBatchReserved
	// EventDrainCommitted reports a committed member drain.
	EventDrainCommitted
	// EventBatchRolledBack reports a canceled capacity reservation.
	EventBatchRolledBack
	// EventRedialCalled reports an actual Join opener invocation.
	EventRedialCalled
	// EventRedialFinished reports the terminal outcome of that invocation.
	EventRedialFinished
	// EventPipeHold reports that the hold of an attachment changed: its
	// effective value or the ends holding it (Pipe, Held, HeldBy).
	EventPipeHold
	// EventQuotaCarrierChanged reports a committed change of an affinity
	// quota's anchor candidate (Group, Quota, FromCandidate, ToCandidate,
	// AffinityCause and, for a failover, Blocker).
	EventQuotaCarrierChanged
	// EventPipeHoldSettled reports that this endpoint's hold of a pipe
	// settled (Pipe.WaitHeld, PipeDiagnostics.HoldSettled). A release is
	// EventPipeHold.
	EventPipeHoldSettled
)

var pipeEventNames = [...]string{"", "PipeAdded", "PipeJoined", "PipeSuspect", "PipeRecovered", "PipeFailed",
	"PipeClosed", "PipePriorityChanged", "TierSaturation", "JoinAuthFailed", "SessionSuspended",
	"SessionResumed", "GoAwayReceived", "ResumeUnattended", "PipeQualityChanged", "CapacityBelow",
	"CapacityRestored", "CarrierCandidate", "CarrierChosen", "PipesRetired", "EpochCommitted", "EpochDeleted",
	"DatagramPathChanged", "StreamPlaced", "StreamGapStarted", "StreamGapFilled", "PipePathQuality", "PipeHealthChanged", "Shaping",
	"TargetChanged", "BatchReserved", "DrainCommitted", "BatchRolledBack", "RedialCalled", "RedialFinished", "PipeHold", "QuotaCarrierChanged",
	"PipeHoldSettled"}

func (k EventKind) String() string {
	if int(k) < len(pipeEventNames) {
		return pipeEventNames[k]
	}
	return "PipeEventKind(?)"
}

// JoinAuthReason says why a Hello failed verification.
type JoinAuthReason uint8

// Reasons of EventJoinAuthFailed: the Hello did not open (auth), its payload did
// not parse (the error class of the failure), or its key share was refused after
// the Pipe ID was used (kex).
const (
	JoinAuthReasonAuth               = JoinAuthReason(core.JoinAuthAEAD)
	JoinAuthReasonMissingField       = JoinAuthReason(core.JoinAuthMissingField)
	JoinAuthReasonBadField           = JoinAuthReason(core.JoinAuthBadField)
	JoinAuthReasonTLVTruncated       = JoinAuthReason(core.JoinAuthTLVTruncated)
	JoinAuthReasonTLVNonMinimal      = JoinAuthReason(core.JoinAuthTLVNonMinimal)
	JoinAuthReasonTLVOrder           = JoinAuthReason(core.JoinAuthTLVOrder)
	JoinAuthReasonTLVUnknownCritical = JoinAuthReason(core.JoinAuthTLVUnknownCritical)
	JoinAuthReasonKex                = JoinAuthReason(core.JoinAuthKex)
)

// String returns the name the API specification uses ("auth", "kex", ...).
func (r JoinAuthReason) String() string { return core.JoinAuthReason(r).String() }

// Event is a session event, as NextEvent and Tracer.Event report it. Kind
// says which of the other fields are set (see EventKind). Stream events
// are delivered through Tracer.Event when Tracer.StreamEvents is enabled.
type Event struct {
	StreamAt time.Time
	Shaping  *shaping.Event // EventShaping
	Health   *PipeHealthChange
	// GoAway of EventGoAwayReceived.
	GoAway  *GoAway
	Outcome AttemptReason
	// Variant is the PipeIO.Variant of a pipe event's carrier while the
	// pipe has one, and the candidate's of EventCarrierCandidate and
	// EventCarrierChosen.
	Variant string
	Source  string
	Last    []PipeID
	// Group, Quota, FromCandidate and ToCandidate of EventQuotaCarrierChanged.
	Group                      GroupID
	Quota                      QuotaID
	FromCandidate, ToCandidate CandidateID
	// Batch, Attempt, Member and Revision identify controller commits.
	BindingGeneration, PreviousGeneration uint64
	BindingCause                          BindingCause
	Batch                                 uint64
	Attempt                               AttemptID
	Member                                MemberID
	Revision                              uint64
	// Epoch of EventEpochCommitted and EventEpochDeleted.
	Epoch uint64
	// Count of EventJoinAuthFailed: the failures with its Reason since the
	// event was last read, at least 1 (a Tracer gets one event per
	// failure, with Count 1).
	Count uint64
	// PipeID is the pipe ID of a pipe event.
	PipeID PipeID
	// Stream events are opt-in through Tracer.StreamEvents. Offsets and
	// lengths are wire bytes, including any preamble. StreamLength is
	// set for placements. StreamAt is the event time on the session clock.
	StreamID                   StreamID
	StreamOffset, StreamLength uint64
	GapWait                    time.Duration
	// Priority is the tier (EventPipePriorityChanged,
	// EventTierSaturation); Weight the pipe's weight
	// (EventPipePriorityChanged); Source where the priority comes from, as
	// PipeDiagnostics.PrioritySource says: "local" (a setting of this
	// endpoint), "peer" (the peer's request) or "default".
	Priority uint64
	Weight   uint64
	// Capacity is how many bytes per second all usable pipes can carry
	// together (EventCapacityBelow, EventCapacityRestored).
	Capacity uint64
	// Retired counts the pipes retired since EventPipesRetired was last
	// read; Failed and Closed, of those, the ones whose failure or end
	// without failure had not been read; Last the IDs of the last retired
	// pipes, at most four, oldest first. An application that needs every
	// retired ID compares Pipes with the handles it holds. A Tracer gets
	// one event per retired pipe (Retired 1, Last that pipe, Failed 1 if
	// the pipe failed, else Closed 1).
	Retired, Failed, Closed uint64
	// DatagramPayload of EventDatagramPathChanged: the new
	// DatagramPath of a session datagram.
	DatagramPayload int
	// NativeDatagramPayload is the event's carrier-channel limit.
	NativeDatagramPayload int
	// FateGroup and RetryAfter are set for EventPipePathQuality. The pipe's
	// statistics have the measurements. RetryAfter is a replacement delay
	// suggestion; zero means no redial.
	FateGroup  uint64
	RetryAfter time.Duration
	Kind       EventKind
	// Direction of a pipe event, from the local endpoint.
	Direction Direction
	// Standby (EventPipePriorityChanged) and Saturated
	// (EventTierSaturation).
	Standby   bool
	Saturated bool
	// Held and HeldBy of EventPipeHold and EventPipeHoldSettled.
	Held   bool
	HeldBy HoldSource
	// NativeDatagramAvailable reports whether the event's path has a carrier datagram channel.
	NativeDatagramAvailable bool
	// Reason of EventJoinAuthFailed.
	Reason JoinAuthReason
	// Carrier is the pipe's carrier kind (PipeIO.Carrier) of a pipe event,
	// the candidate's of EventCarrierCandidate and EventCarrierChosen;
	// Outcome that of EventCarrierCandidate.
	Carrier CarrierKind
	// PathQuality is the reason for EventPipePathQuality.
	PathQuality PipePathQualityReason
	// AffinityCause and, for a failover, Blocker of EventQuotaCarrierChanged.
	AffinityCause AffinityCause
	Blocker       AffinityBlocker
}

// retiredLast is the number of IDs EventPipesRetired keeps.
const retiredLast = 4

// terminal reports a pipe's terminal event.
func terminal(k EventKind) bool { return k == EventPipeFailed || k == EventPipeClosed }

// eventKey identifies the one unread event a queue holds for it (the event key
// table): the kind plus what distinguishes the occurrences of the
// kind. Fields a kind does not use are zero.
type eventKey struct {
	variant    string // CarrierCandidate
	id         uint64 // pipe ID for pipe events, priority for TierSaturation
	kind       EventKind
	dir        Direction // Suspect, Recovered, Failed, Closed
	carrier    CarrierKind
	reason     JoinAuthReason
	controller uint8 // slot of a recent controller event
}

// pipeKeys lists the events keyed by pipe, and whether their key holds the
// direction: the keys a retired pipe leaves the queue with.
var pipeKeys = [...]struct {
	kind EventKind
	dir  bool
}{
	{EventPipeAdded, false}, {EventPipeJoined, false}, {EventPipePriorityChanged, false},
	{EventPipeQualityChanged, false}, {EventPipePathQuality, false}, {EventPipeSuspect, true}, {EventPipeRecovered, true},
	{EventPipeFailed, true}, {EventPipeClosed, true}, {EventPipeHealthChanged, true}, {EventPipeHold, false},
	{EventPipeHoldSettled, false},
}

// pipeEvent reports whether events of kind k belong to a pipe (Pipe set).
func pipeEvent(k EventKind) bool {
	for _, p := range pipeKeys {
		if p.kind == k {
			return true
		}
	}
	return false
}

// keyOf returns the key of ev.
func keyOf(ev *Event) eventKey {
	k := eventKey{kind: ev.Kind}
	for _, p := range pipeKeys {
		if p.kind == ev.Kind {
			k.id = uint64(ev.PipeID)
			if p.dir {
				k.dir = ev.Direction
			}
			return k
		}
	}
	switch ev.Kind {
	case EventTierSaturation:
		k.id = ev.Priority
	case EventJoinAuthFailed:
		k.reason = ev.Reason
	case EventCarrierCandidate:
		k.carrier, k.variant = ev.Carrier, ev.Variant
	case EventPipeAdded, EventPipeJoined, EventPipeSuspect, EventPipeRecovered, EventPipeFailed, EventPipeClosed,
		EventPipePriorityChanged, EventPipeQualityChanged, EventSessionSuspended, EventSessionResumed,
		EventGoAwayReceived, EventResumeUnattended, EventCapacityBelow, EventCapacityRestored, EventCarrierChosen,
		EventPipesRetired, EventEpochCommitted, EventEpochDeleted, EventDatagramPathChanged,
		EventStreamPlaced, EventStreamGapStarted, EventStreamGapFilled, EventPipePathQuality, EventPipeHealthChanged, EventShaping,
		EventTargetChanged, EventBatchReserved, EventDrainCommitted, EventBatchRolledBack, EventRedialCalled, EventRedialFinished, EventPipeHold,
		EventQuotaCarrierChanged, EventPipeHoldSettled:
		// Keyed by the kind alone (the pipe events above by their entry in pipeKeys).
	}
	return k
}

// keepFirst reports the kinds whose unread event a later occurrence of the
// key leaves as it is: each occurs once per pipe (direction).
func keepFirst(k EventKind) bool {
	return k == EventPipeAdded || k == EventPipeJoined || terminal(k)
}

// Keep protocol timestamps until delivery. The tracer takes a separate
// snapshot of every occurrence, including transitions later coalesced.
type queuedHealth struct {
	base          time.Time
	before, after core.DirectionHealth
	seq           uint64
	at            core.Time
	wait          core.Duration
	err           error
}

func (h *queuedHealth) event(k eventKey) Event {
	clk := clock{base: h.base}
	id := PipeID(k.id)
	return Event{Kind: k.kind, PipeID: id, Direction: k.dir, Health: &PipeHealthChange{
		Seq: h.seq, PipeID: id, Dir: k.dir, Before: clk.directionHealth(h.before), After: clk.directionHealth(h.after),
		Reason: PipeHealthReason(h.after.Reason), At: clk.wall(h.at), SinceJoin: time.Duration(h.wait), Err: h.err}}
}

// eventNode is the one unread event of a key, on the queue's list.
type eventNode struct {
	prev, next *eventNode
	key        eventKey
	full       *Event
	health     *queuedHealth
	variant    string
	epoch      uint64
	direction  Direction
	carrier    CarrierKind
}

// Lifecycle events usually account for the entire unread queue. Their
// kind is already in the key. Keep the full payload only for other kinds.
func (n *eventNode) store(ev Event) {
	switch ev.Kind {
	case EventPipeAdded, EventPipeJoined, EventPipeClosed, EventPipeFailed, EventPipeRecovered, EventPipeSuspect:
		n.direction, n.carrier, n.variant = ev.Direction, ev.Carrier, ev.Variant
	case EventEpochCommitted, EventEpochDeleted:
		n.epoch = ev.Epoch
	default:
		if n.full == nil {
			n.full = new(Event)
		}
		*n.full = ev
	}
}
func (n *eventNode) event() Event {
	if n.full != nil {
		return *n.full
	}
	if n.health != nil {
		return n.health.event(n.key)
	}
	return Event{Kind: n.key.kind, Epoch: n.epoch, PipeID: PipeID(n.key.id), Direction: n.direction, Carrier: n.carrier, Variant: n.variant}
}

// eventQueue holds session events for NextEvent; it is guarded by the
// session lock. It is the keyed queue of the event key table: a map from
// key to a node of one list in the order of the keys' latest occurrences.
// It holds at most one unread event per key and never drops one, so its
// size is bounded by what the session holds (pipes, tiers, carrier
// candidates) plus a fixed number of keys; a retired pipe's keys leave it.
type eventQueue struct {
	held           map[uint64]*joinEventHold
	idx            map[eventKey]*eventNode
	count          int
	seenOut        map[uint64]core.OutState
	dirs           map[uint64]uint8 // per pipe: dirInEnded, dirOutEnded
	head, tail     *eventNode
	waiters        []*core.Signal
	fresh          []Event // every occurrence for the tracer, nil when tracing is disabled
	frozen         bool    // the session is CLOSED: nothing more enters
	controllerNext uint8
	pollAdvice     bool // NextEvent enabled advice; StopEvents releases it
}

func (e *eventQueue) pushHealth(k eventKey, h queuedHealth) {
	if e.frozen {
		return
	}
	if e.fresh != nil {
		e.fresh = append(e.fresh, h.event(k))
	}
	dst := e
	if hold := e.held[k.id]; hold != nil {
		dst = &hold.queue
	}
	n, _ := dst.touch(k)
	if n.health == nil {
		n.health = new(queuedHealth)
	}
	*n.health = h
}

// Bits of eventQueue.dirs: the terminal event of a direction entered the
// queue.
const (
	dirInEnded uint8 = 1 << iota
	dirOutEnded
)

// freeze ends what enters the queue and the tracer's view: the session is
// CLOSED (what is queued is still read).
func (e *eventQueue) freeze() { e.frozen = true }

func (e *eventQueue) link(n *eventNode) {
	n.prev = e.tail
	if e.tail != nil {
		e.tail.next = n
	} else {
		e.head = n
	}
	e.tail = n
}

func (e *eventQueue) unlink(n *eventNode) {
	if n.prev != nil {
		n.prev.next = n.next
	} else {
		e.head = n.next
	}
	if n.next != nil {
		n.next.prev = n.prev
	} else {
		e.tail = n.prev
	}
	n.prev, n.next = nil, nil
}

// Two bidirectional pipes need only their lifecycle, health and epoch
// events. Index longer lists, with hysteresis when readers catch up.
const smallEventQueue = 12

func (e *eventQueue) lookup(k eventKey) *eventNode {
	if e.idx != nil {
		return e.idx[k]
	}
	for n := e.head; n != nil; n = n.next {
		if n.key == k {
			return n
		}
	}
	return nil
}
func (e *eventQueue) forget(k eventKey) {
	e.count--
	if e.count <= smallEventQueue/2 {
		e.idx = nil
	} else {
		delete(e.idx, k)
	}
}

// remove takes the unread event of k off the queue, if any.
func (e *eventQueue) remove(k eventKey) *eventNode {
	n := e.lookup(k)
	if n != nil {
		e.unlink(n)
		e.forget(k)
	}
	return n
}

// touch returns the node of k, appended at the tail when the key had none
// and moved there otherwise (isNew: it had none).
func (e *eventQueue) touch(k eventKey) (n *eventNode, isNew bool) {
	if n = e.lookup(k); n != nil {
		e.unlink(n)
		e.link(n)
		return n, false
	}
	if e.idx == nil && e.count >= smallEventQueue {
		e.idx = make(map[eventKey]*eventNode, e.count+1)
		for p := e.head; p != nil; p = p.next {
			e.idx[p.key] = p
		}
	}
	n = &eventNode{key: k}
	e.count++
	if e.idx != nil {
		e.idx[k] = n
	}
	e.link(n)
	return n, true
}

// len is the number of unread events.
func (e *eventQueue) len() int { return e.count }

// pop takes the oldest unread event.
func (e *eventQueue) pop() (Event, bool) {
	n := e.head
	if n == nil {
		return Event{}, false
	}
	e.unlink(n)
	e.forget(n.key)
	return n.event(), true
}

// push records an occurrence of ev: it is appended at the tail, or, when
// its key has an unread event, merged into it as the event key table says
// and moved to the tail. A configured tracer sees every occurrence.
func (e *eventQueue) push(ev Event) {
	if e.frozen {
		return
	}
	if ev.Kind == EventJoinAuthFailed && ev.Count == 0 {
		ev.Count = 1
	}
	if e.fresh != nil {
		e.fresh = append(e.fresh, ev)
	}
	if terminal(ev.Kind) {
		bit := dirOutEnded
		if ev.Direction == DirectionReceiveOnly {
			bit = dirInEnded
		}
		e.mark(uint64(ev.PipeID), bit)
	}
	if ev.Kind == EventSessionResumed {
		e.remove(eventKey{kind: EventResumeUnattended}) // stale once resumed
	}
	var k eventKey
	switch ev.Kind {
	case EventTargetChanged, EventBatchReserved, EventDrainCommitted, EventBatchRolledBack, EventRedialCalled, EventRedialFinished,
		EventQuotaCarrierChanged:
		k = eventKey{kind: EventTargetChanged, controller: e.controllerNext}
		e.controllerNext++
	default:
		k = keyOf(&ev)
	}
	if h := e.held[k.id]; h != nil && pipeEvent(k.kind) {
		h.queue.merge(k, ev)
	} else {
		e.merge(k, ev)
	}
}

func (e *eventQueue) merge(k eventKey, ev Event) {
	if keepFirst(ev.Kind) && e.lookup(k) != nil {
		return
	}
	n, isNew := e.touch(k)
	switch {
	case isNew:
		n.store(ev)
	case ev.Kind == EventJoinAuthFailed:
		n.full.Count += ev.Count
	default:
		n.store(ev)
	}
}

// mark sets bits of a pipe's dirs.
func (e *eventQueue) mark(id uint64, bits uint8) {
	if e.dirs == nil {
		e.dirs = map[uint64]uint8{}
	}
	e.dirs[id] |= bits
}

// retire folds the unread events of a retired pipe into the queue's
// EventPipesRetired, adding one when none is unread; the tracer gets the
// retirement alone (Retired 1, Failed or Closed 1, by the pipe's own
// failure flag, whether or not its end was read). The queue counts the
// pipe, in Failed when failed and in Closed otherwise, only when the
// application read none of its terminal events; a terminal event that
// never entered the queue was not read.
func (e *eventQueue) retire(id uint64, failed bool) {
	if e.frozen {
		return
	}
	if e.fresh != nil {
		one := Event{Kind: EventPipesRetired, Retired: 1, Last: []PipeID{PipeID(id)}}
		if failed {
			one.Failed = 1
		} else {
			one.Closed = 1
		}
		e.fresh = append(e.fresh, one)
	}
	if h := e.held[id]; h != nil {
		h.retired, h.failed = true, failed
		return
	}
	e.foldRetired(id, failed)
}

func (e *eventQueue) foldRetired(id uint64, failed bool) {
	queued := e.dirs[id] & (dirInEnded | dirOutEnded) // terminal events that entered the queue
	delete(e.dirs, id)
	delete(e.seenOut, id)
	var unread uint8 // of those, the ones still in the queue
	for _, p := range pipeKeys {
		dirs := [...]Direction{DirectionBidirectional, DirectionSendOnly, DirectionReceiveOnly}
		n := 1 // keys without a direction hold the zero value
		if p.dir {
			n = len(dirs)
		}
		for _, dir := range dirs[:n] {
			if e.remove(eventKey{kind: p.kind, id: id, dir: dir}) != nil && terminal(p.kind) {
				if dir == DirectionReceiveOnly {
					unread |= dirInEnded
				} else {
					unread |= dirOutEnded
				}
			}
		}
	}
	unreadEnd := queued&^unread == 0 // no queued terminal event was read (none queued counts)
	n, isNew := e.touch(eventKey{kind: EventPipesRetired})
	if isNew {
		n.store(Event{Kind: EventPipesRetired})
	}
	sum := n.full
	sum.Retired++
	if unreadEnd && failed {
		sum.Failed++
	} else if unreadEnd {
		sum.Closed++
	}
	sum.Last = append(sum.Last, PipeID(id))
	if l := len(sum.Last); l > retiredLast {
		sum.Last = append(sum.Last[:0], sum.Last[l-retiredLast:]...)
	}
}

// pipeGone is ErrPipeGone with the cause, when there is one.
func pipeGone(cause error) error {
	if cause == nil || errors.Is(cause, ErrPipeGone) {
		return cmp.Or(cause, ErrPipeGone)
	}
	return fmt.Errorf("%w: %w", ErrPipeGone, cause)
}

// endLocked fixes the result before publishing completion. Failure can
// precede protocol retirement by the entire suspension.
func (pd *pipeDrv) endLocked(cause error) {
	e := pd.end
	if e.terminal {
		return
	}
	e.terminal, e.err = true, cause
	if e.join != nil {
		_ = e.join.settleLocked(pipeGone(cause))
	}
	pd.accountSegment.retire()
	// A writer either sees the terminal state before parking or receives
	// this token. Both transitions hold the session lock.
	pd.writer.wake.FireLocked()
	for _, lo := range pd.lanes {
		lo.writer.wake.FireLocked()
	}
	// Pipe.Done also waits for physical close and the last worker.
	pd.gs.whenFinished(e.end)
}

// carrierFailedLocked keeps the error of a carrier that failed before this
// endpoint closed it, if the pipe ended without a cause meanwhile: the peer's
// PIPE_ABANDON can overtake the error that it follows from. Done is still
// open, since it waits for the caller.
func (pd *pipeDrv) carrierFailedLocked(err error) {
	e := pd.end
	//goland:noinspection GoDirectComparisonOfErrors // a wrapped one has a cause
	if !e.terminal || e.err != ErrPipeGone { //nolint:errorlint // no cause at all
		return
	}
	e.err = err
	if f := e.final; f != nil {
		f.stats.Failure = err
	} else {
		pd.c.s.SetPipeFailure(pd.id, err)
	}
}

// drainEventsLocked moves the core's events into the queue and reports
// whether NextEvent's waiters are due a wake (wakeEventWaitersLocked).
func (c *Conn) drainEventsLocked() bool {
	if queues := c.controlWork; queues != nil {
		for _, id := range queues.retiredDone {
			if pd := c.pipes.get(id); pd != nil {
				c.pipes.remove(id)
				pd.nest.drop()
			}
		}
		queues.retiredDone, queues.retiredIDs = queues.retiredIDs, queues.retiredDone[:0]
	}
	q := &c.events
	for {
		e, ok := c.s.PollEvent()
		if !ok {
			break
		}
		switch e.Kind {
		case core.EvStreamPlaced:
			c.traceStream(e, EventStreamPlaced, DirectionSendOnly)
		case core.EvStreamGapStarted:
			c.traceStream(e, EventStreamGapStarted, DirectionReceiveOnly)
		case core.EvStreamGapFilled:
			c.traceStream(e, EventStreamGapFilled, DirectionReceiveOnly)
		case core.EvPipeEnd:
			if pd := c.pipes.get(e.Pipe); pd != nil {
				pd.endLocked(e.Cause)
			}
		case core.EvPipeState:
			if pd := c.pipes.get(e.Pipe); pd != nil && pd.end.join != nil && !pd.end.join.settled {
				switch {
				case errors.Is(e.Cause, core.ErrJoinTimeout):
					_ = pd.end.join.settleLocked(ErrJoinTimeout)
				case errors.Is(e.Cause, core.ErrJoinRefused):
					_ = pd.end.join.settleLocked(ErrJoinRefused)
				case e.Dir == core.DirOut && (e.OutState == core.OutFailed || e.OutState == core.OutClosed || e.OutState == core.OutDraining),
					e.Dir == core.DirIn && e.InState == core.InEnded && pd.end.options().Direction == DirectionReceiveOnly:
					_ = pd.end.join.settleLocked(pipeGone(e.Cause))
				}
			}
			c.pipeStateEvent(e)
		case core.EvPipeHealth:
			dir := DirectionSendOnly
			if e.Dir == core.DirIn {
				dir = DirectionReceiveOnly
			}
			q.pushHealth(eventKey{kind: EventPipeHealthChanged, id: e.Pipe, dir: dir}, queuedHealth{base: c.clk.base, before: e.HealthBefore, after: e.HealthAfter, seq: e.Count, at: e.At, wait: e.Wait, err: e.Cause})
		case core.EvJoinAuthFailed:
			q.push(Event{Kind: EventJoinAuthFailed, Reason: JoinAuthReason(e.Reason), Count: 1})
		case core.EvEstablished:
			c.detachSetupLocked()
			if pd := c.pipes.get(0); pd != nil && pd.channel != nil && pd.channel.pending != nil {
				pd.channel.pending.activate(pd)
			}
			c.hk.trace(traceItem{est: true})
		case core.EvSuspended:
			c.tightenAttemptDeadlinesLocked(e.At.Add(e.Wait))
			q.push(Event{Kind: EventSessionSuspended})
			if c.unattendedLocked() {
				q.push(Event{Kind: EventResumeUnattended})
				c.hk.warn("zmux: session suspended without a redial source (session controller): it ends at its resume timeout unless the application adds a pipe")
			}
			if c.lst != nil {
				if over := c.lst.sessionSuspended(c); len(over) > 0 {
					go closeSuspended(over)
				}
			} else {
				c.suspGeneration++
			}
			c.s.Config().Budget.TrackSuspension(suspension{c, c.suspGeneration}, true)
		case core.EvResumed:
			c.s.Config().Budget.TrackSuspension(suspension{c, c.suspGeneration}, false)
			q.push(Event{Kind: EventSessionResumed})
			if c.lst != nil {
				c.lst.sessionResumed(c)
			}
		case core.EvGoAwayReceived:
			q.push(Event{Kind: EventGoAwayReceived, GoAway: &GoAway{MaxBidi: e.MaxBidi, MaxUni: e.MaxUni,
				ErrorCode: ApplicationErrorCode(e.Code)}})
		case core.EvTierSaturation:
			q.push(Event{Kind: EventTierSaturation, Priority: e.Code, Saturated: e.Saturated})
		case core.EvPipePathQuality:
			q.push(Event{Kind: EventPipePathQuality, PipeID: PipeID(e.Pipe), Direction: DirectionSendOnly,
				PathQuality: PipePathQualityReason(e.PathQuality), FateGroup: e.Code, RetryAfter: time.Duration(e.Wait)})
		case core.EvPipeQuality:
			q.push(Event{Kind: EventPipeQualityChanged, PipeID: PipeID(e.Pipe),
				Carrier: CarrierKind(c.s.PipeKind(e.Pipe))})
		case core.EvCapacityBelow:
			q.push(Event{Kind: EventCapacityBelow, Capacity: rateBytes(e.Rate)})
		case core.EvCapacityRestored:
			q.push(Event{Kind: EventCapacityRestored, Capacity: rateBytes(e.Rate)})
		case core.EvDatagramPath:
			q.push(Event{Kind: EventDatagramPathChanged, DatagramPayload: int(e.Count), NativeDatagramPayload: int(e.Code), NativeDatagramAvailable: e.Native})
		case core.EvPipePriority:
			q.push(Event{Kind: EventPipePriorityChanged, PipeID: PipeID(e.Pipe), Priority: e.Code, Standby: e.Saturated,
				Weight: e.Count, Source: e.Source, Carrier: CarrierKind(c.s.PipeKind(e.Pipe))})
		case core.EvPipeHold:
			q.push(Event{Kind: EventPipeHold, PipeID: PipeID(e.Pipe), Held: e.Saturated, HeldBy: HoldSource(e.Code),
				Carrier: CarrierKind(c.s.PipeKind(e.Pipe))})
		case core.EvPipeHoldSettled:
			q.push(Event{Kind: EventPipeHoldSettled, PipeID: PipeID(e.Pipe), Held: true, HeldBy: HoldSource(e.Code),
				Carrier: CarrierKind(c.s.PipeKind(e.Pipe))})
		case core.EvPipeAttached:
			if pd := c.pipes.get(e.Pipe); pd != nil {
				if o := pd.end.join; o != nil {
					_ = o.settleLocked(nil)
				}
			}

		case core.EvJoinKeys:
			c.s.NotifyCapacity()

		case core.EvEpochCommitted:
			q.push(Event{Kind: EventEpochCommitted, Epoch: e.Code})

		case core.EvEpochDeleted:
			q.push(Event{Kind: EventEpochDeleted, Epoch: e.Code})
		case core.EvLocatorAdded:
			if c.lst != nil {
				c.lst.addLocator(c, e.Frame)
			}
		case core.EvLocatorRemoved:
			if c.lst != nil {
				c.lst.removeLocator(c, e.Frame)
			}
		case core.EvShaping:
			c.hk.trace(traceItem{ev: Event{Kind: EventShaping, PipeID: PipeID(e.Pipe), Shaping: e.Shape}})
		case core.EvClosed:
			if c.suspGeneration > 0 {
				c.s.Config().Budget.TrackSuspension(suspension{c, c.suspGeneration}, false)
			}
		case core.EvDatagramDropped:
			// Both surface through the statistics.
		}
	}
	if c.control != nil {
		c.control.observeQualityLocked()
		c.control.observeMembersLocked(c.s.TakeMemberChanges())
	}
	for _, ev := range q.fresh {
		c.hk.trace(traceItem{ev: ev})
	}
	clear(q.fresh)
	q.fresh = q.fresh[:0]
	// NextEvent can now read the queue or report an exclusive consumer.
	return len(q.waiters) > 0 && (q.head != nil || (c.handlers != nil && c.handlers.eventsRegistered))
}

// wakeEventWaitersLocked appends NextEvent's waiters to wakes, which the
// epilogue fires outside the lock.

// traceStream hands one stream placement or gap event to the tracer.
func (c *Conn) traceStream(e core.Event, kind EventKind, dir Direction) {
	c.hk.trace(traceItem{ev: Event{Kind: kind, Direction: dir, PipeID: PipeID(e.Pipe), StreamID: StreamID(e.Stream),
		StreamOffset: e.Offset, StreamLength: e.Count, StreamAt: c.clk.wall(e.At), GapWait: time.Duration(e.Wait)}})
}

func (c *Conn) wakeEventWaitersLocked(wakes []*core.Signal) []*core.Signal {
	q := &c.events
	wakes = append(wakes, q.waiters...)
	clear(q.waiters)
	q.waiters = q.waiters[:0]
	return wakes
}

func (c *Conn) pipeStateEvent(e core.Event) {
	q := &c.events

	if e.Dir != core.DirOut {
		switch e.InState {
		case core.InRetired:
			if e.Pipe != 0 {
				// Forgotten at the next critical section, once the
				// carrier commands of this one have run.
				queues := c.controlQueues()
				queues.retiredIDs = append(queues.retiredIDs, e.Pipe)
			}
			q.retire(e.Pipe, e.Failed)
		case core.InEnded:
			if q.dirs[e.Pipe]&dirInEnded == 0 {
				q.push(Event{Kind: EventPipeClosed, PipeID: PipeID(e.Pipe), Direction: DirectionReceiveOnly,
					Carrier: CarrierKind(e.Carrier), Variant: c.variantLocked(e.Pipe)})
			}
		case core.InNone, core.InJoining, core.InOpen:
			// No inbound direction, or one not ended: nothing to report.
		}
		return
	}
	if q.seenOut == nil {
		q.seenOut = map[uint64]core.OutState{}
	}
	prev, seen := q.seenOut[e.Pipe]
	q.seenOut[e.Pipe] = e.OutState
	if !seen {
		q.push(Event{Kind: EventPipeAdded, PipeID: PipeID(e.Pipe), Direction: DirectionSendOnly, Carrier: CarrierKind(e.Carrier), Variant: c.variantLocked(e.Pipe)})
	}
	var k EventKind
	switch e.OutState {
	case core.OutActive:
		k = EventPipeJoined
		if prev == core.OutSuspect {
			k = EventPipeRecovered
		}
	case core.OutSuspect:
		k = EventPipeSuspect
	case core.OutFailed:
		k = EventPipeFailed
	case core.OutClosed:
		k = EventPipeClosed
	case core.OutNone, core.OutJoining, core.OutDraining, core.OutRetired:
		// No event of their own: a joining or draining direction is
		// reported once it settles, retirement by EventPipesRetired.
	}
	if k != 0 && prev != e.OutState {
		q.push(Event{Kind: k, PipeID: PipeID(e.Pipe), Direction: DirectionSendOnly, Carrier: CarrierKind(e.Carrier), Variant: c.variantLocked(e.Pipe)})
	}
}

// NextEvent returns the next session event, waiting until one arrives,
// ctx ends or the session ends. Once the session has ended and no event is
// left it returns the session's error.
//
// Events wait in a keyed queue: at most one unread event per key (a pipe's
// state of one direction, a tier, a carrier candidate, a kind of session
// event), which a new occurrence of the key updates and moves to the tail,
// so events are read in the order of their keys' latest occurrences and the
// last one read of a key is its latest state. The queue never drops an
// event and needs no bound of its own: its keys are those of the pipes,
// tiers and candidates the session holds, and a retired pipe's keys leave
// it for EventPipesRetired. Reading it is optional. Once the session has
// ended nothing more enters it. It is independent of Config.Hooks.Tracer, which
// receives every occurrence, on its own backlog, whether or not NextEvent
// is called. Concurrent callers each receive different events. Calling NextEvent
// enables path quality advice until StopEvents.
func (c *Conn) NextEvent(ctx context.Context) (Event, error) {
	if !c.ok() {
		return Event{}, net.ErrClosed
	}
	sig := core.NewSignal()
	first := true
	for {
		var ev Event
		var popped, closing bool
		var sessionDone <-chan struct{}
		err := lockedError(c, func() error {
			q := &c.events
			if c.handlers != nil && c.handlers.eventsRegistered {
				return ErrHandlerRegistered
			}
			if first && !q.frozen && !q.pollAdvice {
				q.pollAdvice = true
				c.s.EnablePathAdvice()
			}
			first = false
			ev, popped = q.pop()
			if popped {
				return nil
			}
			if !c.closing {
				sessionDone = c.done
			}
			closing = c.closing && len(q.held) == 0
			if !closing {
				sig.Drain()
				q.waiters = append(q.waiters, sig)
			}
			return nil
		})
		if err != nil || popped {
			return ev, err
		}
		if closing {
			return Event{}, c.closedErr()
		}
		select {
		case <-sig.C:
		case <-ctx.Done():
			c.locked(func() {
				for i, w := range c.events.waiters {
					if w == sig {
						c.events.waiters = append(c.events.waiters[:i], c.events.waiters[i+1:]...)
						break
					}
				}
			})
			return Event{}, ctx.Err()
		case <-sessionDone:
		}
	}
}

// closeSuspended closes sessions beyond the listener's MaxSuspended, the
// longest-suspended first, with ZMUX_RESUME_TIMEOUT.
func closeSuspended(cs []suspension) {
	for _, ticket := range cs {
		ticket.close()
	}
}
