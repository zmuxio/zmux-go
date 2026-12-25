package zmux

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/carrierio"
)

// setupDispatch is what a transform established about its carrier.
type setupDispatch uint8

const (
	dispatchShared    setupDispatch = iota // the first record decides
	dispatchExisting                       // a Join or a lane
	dispatchEstablish                      // authenticated by the transform
)

// SetupControl is the listener's side of one ListenerConfig.WrapPipe
// call: through it a transform that runs its own handshake (a secure
// layer such as seal) reports what it established, carries the session
// parameters in that handshake and hands the raw carrier back. The
// listener stays the one authority over the carrier's phases, deadlines,
// parameters and refusal; a transform that needs none of this ignores it.
//
// The listener passes it as PipeHint.Setup. Its methods are meant for the
// WrapPipe call that received it, from one goroutine. Once that call has
// returned they change nothing: Offer and ParameterOffer.Prepare return
// ErrSetupDone, Handoff returns its argument and false, and the others do
// nothing.
//
// When transforms are nested they share one SetupControl: only one of
// them may run a handshake through it (BeginHandshake, Offer, Existing,
// Authenticate). Handoff may be called by each.
type SetupControl struct {
	l    *Listener
	wait *attachment
	ctx  context.Context // the carrier's setup, for OfferConfig

	// mu orders the methods against the end of the WrapPipe call: once
	// done is set, the listener owns every field below without it.
	mu   sync.Mutex
	done bool

	raw, input PipeIO // the carrier and the guarded halves WrapPipe gets
	wrapping   bool   // a WrapPipe call runs on input

	// stopInterrupt joins the interrupt of the input halves: false when
	// it has closed them.
	stopInterrupt func() bool
	grace         atomic.Bool // a delivered offer lets the peer finish

	dispatch  setupDispatch
	inner     PipeIO // the authenticated I/O, to report a refusal on
	handshake bool

	// The carried record: Prepare succeeded, Commit followed it.
	prepared, committed bool
	// misuse is the first violation of the contract, which refuses the
	// carrier when WrapPipe returns.
	misuse error
}

// Clock is the listener's clock (Config.Runtime.ClockDomain). It judges the setup
// deadlines only, including the one of the context WrapPipe received: a
// transform that decides at a deadline compares its Now with the
// context's Deadline rather than waiting for the context to end. The At
// of a HandshakeWrite is wall-clock time, not read from Clock.
func (s *SetupControl) Clock() timeshim.Clock { return s.l.clk }

// enter locks the control for a method; false once WrapPipe returned.
func (s *SetupControl) enter() bool {
	s.mu.Lock()
	if s.done {
		s.mu.Unlock()
		return false
	}
	return true
}

// finish ends the WrapPipe call: the methods change nothing from now on.
// It returns the contract violation that refuses the carrier, if any,
// for a WrapPipe call that returned no error.
func (s *SetupControl) finish() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done = true
	switch {
	case s.misuse != nil:
		return s.misuse
	case s.prepared && !s.committed:
		return fmt.Errorf("%w: a prepared parameters record was never committed", ErrInvalidConfig)
	case s.committed && s.dispatch != dispatchEstablish:
		return fmt.Errorf("%w: carried parameters without SetupControl.Authenticate", ErrInvalidConfig)
	}
	return nil
}

// violate records the first contract violation. Called under mu.
func (s *SetupControl) violate(format string) {
	if s.misuse == nil {
		s.misuse = fmt.Errorf("%w: "+format, ErrInvalidConfig)
	}
}

// BeginHandshake enters the carrier's handshake phase: from now on the
// transform is bounded by the listener's HandshakeTimeout counted from
// the carrier's arrival instead of by the first-record deadline. The
// context WrapPipe received follows the change. The phase ends, and the
// first-record and session handshake clocks start, when the transform
// returns. Call it once the carrier is identified as a handshake of the
// transform (seal: a Hello), before its slow work; a second call does
// nothing.
func (s *SetupControl) BeginHandshake() {
	if !s.enter() {
		return
	}
	defer s.mu.Unlock()
	if s.handshake {
		return
	}
	s.handshake = true
	// An expired phase stays expired: the context ends at once.
	s.wait.clock.beginHandshake(s.l.clk.Now())
}

// Existing declares that the carrier passes through to an existing
// session: its first record is a Join or a lane. The listener then sends
// no parameters on it and refuses a first record that would start a new
// session. Existing and Authenticate exclude each other: a carrier
// declared both ways is refused when WrapPipe returns.
func (s *SetupControl) Existing() {
	if !s.enter() {
		return
	}
	defer s.mu.Unlock()
	if s.dispatch == dispatchEstablish {
		s.violate("SetupControl.Existing after Authenticate")
		return
	}
	s.dispatch = dispatchExisting
}

// Authenticate declares that the transform authenticated its peer and
// that inner is the I/O a session would use. From then on the result of
// WrapPipe is the decision on a new session: a successful return commits
// it (the listener selects and starts the session; ListenerConfig.OnAbandon
// covers it), and only such a result may introduce a CarrierRecordMode.
// A RefusalError after Authenticate is reported to the peer as its
// application close. Any other error is reported when the transform
// carried the parameters (ParameterOffer): a cancellation of setup as
// NO_ERROR, a panic as INTERNAL_ERROR and the rest as CONNECTION_REFUSED.
// Without carried parameters the carrier closes silently. Call it again to
// replace inner. A carried record (ParameterOffer.Commit) requires
// Authenticate before a successful return; after Existing it is a
// violation that refuses the carrier.
func (s *SetupControl) Authenticate(inner PipeIO) {
	if !s.enter() {
		return
	}
	defer s.mu.Unlock()
	if s.dispatch == dispatchExisting {
		s.violate("SetupControl.Authenticate after Existing")
		return
	}
	s.inner, s.dispatch = inner, dispatchEstablish
}

// Handoff stops the listener's interrupt of the input halves. It returns
// p, the transform's view of the carrier, with the original capabilities
// of its halves where they are the guarded input halves the listener
// passed to WrapPipe, and unchanged where an outer transform substituted
// its own. Call it once the transform needs no further raw reads, and
// before slow host checks, so that a setup deadline can no longer close
// the carrier under a reply still to be written. false: the interrupt has
// already closed the input (return the context's cause), or WrapPipe
// has returned. A half the transform wrapped again (a bufio.Reader, say)
// is not restored and keeps none of the original capabilities; the
// interrupt is stopped all the same.
func (s *SetupControl) Handoff(p PipeIO) (PipeIO, bool) {
	if !s.enter() {
		return p, false
	}
	defer s.mu.Unlock()
	return s.handoff(p)
}

// handoff joins the interrupt and restores q's halves if they are the
// guarded input halves.
func (s *SetupControl) handoff(q PipeIO) (PipeIO, bool) {
	if s.stopInterrupt != nil && !s.stopInterrupt() {
		return q, false
	}
	return s.restore(q), true
}

func (s *SetupControl) restore(q PipeIO) PipeIO {
	if s.wrapping && carrierio.SameHalf(q.R, s.input.R) && carrierio.SameHalf(q.W, s.input.W) {
		q.R, q.W, q.own = s.raw.R, s.raw.W, nil
	}
	return q
}

// Offer returns the session parameters for a transform that carries them
// in its handshake (seal: message 2), as a record of framing for a
// session in mode. Its Record is empty when the listener offers none on
// this carrier (the carrier is not bidirectional, the memory budget keeps
// too little room for a peer that proved nothing yet, or the
// record does not fit its accounting): len(Record()) == 0 means embed
// nothing. The listener selects the configuration with
// ListenerConfig.OfferConfig, passing facts as OfferRequest.Layer: what
// the handshake has proved so far, never anything that depends on the
// peer's early data. Call it at most once per carrier, at the protocol's
// fixed point, before Authenticate or Existing; an error (the OfferConfig
// selection failed, a second or late offer, ErrSetupDone) refuses the
// handshake. An offer the transform does not send fixes nothing.
func (s *SetupControl) Offer(mode RecordMode, framing Framing, facts any) (*ParameterOffer, error) {
	if !s.enter() {
		return nil, ErrSetupDone
	}
	defer s.mu.Unlock()
	if s.dispatch != dispatchShared {
		return nil, fmt.Errorf("%w: SetupControl.Offer after Authenticate or Existing", ErrInvalidConfig)
	}
	bp := s.wait.boot
	if !s.wrapping || s.raw.R == nil || s.raw.W == nil {
		return noOffer, nil
	}
	if bp.proposed {
		return nil, errRepeatedOffer
	}
	// The channel the session will see is the raw carrier's, which the
	// interrupt still guards.
	return bp.replyOffer(s.ctx, channelOf(s.restore(s.input)), mode, framing, facts, s)
}

// ParameterOffer is one session parameters record that a transform may
// carry in its handshake. The transform sends the whole record or none of
// it: Prepare before the message holding it is written, Commit once that
// message was written in full, then Authenticate before a successful
// return. When WrapPipe returns without an error, the listener refuses
// the carrier if a Prepare was not followed by Commit, a Commit had no
// successful Prepare before it, or a Commit was not followed by
// Authenticate. An offer never prepared nor committed fixes nothing. An
// offer with an empty Record carries nothing: its Prepare and Commit do
// nothing.
type ParameterOffer struct {
	record  []byte
	prepare func() error
	commit  func()
	s       *SetupControl
}

// Record is a copy of the exact record bytes to embed.
func (o *ParameterOffer) Record() []byte { return slices.Clone(o.record) }

// Prepare readies the session's receiver of the carrier and, from then
// on, lets a setup deadline wait for the peer to finish within the close
// bound instead of closing the carrier at once. An error means the record
// must not be sent; ErrSetupDone once WrapPipe returned. Repeated calls
// return the first result.
func (o *ParameterOffer) Prepare() error {
	if o.s == nil {
		return nil
	}
	s := o.s
	if !s.enter() {
		return ErrSetupDone
	}
	defer s.mu.Unlock()
	err := o.prepare()
	if err == nil {
		s.prepared = true
		s.grace.Store(true)
	}
	return err
}

// Commit records that the whole message holding the record was written:
// the parameters are delivered and bind the session. Without a
// successful Prepare before it, Commit delivers nothing and the carrier
// is refused when WrapPipe returns. Repeated calls, and calls after
// WrapPipe returned, do nothing.
func (o *ParameterOffer) Commit() {
	if o.s == nil {
		return
	}
	s := o.s
	if !s.enter() {
		return
	}
	defer s.mu.Unlock()
	if !s.prepared {
		s.violate("ParameterOffer.Commit without a successful Prepare")
		return
	}
	o.commit()
	s.committed = true
}

// noOffer is the offer of a carrier the listener offers nothing on.
var noOffer = &ParameterOffer{}

func newParameterOffer(record []byte, prepare func() error, commit func(), s *SetupControl) *ParameterOffer {
	return &ParameterOffer{record: record, prepare: sync.OnceValue(prepare), commit: sync.OnceFunc(commit), s: s}
}

// RefusalError refuses a new session with an application close of Code and
// Reason. If the session parameters were not sent yet they go first, which
// reserves no memory. Only cancellation of setup or a carrier that cannot
// take the parameters keeps it from the peer. A
// transform returns it for a peer it authenticated
// (SetupControl.Authenticate), seal's Gate.Commit for a client, and
// ListenerConfig.SessionConfig for the session it was asked about.
type RefusalError struct {
	Reason string
	Code   ApplicationErrorCode
}

func (r *RefusalError) Error() string {
	return fmt.Sprintf("zmux: refused (code %#x): %s", uint64(r.Code), r.Reason)
}

// hostRefusal is the close of a RefusalError in err, nil without one.
func hostRefusal(err error) *closeReason {
	if r, ok := errors.AsType[*RefusalError](err); ok {
		return &closeReason{app: true, code: uint64(r.Code), reason: r.Reason}
	}
	return nil
}

// closeReason is the CONNECTION_CLOSE of a refused carrier no session
// sends; nil is NO_ERROR.
type closeReason struct {
	reason string
	code   uint64
	app    bool
}
