package zmux

import (
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// ApplicationErrorCode is an application error code (62 bits).
type ApplicationErrorCode uint64

// StreamErrorCode is an application error code of a stream.
type StreamErrorCode uint64

// CancelCause returns an error carrying code, for context.WithCancelCause:
// helpers.Splice and helpers.SplicePackets end both streams of both directions with the code
// of a cancellation cause (a *StreamError's ErrorCode, wrapped or not).
func CancelCause(code StreamErrorCode) error { return &StreamError{ErrorCode: code} }

// TransportErrorCode is a transport error code.
type TransportErrorCode uint64

// Application error-code conventions.
const (
	StreamNoError       StreamErrorCode = 0
	StreamCancelled     StreamErrorCode = 0x5a4d0001
	StreamRejected      StreamErrorCode = 0x5a4d0002
	StreamCarrierFailed StreamErrorCode = 0x5a4d0003
	StreamPacketError                   = StreamErrorCode(wire.CodePacketError)
)

// Transport error codes.
const (
	TransportNoError            TransportErrorCode = 0x00
	TransportInternalError      TransportErrorCode = 0x01
	TransportConnectionRefused  TransportErrorCode = 0x02
	TransportFlowControlError   TransportErrorCode = 0x03
	TransportStreamLimitError   TransportErrorCode = 0x04
	TransportStreamStateError   TransportErrorCode = 0x05
	TransportFinalSizeError     TransportErrorCode = 0x06
	TransportFrameEncodingError TransportErrorCode = 0x07
	TransportParameterError     TransportErrorCode = 0x08
	TransportProtocolViolation  TransportErrorCode = 0x0a
	TransportNoViablePath       TransportErrorCode = 0x10
	TransportExcessiveLoad      TransportErrorCode = 0x25ff75ef
	TransportRoleConflict       TransportErrorCode = 0x277db2c3
	TransportResumeTimeout      TransportErrorCode = 0x0eb87167
	TransportResumeFailed       TransportErrorCode = 0x0f05f74e
	TransportIdleTimeout        TransportErrorCode = 0x2736d55c
)

func (c TransportErrorCode) String() string { return wire.TransportErrorName(uint64(c)) }

// ApplicationError is a session closed by an application (CONNECTION_CLOSE
// 0x1d).
type ApplicationError struct {
	ErrorMessage string
	ErrorCode    ApplicationErrorCode
	Remote       bool
}

// Error describes the close.
func (e *ApplicationError) Error() string {
	return fmt.Sprintf("zmux: application error %#x (%s): %s", uint64(e.ErrorCode), remoteStr(e.Remote), e.ErrorMessage)
}

// Is makes every session termination match net.ErrClosed.
func (e *ApplicationError) Is(t error) bool { return t == net.ErrClosed }

// TransportError is a session closed for a protocol error (0x1c).
type TransportError struct {
	ErrorMessage string
	// Details are the key=value pairs of the diagnostic line.
	Details   string
	ErrorCode TransportErrorCode
	FrameType uint64
	Remote    bool
}

// Error describes the close.
func (e *TransportError) Error() string {
	s := fmt.Sprintf("zmux: transport error %v (%s)", e.ErrorCode, remoteStr(e.Remote))
	if e.ErrorMessage != "" {
		s += ": " + e.ErrorMessage
	}
	return s
}

// Is makes every session termination match net.ErrClosed, and
// ZMUX_RESUME_FAILED match ErrResumeFailed.
func (e *TransportError) Is(t error) bool {
	return t == net.ErrClosed || t == ErrResumeFailed && e.ErrorCode == TransportResumeFailed || t == ErrConnectionRefused && e.ErrorCode == TransportConnectionRefused
}

// IdleTimeoutError reports the idle timeout; Remote when the peer's timer
// expired. It matches ErrIdleTimeout and net.ErrClosed: the session ended,
// which is not a timeout of the operation that observed it.
type IdleTimeoutError struct{ Remote bool }

// Error describes the timeout.
func (e *IdleTimeoutError) Error() string { return "zmux: idle timeout (" + remoteStr(e.Remote) + ")" }

// Is matches ErrIdleTimeout and net.ErrClosed.
func (e *IdleTimeoutError) Is(t error) bool {
	return t == ErrIdleTimeout || t == net.ErrClosed
}

// HandshakeTimeoutError reports an incomplete parameter exchange at
// Config.Timeouts.HandshakeTimeout, or ListenerConfig.Limits.HandshakeTimeout inbound. It matches ErrHandshakeTimeout and net.ErrClosed.
type HandshakeTimeoutError struct{}

// Error describes the timeout.
func (e *HandshakeTimeoutError) Error() string { return "zmux: handshake timeout" }

// Is matches ErrHandshakeTimeout and net.ErrClosed.
func (e *HandshakeTimeoutError) Is(t error) bool {
	return t == ErrHandshakeTimeout || t == net.ErrClosed
}

// HandshakeFailedError reports that the bootstrap carrier's own handshake
// (TLS, QUIC, a secure carrier Establish) failed before it completed: no
// session existed and nothing was sent in reply to the peer's early bytes.
// It matches ErrHandshakeFailed and net.ErrClosed.
type HandshakeFailedError struct {
	// Cause retains the carrier error, including a timeout when available.
	Cause error
}

// Unwrap exposes the cause unless doing so would classify session end as a timeout.
func (e *HandshakeFailedError) Unwrap() error { return unlessTimeout(e.Cause) }

// Error describes the failure.
func (e *HandshakeFailedError) Error() string { return "zmux: carrier handshake failed" }

// Is matches ErrHandshakeFailed and net.ErrClosed.
func (e *HandshakeFailedError) Is(t error) bool {
	return t == ErrHandshakeFailed || t == net.ErrClosed
}

// ResumeTimeoutError reports that a suspended session found no pipe within
// the resume grace period. It matches ErrResumeTimeout and net.ErrClosed
// and unwraps to the error of the last pipe lost, if any, unless that error
// is a timeout: the end of a session never matches a timeout.
type ResumeTimeoutError struct{ LastPipeErr error }

// Error describes the timeout.
func (e *ResumeTimeoutError) Error() string { return "zmux: resume timeout" }

// Unwrap returns LastPipeErr, or nil when it is a timeout.
func (e *ResumeTimeoutError) Unwrap() error { return unlessTimeout(e.LastPipeErr) }

// Is matches ErrResumeTimeout and net.ErrClosed.
func (e *ResumeTimeoutError) Is(t error) bool { return t == ErrResumeTimeout || t == net.ErrClosed }

// PipesLostError reports that the carrier failed or every pipe of a
// direction was lost without resume. It matches ErrPipesLost and
// net.ErrClosed and unwraps to the error of the last pipe lost, if any,
// unless that error is a timeout: the end of a session never matches a
// timeout.
type PipesLostError struct{ LastPipeErr error }

// Error describes the loss.
func (e *PipesLostError) Error() string {
	if e.LastPipeErr != nil {
		return "zmux: pipes lost: " + e.LastPipeErr.Error()
	}
	return "zmux: pipes lost"
}

// Unwrap returns LastPipeErr, or nil when it is a timeout.
func (e *PipesLostError) Unwrap() error { return unlessTimeout(e.LastPipeErr) }

// unlessTimeout returns err, or nil when anything in its chain is a
// timeout (an error whose Timeout method reports true, as
// os.ErrDeadlineExceeded and context.DeadlineExceeded do): a session's
// end wrapping it would otherwise read as a deadline to retry after.
func unlessTimeout(err error) error {
	if isTimeout(err) {
		return nil
	}
	return err
}

func isTimeout(err error) bool {
	for err != nil {
		if t, ok := err.(interface{ Timeout() bool }); ok && t.Timeout() {
			return true
		}
		if u, ok := err.(interface{ Unwrap() error }); ok {
			err = u.Unwrap()
			continue
		}
		if u, ok := err.(interface{ Unwrap() []error }); ok {
			return slices.ContainsFunc(u.Unwrap(), isTimeout)
		}
		return false
	}
	return false
}

// Is matches ErrPipesLost and net.ErrClosed.
func (e *PipesLostError) Is(t error) bool { return t == ErrPipesLost || t == net.ErrClosed }

// StreamErrorKind identifies the peer frame that ended a stream direction.
type StreamErrorKind uint8

const (
	// StreamErrorReset is a RESET_STREAM or RESET_STREAM_AT on reads.
	StreamErrorReset StreamErrorKind = iota + 1
	// StreamErrorStopped is a STOP_SENDING on writes.
	StreamErrorStopped
)

// StreamError is a stream ended by the peer: a reset on reads, a
// STOP_SENDING on writes.
type StreamError struct {
	StreamID  StreamID
	ErrorCode StreamErrorCode
	// ReliableSize is the RESET_STREAM_AT Reliable Size of a reset.
	ReliableSize uint64
	Kind         StreamErrorKind
	Remote       bool
}

// Error describes the reset or STOP_SENDING.
func (e *StreamError) Error() string {
	return fmt.Sprintf("zmux: stream %d canceled with error code %#x (%s)", e.StreamID, uint64(e.ErrorCode), remoteStr(e.Remote))
}

// Is matches ErrRejected for a peer's ZMUX_REJECTED: the peer did not
// process the stream, which can be retried (IsRetryable).
func (e *StreamError) Is(t error) bool {
	return t == ErrRejected && e.Remote && e.ErrorCode == StreamRejected
}

// DatagramTooLargeError reports the largest payload the peer accepts.
type DatagramTooLargeError struct{ MaxDatagramPayloadSize int64 }

// Error describes the limit.
func (e *DatagramTooLargeError) Error() string {
	return fmt.Sprintf("zmux: datagram too large (max %d)", e.MaxDatagramPayloadSize)
}

// PreambleTooLargeError reports a stream preamble (OPEN_INFO, application
// TLVs and the rest) above the largest the peer accepts, Max bytes encoded:
// the peer's limit once known or assumed for early data, else the 1024-byte
// floor every endpoint accepts. The setter that would exceed it returns it
// and leaves the preamble as it was; a stream whose limit shrank before it
// was announced fails with it locally, and nothing of it is sent. It is an
// argument error: it matches ErrInvalidConfig.
type PreambleTooLargeError struct{ Max int64 }

// Is matches ErrInvalidConfig.
func (e *PreambleTooLargeError) Is(target error) bool { return target == ErrInvalidConfig }

// Error describes the limit.
func (e *PreambleTooLargeError) Error() string {
	return fmt.Sprintf("zmux: preamble too large (max %d)", e.Max)
}

// StreamLimitReachedError reports that no stream credit is available now
// (TryOpenBi); OpenBi waits for credit instead.
type StreamLimitReachedError struct{}

// Error describes the condition.
func (e *StreamLimitReachedError) Error() string { return "zmux: too many open streams" }

// Temporary reports that credit may arrive later.
func (e *StreamLimitReachedError) Temporary() bool { return true }

// Sentinel errors of session ends. Each session-end type matches its
// sentinel with errors.Is, so errors.Is(err, ErrIdleTimeout) works on any
// error of the session or of a call that failed because the session ended.
var (
	// ErrHandshakeTimeout reports that the parameter exchange did not
	// complete in time (*HandshakeTimeoutError).
	ErrHandshakeTimeout = errors.New("zmux: handshake timeout")
	// ErrHandshakeFailed reports that the bootstrap carrier's handshake
	// failed before completion (*HandshakeFailedError).
	ErrHandshakeFailed = errors.New("zmux: carrier handshake failed")
	// ErrIdleTimeout reports that the idle timeout closed the session
	// (*IdleTimeoutError).
	ErrIdleTimeout = errors.New("zmux: idle timeout")
	// ErrResumeTimeout reports that a suspended session was not resumed in time
	// (*ResumeTimeoutError).
	ErrResumeTimeout = errors.New("zmux: resume timeout")
	// ErrResumeFailed reports that a session closed with ZMUX_RESUME_FAILED
	// (*TransportError).
	ErrResumeFailed = errors.New("zmux: resume failed")
	// ErrPipesLost reports that the session lost its pipes and could not resume
	// (*PipesLostError).
	ErrPipesLost = errors.New("zmux: pipes lost")
)

// localClosedError is a sentinel for an operation on an object this endpoint
// closed; it matches net.ErrClosed.
type localClosedError struct{ msg string }

func (e *localClosedError) Error() string { return e.msg }

// Is matches net.ErrClosed.
func (e *localClosedError) Is(t error) bool { return t == net.ErrClosed }

// ErrWouldBlock is returned by TryRead when nothing is readable yet and the
// receiving part has neither ended nor failed. Its WouldBlock method
// reports true, so code that tests for that method (errors.As) recognises
// it without importing this package.
var ErrWouldBlock error = wouldBlockError{}

type wouldBlockError struct{}

func (wouldBlockError) Error() string    { return "zmux: read would block" }
func (wouldBlockError) WouldBlock() bool { return true }

// ErrReceiveLoanLimit reports that retaining the next receive backing would
// exceed the session's chunk budget. A normal Read can still consume the data.
var ErrReceiveLoanLimit = core.ErrReceiveLoanLimit

// ErrMemoryBudget reports that the physical memory budget cannot admit work.
var ErrMemoryBudget = core.ErrMemoryBudget

// Errors of individual calls.
var (
	// ErrStreamClosed is returned for operations on a direction the
	// application closed itself.
	// It matches net.ErrClosed.
	ErrStreamClosed error = &localClosedError{"zmux: stream closed"}
	// ErrNotNegotiated is returned for features the session does not use.
	ErrNotNegotiated = errors.New("zmux: feature not negotiated")
	// ErrNotEstablished is returned for calls that need the peer's
	// parameters before they arrived.
	ErrNotEstablished = errors.New("zmux: session not established")
	// ErrRejected reports a stream the peer did not process (ZMUX_REJECTED
	// or at or above a GOAWAY watermark); it is retryable.
	ErrRejected = errors.New("zmux: stream rejected")
	// ErrGoingAway reports an open after local shutdown or the peer's GOAWAY; it is retryable.
	ErrGoingAway = errors.New("zmux: going away")
	// ErrTooLate is returned for settings that must precede the first frame.
	ErrTooLate = errors.New("zmux: too late: the stream's first frame was sent")
	// ErrInvalidConfig wraps configuration errors.
	ErrInvalidConfig = errors.New("zmux: invalid configuration")
	// ErrSetupDone is returned by a SetupControl, or a ParameterOffer of
	// it, used after its WrapPipe call returned.
	ErrSetupDone = errors.New("zmux: carrier setup already returned")

	// ErrHandlerRegistered means a callback owns this accept direction or event queue.
	ErrHandlerRegistered = errors.New("zmux: handler already registered")
	// ErrMessageTooLarge is returned by MessageReader.ReadMessage for a
	// message above its limit.
	ErrMessageTooLarge = errors.New("zmux: message too large")
	// ErrJoinPending is returned by joins of a session without join keys yet: a
	// deferred PSK not supplied (Conn.Security().SetJoinSecret), or an Unmanaged first pipe not
	// declared (Conn.Security().DeclareEndToEnd). The error returned wraps it and says
	// which of the two, or both, is missing.
	ErrJoinPending = errors.New("zmux: join pending")
	// ErrConnectionRefused matches a CONNECTION_REFUSED transport close.
	ErrConnectionRefused = errors.New("zmux: connection refused")
	// ErrJoinTimeout identifies a join that exceeded Config.Timeouts.JoinTimeout.
	ErrJoinTimeout = core.ErrJoinTimeout
	// ErrJoinEvicted identifies an authorized join displaced before confirmation.
	ErrJoinEvicted = errors.New("zmux: unconfirmed join evicted")
	// ErrJoinAuthorizationChanged is recorded when an authenticated Join
	// reaches Claim or confirmation under a different authorization generation.
	ErrJoinAuthorizationChanged = core.ErrJoinAuthorizationChanged
	// ErrSessionPolicyConflict reports a stale policy revision or generation.
	ErrSessionPolicyConflict = core.ErrPolicyConflict
	// ErrClockDomainMismatch reports an attempted bind across distinct domains.
	ErrClockDomainMismatch = errors.New("zmux: clock domain mismatch")
	// ErrCarrierCapacity reports exhaustion of the local carrier resource limit.
	ErrCarrierCapacity = errors.New("zmux: local carrier capacity exhausted")
	// ErrNoDirectionCoverage means a planned drain would leave either
	// direction without a confirmed attachment.
	ErrNoDirectionCoverage = core.ErrNoDirectionCoverage

	// ErrTopologyExcluded reports a carrier direction excluded by host topology.
	ErrTopologyExcluded = errors.New("zmux: carrier direction temporarily excluded")
	// ErrJoinRefused is returned by AddPipe when the peer's Reply refused the join.
	ErrJoinRefused = core.ErrJoinRefused
	// ErrCarrierIO reports a carrier acquisition, accept or presentation I/O
	// failure. The original network error is available through errors.As.
	ErrCarrierIO = errors.New("zmux: carrier I/O failed")
	// ErrCarrierRefused matches an error by which the server or an
	// intermediary refused a carrier, such as an HTTP status other than 2xx
	// or a redirect not followed; a carrier choice counts the try as refused.
	ErrCarrierRefused = errors.New("zmux: carrier refused")
	// ErrJoinSecretSet is returned by a second Conn.Security().SetJoinSecret.
	ErrJoinSecretSet = errors.New("zmux: join secret already set")
	// ErrNoExporter is returned by Conn.Security().ExportKeyingMaterial when the
	// bootstrap carrier has no keying material exporter.
	ErrNoExporter = errors.New("zmux: the carrier has no keying material exporter")
	// ErrPipeGone is returned by Pipe methods once the session no longer
	// knows the attachment.
	ErrPipeGone = core.ErrPipeGone
	// ErrPipeNotHeld is returned by Pipe.WaitHeld when this endpoint does
	// not hold the pipe, or released its hold while waiting.
	ErrPipeNotHeld = core.ErrPipeNotHeld
	// ErrPipeDirection means the attachment has no send direction.
	ErrPipeDirection = core.ErrPipeDirection
	// ErrPipeAborted is what Pipe.Wait returns for a pipe this endpoint
	// removed abruptly with Pipe.Abort or to make room for another.
	// It also matches ErrPipeGone through errors.Is.
	ErrPipeAborted = core.ErrPipeAborted
	// ErrDuplicateUndecided is returned by ResolveDuplicate when the two
	// sessions have the same dialer or no input of the duplicate-session
	// rule decides between them. It is an argument error: it matches
	// ErrInvalidConfig, and the caller can supply the identities that
	// decide (DuplicateOptions).
	ErrDuplicateUndecided = fmt.Errorf("%w: the duplicate-session rule has no input that decides", ErrInvalidConfig)
)

// IsRetryable reports whether err says that the peer did not process the
// stream, so it can be sent again: ErrRejected and ErrGoingAway (retry on
// this or another session).
func IsRetryable(err error) bool {
	return errors.Is(err, ErrRejected) || errors.Is(err, ErrGoingAway)
}

func remoteStr(r bool) string {
	if r {
		return "remote"
	}
	return "local"
}

// sessionErr converts the core's terminal error.
func sessionErr(e *core.SessionError) error {
	if e == nil {
		return nil
	}
	switch e.Kind {
	case core.CloseApplication:
		return &ApplicationError{Remote: e.Remote, ErrorCode: ApplicationErrorCode(e.Code), ErrorMessage: e.Reason}
	case core.CloseTransport:
		return &TransportError{Remote: e.Remote, ErrorCode: TransportErrorCode(e.Code), FrameType: e.FrameType,
			ErrorMessage: e.Reason, Details: e.Details}
	case core.CloseIdle:
		return &IdleTimeoutError{Remote: e.Remote}
	case core.CloseHandshakeTimeout:
		return &HandshakeTimeoutError{}
	case core.CloseHandshakeFailed:
		return &HandshakeFailedError{Cause: e.Cause}
	case core.CloseResumeTimeout:
		return &ResumeTimeoutError{LastPipeErr: e.Cause}
	case core.ClosePipesLost:
		return &PipesLostError{LastPipeErr: e.Cause}
	}
	return &TransportError{ErrorCode: TransportInternalError, ErrorMessage: e.Error()}
}

// apiErr converts an error returned by the core to the public form.
func apiErr(err error) error {
	if err == nil {
		return nil
	}
	if se, ok := errors.AsType[*core.SessionError](err); ok {
		return sessionErr(se)
	}
	if st, ok := errors.AsType[*core.StreamError](err); ok {
		switch st.Kind {
		case core.StreamReset, core.StreamStopped:
			kind := StreamErrorReset
			if st.Kind == core.StreamStopped {
				kind = StreamErrorStopped
			}
			return &StreamError{Kind: kind, StreamID: StreamID(st.StreamID), ErrorCode: StreamErrorCode(st.Code), Remote: st.Remote,
				ReliableSize: st.Reliable}
		case core.StreamRejected:
			return fmt.Errorf("stream %d: %w", st.StreamID, ErrRejected)
		case core.StreamGoingAway:
			return ErrGoingAway
		case core.StreamPreambleTooLarge:
			return &PreambleTooLargeError{Max: int64(st.Code)}
		case core.StreamMemoryBudget:
			return ErrMemoryBudget
		case core.StreamClosedLocally:
		}
		return ErrStreamClosed
	}
	if drop, ok := errors.AsType[core.DatagramDroppedError](err); ok {
		return DatagramDroppedError{Reason: DatagramDropReason(drop.Reason)}
	}
	if tl, ok := errors.AsType[*core.DatagramTooLargeError](err); ok {
		return &DatagramTooLargeError{MaxDatagramPayloadSize: int64(tl.Max)}
	}
	switch {
	case errors.Is(err, core.ErrNotNegotiated):
		return ErrNotNegotiated
	case errors.Is(err, core.ErrNotEstablished):
		return ErrNotEstablished
	case errors.Is(err, core.ErrJoinPending):
		var jp *core.JoinPendingError
		if errors.As(err, &jp) && (jp.Declare || jp.Secret) {
			return fmt.Errorf("%w%s", ErrJoinPending, strings.TrimPrefix(jp.Error(), "zmux: join pending"))
		}
		return ErrJoinPending
	case errors.Is(err, core.ErrJoinSecretSet):
		return ErrJoinSecretSet
	case errors.Is(err, core.ErrStreamLimit):
		return &StreamLimitReachedError{}
	case errors.Is(err, core.ErrTooLate):
		return ErrTooLate
	case errors.Is(err, core.ErrGroupNotUsable), errors.Is(err, core.ErrInvalid):
		return fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	return err
}

// ErrDrainIncomplete reports that a close ended before the streams'
// output had been handed to the carriers. DrainError has the amount.
var ErrDrainIncomplete = errors.New("zmux: incomplete session drain")

// DrainError is the error of a Close, CloseWithError or Shutdown that left
// output behind. It matches ErrDrainIncomplete.
type DrainError struct {
	// UnsentBytes is the stream data the application wrote and no carrier
	// took. It is 0 when only the end of a stream was not sent, a stream was
	// left open, or a carrier failed while taking data.
	UnsentBytes uint64
}

func (e *DrainError) Error() string {
	return fmt.Sprintf("%v: %d bytes of stream data were not sent", ErrDrainIncomplete, e.UnsentBytes)
}

// Unwrap returns ErrDrainIncomplete.
func (e *DrainError) Unwrap() error { return ErrDrainIncomplete }

// DrainOutcome describes local handoff, independent of peer consumption.
type DrainOutcome core.DrainOutcome

const (
	// DrainPending becomes final when the session ends.
	DrainPending = DrainOutcome(core.DrainPending)
	// DrainHandedOff confirms local handoff of reliable output and finishes.
	DrainHandedOff = DrainOutcome(core.DrainHandedOff)
	// DrainIncomplete indicates an abandoned stream or unsent output.
	DrainIncomplete = DrainOutcome(core.DrainIncomplete)
	// DrainUnknown means the carrier handoff could not be confirmed.
	DrainUnknown = DrainOutcome(core.DrainUnknown)
)
