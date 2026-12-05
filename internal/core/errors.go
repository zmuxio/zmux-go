package core

import (
	"errors"
	"fmt"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// CloseKind is the kind of a session termination.
type CloseKind uint8

const (
	CloseApplication CloseKind = iota + 1
	CloseTransport
	CloseIdle
	CloseHandshakeTimeout
	CloseEarlyRejected
	CloseResumeTimeout
	ClosePipesLost
	CloseHandshakeFailed
)

// SessionError is the terminal error of a session.
type SessionError struct {
	Cause     error // last pipe error for PipesLost/ResumeTimeout
	Reason    string
	Details   string
	Code      uint64
	FrameType uint64
	Kind      CloseKind
	Remote    bool
}

func (e *SessionError) Error() string {
	from := "local"
	if e.Remote {
		from = "remote"
	}
	switch e.Kind {
	case CloseApplication:
		return fmt.Sprintf("zmux: application close (%s) code %#x: %s", from, e.Code, e.Reason)
	case CloseTransport:
		s := fmt.Sprintf("zmux: transport close (%s) %s", from, wire.TransportErrorName(e.Code))
		if e.Reason != "" {
			s += ": " + e.Reason
		}
		return s
	case CloseIdle:
		return "zmux: idle timeout (" + from + ")"
	case CloseHandshakeTimeout:
		return "zmux: handshake timeout"
	case CloseHandshakeFailed:
		return "zmux: carrier handshake failed"
	case CloseEarlyRejected:
		return "zmux: early data rejected"
	case CloseResumeTimeout:
		return "zmux: resume timeout"
	case ClosePipesLost:
		if e.Cause != nil {
			return "zmux: pipes lost: " + e.Cause.Error()
		}
		return "zmux: pipes lost"
	}
	return "zmux: session closed"
}

func (e *SessionError) Unwrap() error { return e.Cause }

// StreamErrKind classifies stream-level outcomes.
type StreamErrKind uint8

const (
	StreamReset StreamErrKind = iota + 1
	StreamStopped
	StreamClosedLocally
	StreamRejected
	StreamGoingAway
	StreamPreambleTooLarge // Code is the largest preamble the peer accepts
	StreamMemoryBudget
)

// StreamError is a stream-level outcome.
type StreamError struct {
	StreamID uint64
	Code     uint64
	Reliable uint64
	Kind     StreamErrKind
	Remote   bool
}

func (e *StreamError) Error() string {
	switch e.Kind {
	case StreamReset:
		return fmt.Sprintf("zmux: stream %d reset with code %#x", e.StreamID, e.Code)
	case StreamStopped:
		return fmt.Sprintf("zmux: stream %d stopped with code %#x", e.StreamID, e.Code)
	case StreamRejected:
		return fmt.Sprintf("zmux: stream %d rejected", e.StreamID)
	case StreamGoingAway:
		return "zmux: going away"
	case StreamPreambleTooLarge:
		return fmt.Sprintf("zmux: preamble too large (max %d)", e.Code)
	case StreamMemoryBudget:
		return ErrMemoryBudget.Error()
	case StreamClosedLocally:
	}
	return fmt.Sprintf("zmux: stream %d closed locally", e.StreamID)
}

// A local abort preserves its public diagnostic and also matches a gone pipe.
type pipeAbortedError struct{}

func (pipeAbortedError) Error() string { return "zmux: pipe aborted locally" }
func (pipeAbortedError) Unwrap() error { return ErrPipeGone }

// API errors that do not end anything.
var (
	ErrStreamLimit              = errors.New("zmux: stream limit reached")
	ErrNotNegotiated            = errors.New("zmux: feature not negotiated")
	ErrNotEstablished           = errors.New("zmux: session not established")
	ErrTooLate                  = errors.New("zmux: setting must precede the first frame")
	ErrInvalid                  = errors.New("zmux: invalid argument")
	ErrPolicyConflict           = errors.New("zmux: stale session policy")
	ErrJoinAuthorizationChanged = errors.New("zmux: join authorization_changed")
	ErrNoDirectionCoverage      = errors.New("zmux: planned drain would leave a direction uncovered")
	// ErrGroupNotUsable is a local join's Group outside the session's usable Groups.
	ErrGroupNotUsable = errors.New("zmux: Group not usable in the session")
	// ErrJoinRefused identifies an authenticated refusal by the peer.
	ErrJoinRefused = errors.New("zmux: join refused")

	// ErrJoinTimeout identifies expiry of a local join deadline.
	ErrJoinTimeout = errors.New("zmux: join timeout")
	// ErrJoinPending reports a session without join keys yet.
	ErrJoinPending = errors.New("zmux: join pending")
	// ErrJoinSecretSet reports that the deferred PSK was already supplied.
	ErrJoinSecretSet = errors.New("zmux: join secret already set")
	ErrPipeGone      = errors.New("zmux: pipe gone")
	// ErrPipeNotHeld reports a wait for a local hold that is not in force,
	// or that was released while waiting.
	ErrPipeNotHeld = errors.New("zmux: pipe not held")
	// ErrPipeAborted is the cause of a pipe this endpoint removed abruptly
	// (RemovePipe, not graceful), also one it removed to make room.
	ErrPipeAborted error = pipeAbortedError{}
)

// DatagramTooLargeError reports the largest payload the peer accepts.
type DatagramTooLargeError struct{ Max int }

func (e *DatagramTooLargeError) Error() string {
	return fmt.Sprintf("zmux: datagram too large (max %d)", e.Max)
}
