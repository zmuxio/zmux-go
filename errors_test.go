package zmux

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"testing"

	"github.com/zmuxio/zmux-go/internal/core"
)

// TestErrorCodeRegistry checks that the exported error codes are the
// registry's.
func TestErrorCodeRegistry(t *testing.T) {
	transport := map[TransportErrorCode]string{
		TransportNoError: "NO_ERROR", TransportInternalError: "INTERNAL_ERROR", TransportConnectionRefused: "CONNECTION_REFUSED",
		TransportFlowControlError: "FLOW_CONTROL_ERROR", TransportStreamLimitError: "STREAM_LIMIT_ERROR",
		TransportStreamStateError: "STREAM_STATE_ERROR", TransportFinalSizeError: "FINAL_SIZE_ERROR",
		TransportFrameEncodingError: "FRAME_ENCODING_ERROR", TransportParameterError: "TRANSPORT_PARAMETER_ERROR",
		TransportProtocolViolation: "PROTOCOL_VIOLATION", TransportNoViablePath: "NO_VIABLE_PATH",
		TransportExcessiveLoad: "ZMUX_EXCESSIVE_LOAD", TransportRoleConflict: "ZMUX_ROLE_CONFLICT",
		TransportResumeTimeout: "ZMUX_RESUME_TIMEOUT", TransportResumeFailed: "ZMUX_RESUME_FAILED",
		TransportIdleTimeout: "ZMUX_IDLE_TIMEOUT",
	}
	for c, name := range transport {
		if got := c.String(); got != name {
			t.Errorf("%#x: String() = %s, want %s", uint64(c), got, name)
		}
	}
	app := map[StreamErrorCode]uint64{
		StreamNoError: 0, StreamCancelled: 0x5a4d0001, StreamRejected: 0x5a4d0002, StreamCarrierFailed: 0x5a4d0003, StreamPacketError: 0x5a4d0004,
	}
	for c, v := range app {
		if uint64(c) != v {
			t.Errorf("application code %#x, want %#x", uint64(c), v)
		}
	}
}

// TestSessionErrorSentinels checks that every end of a session, a
// handshake timeout included, matches net.ErrClosed and never
// os.ErrDeadlineExceeded, and each matches its own sentinel and only that
// one.
func TestSessionErrorSentinels(t *testing.T) {
	cause := errors.New("carrier reset")
	sentinels := []error{ErrIdleTimeout, ErrHandshakeTimeout, ErrEarlyDataRejected, ErrResumeTimeout, ErrPipesLost}
	for _, c := range []struct {
		err  error
		want error
	}{
		{&IdleTimeoutError{}, ErrIdleTimeout},
		{&HandshakeTimeoutError{}, ErrHandshakeTimeout},
		{&EarlyDataRejectedError{}, ErrEarlyDataRejected},
		{&ResumeTimeoutError{LastPipeErr: cause}, ErrResumeTimeout},
		{&PipesLostError{LastPipeErr: cause}, ErrPipesLost},
		{&ApplicationError{}, nil},
		{&TransportError{}, nil},
	} {
		err := fmt.Errorf("op: %w", c.err)
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("%T: errors.Is(net.ErrClosed) = false", c.err)
		}
		// A session's end is never a timeout of the operation that saw it.
		var te interface{ Timeout() bool }
		if errors.Is(err, os.ErrDeadlineExceeded) || errors.As(err, &te) {
			t.Errorf("%T matches os.ErrDeadlineExceeded or has Timeout()", c.err)
		}
		for _, s := range sentinels {
			if got := errors.Is(err, s); got != errors.Is(c.want, s) {
				t.Errorf("errors.Is(%T, %v) = %v", c.err, s, got)
			}
		}
	}
	if !errors.Is(&ResumeTimeoutError{LastPipeErr: cause}, cause) || !errors.Is(&PipesLostError{LastPipeErr: cause}, cause) {
		t.Error("a pipe-loss end does not unwrap to its cause")
	}
	// A timeout of the last pipe is not reachable through the session's end.
	for _, last := range []error{os.ErrDeadlineExceeded, context.DeadlineExceeded,
		fmt.Errorf("read: %w", &net.OpError{Op: "read", Err: os.ErrDeadlineExceeded}),
		errors.Join(cause, os.ErrDeadlineExceeded)} {
		for _, end := range []error{&ResumeTimeoutError{LastPipeErr: last}, &PipesLostError{LastPipeErr: last}} {
			err := fmt.Errorf("op: %w", end)
			var te interface{ Timeout() bool }
			if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) || errors.As(err, &te) {
				t.Errorf("%T over %v reads as a timeout", end, last)
			}
			if !errors.Is(err, net.ErrClosed) {
				t.Errorf("%T over %v: errors.Is(net.ErrClosed) = false", end, last)
			}
		}
	}
	if !IsRetryable(fmt.Errorf("x: %w", &EarlyDataRejectedError{})) {
		t.Error("a rejected early-data session is not retryable")
	}
}

// ErrPipeNotHeld is the engine's sentinel, passed through apiErr, and
// distinct from ErrPipeGone.
func TestPipeNotHeldSentinel(t *testing.T) {
	err := apiErr(core.ErrPipeNotHeld)
	if !errors.Is(err, ErrPipeNotHeld) || errors.Is(err, ErrPipeGone) || errors.Is(ErrPipeGone, ErrPipeNotHeld) {
		t.Fatalf("ErrPipeNotHeld maps to %v", err)
	}
}

func TestErrorDataMapping(t *testing.T) {
	for _, tc := range []struct {
		kind core.StreamErrKind
		want StreamErrorKind
	}{
		{core.StreamReset, StreamErrorReset},
		{core.StreamStopped, StreamErrorStopped},
	} {
		err := apiErr(&core.StreamError{Kind: tc.kind, StreamID: 7, Code: 42, Remote: true, Reliable: 9})
		var se *StreamError
		if !errors.As(err, &se) || se.Kind != tc.want || se.StreamID != 7 || se.ErrorCode != 42 || !se.Remote || se.ReliableSize != 9 {
			t.Errorf("stream error %#v", err)
		}
	}
	cause := &net.OpError{Op: "join", Err: ErrJoinRefused}
	checkCause := func(err error) {
		t.Helper()
		if !errors.Is(err, cause) || !errors.Is(err, ErrJoinRefused) {
			t.Errorf("lost concrete pipe cause: %v", err)
		}
	}
	resume, ok := errors.AsType[*ResumeTimeoutError](apiErr(&core.SessionError{Kind: core.CloseResumeTimeout, Cause: cause}))
	if !ok {
		t.Fatal("missing ResumeTimeoutError")
	}
	checkCause(resume.LastPipeErr)
	checkCause(resume.Unwrap())
	lost, ok := errors.AsType[*PipesLostError](apiErr(&core.SessionError{Kind: core.ClosePipesLost, Cause: cause}))
	if !ok {
		t.Fatal("missing PipesLostError")
	}
	checkCause(lost.LastPipeErr)
	checkCause(lost.Unwrap())
}
