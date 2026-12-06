package carrierio

import "context"

// The contract between the listener and a carrier layer (seal) beyond the
// public PipeWrapper: the commit point and the refusal of a session whose
// parameters the layer already carried (Gate.Commit).

type commitKey struct{}

// WithCommitPoint returns ctx carrying arm. A layer calls CommitPoint
// right before its last failable step (seal's Gate.Commit): from then on
// the caller's deadline no longer interrupts or refuses the carrier, and
// is seen only through ctx itself. arm reports false when the interruption
// already ran.
func WithCommitPoint(ctx context.Context, arm func() bool) context.Context {
	return context.WithValue(ctx, commitKey{}, arm)
}

// CommitPoint passes the commit point of ctx: true when the carrier is
// still the layer's to accept (also when the caller set no commit point).
func CommitPoint(ctx context.Context) bool {
	arm, _ := ctx.Value(commitKey{}).(func() bool)
	return arm == nil || arm()
}

// UnstartedCloseError is a layer's refusal of a session whose first bytes it
// already carried: Carrier (a zmux.PipeIO) is the completed carrier, on
// which the session core writes the unstarted session's CONNECTION_CLOSE
// (an application close of Code and Reason when App, else
// CONNECTION_REFUSED). Err is the refusal.
type UnstartedCloseError struct {
	Carrier any
	Err     error
	Reason  string
	Code    uint64
	App     bool
}

func (u *UnstartedCloseError) Error() string { return u.Err.Error() }

// Unwrap returns Err.
func (u *UnstartedCloseError) Unwrap() error { return u.Err }
