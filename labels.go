package zmux

import (
	"context"
	"runtime/pprof"
	"strconv"
	"sync/atomic"

	"github.com/zmuxio/zmux-go/internal/core"
)

// Goroutine labels (runtime/pprof) on the goroutines zmux starts, for
// profiles, execution traces and tracebacks (which show labels by
// default): "zmux" is the task ("read", "write", "lane", ...), with
// "zmux.role", "zmux.session" (a process-local sequence number, from 1)
// and "zmux.pipe" where they apply. A label never holds a key, secret,
// handle or address: tracebacks may be shared.
//
// A goroutine that works for one call (a dial, the setup of a carrier, a
// carrier fed to a Listener, an admission decision, a first-record read)
// adds the zmux labels to the labels of that call's context, so the
// application's own labels reach it. A goroutine of a session or a pipe
// (read, write, lanes, hooks, redial, pool) outlives the call that started
// it and serves the whole session: it carries the zmux labels only, as do
// the goroutines of a Listener itself.
//
// internal/labels starts these goroutines, here and in the adapter
// modules (zmuxquic, zmuxh3), by the same rules.

// sessionSeq numbers the sessions of the process (SessionID).
var sessionSeq atomic.Uint64

// SessionID is a session's identity within the process: distinct for
// every session the process makes (a counter from 1, never reused), so
// that hooks shared by the sessions of one Config, such as a Tracer, tell
// them apart. It is the "zmux.session" goroutine label. It is not sent to
// the peer.
type SessionID uint64

// nextSessionID is the identity of a new session.
func nextSessionID() SessionID { return SessionID(sessionSeq.Add(1)) }

func labelRole(r core.Role) string {
	role := "auto"
	switch r {
	case core.RoleInitiator:
		role = "initiator"
	case core.RoleResponder:
		role = "responder"
	case core.RoleAuto:
		// Not resolved yet when the session starts: the label stays "auto".
	}
	return role
}

func sessionLabels(id SessionID, r core.Role) context.Context {
	return pprof.WithLabels(context.Background(), pprof.Labels("zmux.role", labelRole(r), "zmux.session", strconv.FormatUint(uint64(id), 10)))
}

func (c *Conn) sessionLabels() context.Context {
	return sessionLabels(c.id, c.s.Config().TransportRole)
}

// Build each long-lived goroutine's complete label set directly. Nested
// WithLabels contexts would retain the intermediate sets for its lifetime.
func (c *Conn) pipeTaskLabels(id uint64, task string) context.Context {
	return pprof.WithLabels(context.Background(), pprof.Labels("zmux", task,
		"zmux.role", labelRole(c.s.Config().TransportRole), "zmux.session", strconv.FormatUint(uint64(c.id), 10),
		"zmux.pipe", strconv.FormatUint(id, 10)))
}
