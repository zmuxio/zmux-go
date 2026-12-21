// Package helpers relays streams and packets between sessions.
//
// Use Splice for bytes and stream datagrams. For reliable capsules, put
// both legs in packet mode before SplicePackets. Its default policy uses
// a capsule when a datagram will not fit the next hop. Once the source
// sends FIN, only datagrams that fit can pass in that direction.
//
// StartSplice and StartSplicePackets also allow live changes. Wait for the
// pause token before changing output at a boundary. Datagrams can expire
// while paused. Hooks for opposite directions may run concurrently and
// must not synchronously call back into the relay.
//
// Set a limiter's maximum burst high enough for one complete output group.
// A session datagram limiter and a splice limiter charge independently.
// Install a shared budget at just one layer to avoid charging twice.
package helpers

import (
	"strconv"

	"github.com/zmuxio/zmux-go/internal/enum"
)

// String returns the name of x, or SpliceAction(n) for a value without one.
func (x SpliceAction) String() string {
	switch x {
	case SpliceForward:
		return "forward"
	case SpliceDrop:
		return "drop"
	case SpliceResetByHook:
		return "reset_by_hook"
	}
	return "SpliceAction(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or SpliceMirrorPhase(n) for a value without one.
func (x SpliceMirrorPhase) String() string {
	switch x {
	case SpliceMirrorInput:
		return "input"
	case SpliceMirrorOutput:
		return "output"
	case SpliceMirrorDrop:
		return "drop"
	}
	if s := enum.Set(uint64(x), []string{0: "input", 1: "output", 2: "drop"}); s != "" {
		return s
	}
	return "SpliceMirrorPhase(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or SpliceOrigin(n) for a value without one.
func (x SpliceOrigin) String() string {
	switch x {
	case SpliceReceived:
		return "received"
	case SpliceInjected:
		return "injected"
	}
	return "SpliceOrigin(" + strconv.FormatUint(uint64(x), 10) + ")"
}

// String returns the name of x, or SpliceUnitKind(n) for a value without one.
func (x SpliceUnitKind) String() string {
	switch x {
	case SpliceStream:
		return "stream"
	case SpliceCapsule:
		return "capsule"
	case SpliceDatagram:
		return "datagram"
	}
	return "SpliceUnitKind(" + strconv.FormatUint(uint64(x), 10) + ")"
}
