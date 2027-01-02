package zmux

import (
	"context"
	"errors"
	"fmt"
	"net"

	"github.com/zmuxio/zmux-go/internal/core"
)

// BlockReason is the closed set of controller blocking reasons. Its
// String values are the stable names shared by every binding.
// ControllerSnapshot.Block keeps the detailed error.
type BlockReason uint8

// Controller blocking reasons. BlockNone means nothing blocks the binding.
const (
	BlockNone BlockReason = iota
	BlockCapacity
	BlockExecution
	BlockCleanup
	BlockQueueFull
	BlockNoJoinCapacity
	BlockUnauthorized
	BlockNoEligibleCandidate // no candidate of the target can be used
	BlockCandidateAvoided
	BlockRecoveryWait   // the last attempts failed; the next one is spaced from them
	BlockCooling        // the candidates failed lately and rest
	BlockPeerRetry      // the peer asked to be tried later
	BlockRefusalBackoff // the peer refused lately
	BlockDialAfter      // the application set a later time (SetDialAfter)
	BlockInFlight       // an attempt for the same candidate key is running
	BlockConfirmation
	BlockStability
	BlockCoverage
	BlockEpoch
	BlockStaleTarget
	BlockStaleDecision
	BlockDeadline
	BlockOwnerClosed
)

var controllerReasonNames = [...]string{
	"", "blocked_capacity", "blocked_execution", "blocked_cleanup", "queue_full", "no_join_capacity",
	"unauthorized", "no_eligible_candidate", "candidate_avoided", "recovery_wait", "cooling", "peer_retry", "refusal_backoff", "dial_after", "in_flight",
	"confirmation", "stability", "coverage", "epoch", "stale_target", "stale_decision", "deadline", "owner_closed",
}

func (r BlockReason) String() string {
	if int(r) < len(controllerReasonNames) {
		return controllerReasonNames[r]
	}
	return fmt.Sprintf("BlockReason(%d)", uint8(r))
}

// errEpochPending is a replacement waiting for the session epoch.
var errEpochPending = fmt.Errorf("%w: epoch", ErrChangePending)

// controllerReason classifies a blocking error. Every error the controller
// reports maps to one reason; a failed attempt waits for its cooldown.
func controllerReason(err error) BlockReason {
	switch {
	case err == nil:
		return BlockNone
	case errors.Is(err, ErrStaleBinding), errors.Is(err, net.ErrClosed), errors.Is(err, context.Canceled),
		errors.Is(err, errControllerStaleStart):
		return BlockOwnerClosed
	case errors.Is(err, ErrTargetConflict), errors.Is(err, errRecoveryNoLongerNeeded):
		return BlockStaleTarget
	case errors.Is(err, ErrTopologyExcluded), errors.Is(err, ErrJoinAuthorizationChanged),
		errors.Is(err, ErrSessionPolicyConflict):
		return BlockUnauthorized
	case errors.Is(err, ErrCandidateAvoided):
		return BlockCandidateAvoided
	case errors.Is(err, ErrRecoveryWait):
		return BlockRecoveryWait
	case errors.Is(err, ErrPeerRetry):
		return BlockPeerRetry
	case errors.Is(err, ErrCarrierRefused):
		return BlockRefusalBackoff
	case errors.Is(err, ErrCarrierCooling), errors.Is(err, ErrCandidateDegraded):
		return BlockCooling
	case errors.Is(err, ErrControllerDialAfter):
		return BlockDialAfter
	case errors.Is(err, ErrCarrierInFlight):
		return BlockInFlight
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, ErrJoinTimeout):
		return BlockDeadline
	case errors.Is(err, ErrNoJoinCapacity):
		return BlockNoJoinCapacity
	case errors.Is(err, ErrControllerExecution):
		return BlockExecution
	case errors.Is(err, ErrControllerCleanup):
		return BlockCleanup
	case errors.Is(err, ErrControllerQueueFull):
		return BlockQueueFull
	case errors.Is(err, ErrCapacityBlocked), errors.Is(err, ErrCarrierCapacity), errors.Is(err, ErrAttemptIDExhausted):
		return BlockCapacity
	case errors.Is(err, ErrStaleDecision):
		return BlockStaleDecision
	case errors.Is(err, errEpochPending):
		return BlockEpoch
	case errors.Is(err, core.ErrChangeUnconfirmed):
		return BlockConfirmation
	case errors.Is(err, ErrChangePending):
		return BlockStability
	case errors.Is(err, ErrNoDirectionCoverage):
		return BlockCoverage
	case firedAttempt(err):
		return BlockCooling
	default:
		return BlockNoEligibleCandidate
	}
}
