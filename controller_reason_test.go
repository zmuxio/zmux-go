package zmux

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// The blocking reasons are the closed set of stable names the controller
// contract lists, and every controller error maps into it.
func TestBlockReasonNames(t *testing.T) {
	want := []string{"blocked_capacity", "blocked_execution", "blocked_cleanup", "queue_full", "no_join_capacity",
		"unauthorized", "no_eligible_candidate", "candidate_avoided", "recovery_wait", "cooling", "peer_retry", "refusal_backoff", "dial_after", "in_flight",
		"confirmation", "stability", "coverage", "epoch", "stale_target", "stale_decision", "deadline", "owner_closed"}
	var got []string
	for r := BlockNone + 1; r <= BlockOwnerClosed; r++ {
		got = append(got, r.String())
	}
	if !slices.Equal(got, want) || BlockNone.String() != "" {
		t.Fatalf("names %q", got)
	}
	for _, tc := range []struct {
		err  error
		want BlockReason
	}{
		{nil, BlockNone},
		{ErrStaleBinding, BlockOwnerClosed},
		{net.ErrClosed, BlockOwnerClosed},
		{ErrTargetConflict, BlockStaleTarget},
		{ErrTopologyExcluded, BlockUnauthorized},
		{ErrCandidateAvoided, BlockCandidateAvoided},
		{ErrRecoveryWait, BlockRecoveryWait},
		{ErrCarrierCooling, BlockCooling},
		{ErrPeerRetry, BlockPeerRetry},
		{ErrCandidateDegraded, BlockCooling},
		{errRefusalCooling, BlockRefusalBackoff},
		{controllerAttemptError{error: ErrCarrierRefused}, BlockRefusalBackoff},
		{controllerAttemptError{error: errors.New("dial failed")}, BlockCooling},
		{ErrControllerDialAfter, BlockDialAfter},
		{ErrCarrierInFlight, BlockInFlight},
		{context.DeadlineExceeded, BlockDeadline},
		{ErrNoJoinCapacity, BlockNoJoinCapacity},
		{ErrControllerExecution, BlockExecution},
		{ErrControllerCleanup, BlockCleanup},
		{ErrControllerQueueFull, BlockQueueFull},
		{ErrCapacityBlocked, BlockCapacity},
		{ErrStaleDecision, BlockStaleDecision},
		{errEpochPending, BlockEpoch},
		{ErrChangePending, BlockStability},
		{core.ErrChangeUnconfirmed, BlockConfirmation},
		{ErrNoDirectionCoverage, BlockCoverage},
		{ErrNoEligibleCandidate, BlockNoEligibleCandidate},
		{fmt.Errorf("wrapped: %w", ErrControllerDialAfter), BlockDialAfter},
	} {
		if got := controllerReason(tc.err); got != tc.want {
			t.Errorf("%v: %v, want %v", tc.err, got, tc.want)
		}
	}
}

// The key's timed gates report the first failing one in the contract's
// order (recovery wait or cooldown, peer retry, refusal backoff) and the
// latest of all failing ones as the next start.
func TestCacheTimedGateOrder(t *testing.T) {
	now := time.Unix(1000, 0)
	early, late := now.Add(time.Minute), now.Add(time.Hour)
	for _, tc := range []struct {
		name    string
		entry   cacheEntry
		intent  AttemptCause
		want    BlockReason
		wantTop time.Time
	}{
		{"cooling before a later peer retry", cacheEntry{cooling: cacheCooling{until: early}, peerRetry: late}, AttemptGrowth, BlockCooling, late},
		{"cooling before an earlier peer retry", cacheEntry{cooling: cacheCooling{until: late}, peerRetry: early}, AttemptGrowth, BlockCooling, late},
		{"peer retry before refusal", cacheEntry{cooling: cacheCooling{reason: CooldownRejected, until: late}, peerRetry: early}, AttemptGrowth, BlockPeerRetry, late},
		{"refusal alone", cacheEntry{cooling: cacheCooling{reason: CooldownRejected, until: early}}, AttemptGrowth, BlockRefusalBackoff, early},
		{"recovery wait before peer retry", cacheEntry{recovery: RecoveryCadence{RetryAt: early}, peerRetry: late}, AttemptRecovery, BlockRecoveryWait, late},
	} {
		gate, err := tc.entry.admission(now, tc.intent, nil, time.Time{})
		if got := controllerReason(err); got != tc.want || !gate.Equal(tc.wantTop) {
			t.Errorf("%s: %v at %v, want %v at %v", tc.name, got, gate.Sub(now), tc.want, tc.wantTop.Sub(now))
		}
	}
}
