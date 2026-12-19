package zmux

import (
	"errors"
	"testing"
)

func TestMaxJoinTimeoutBoundsPendingJoin(t *testing.T) {
	if _, err := (ListenerLimits{PendingJoinTimeout: MaxJoinTimeout}).resolve(); err != nil {
		t.Fatalf("PendingJoinTimeout at MaxJoinTimeout: %v", err)
	}
	if _, err := (ListenerLimits{PendingJoinTimeout: MaxJoinTimeout + 1}).resolve(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("PendingJoinTimeout above MaxJoinTimeout: %v", err)
	}
}
