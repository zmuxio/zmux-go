package carrierio

import (
	"context"
	"testing"
)

// A layer without a commit point keeps the carrier; with one, the arm decides
// and runs once per pass.
func TestCommitPoint(t *testing.T) {
	if !CommitPoint(context.Background()) {
		t.Fatal("no commit point: carrier refused")
	}
	for _, armed := range []bool{true, false} {
		calls := 0
		ctx := WithCommitPoint(context.Background(), func() bool { calls++; return armed })
		if got := CommitPoint(ctx); got != armed || calls != 1 {
			t.Fatalf("arm %v: got %v after %d calls", armed, got, calls)
		}
	}
}
