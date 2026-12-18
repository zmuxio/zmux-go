package carrierio

import (
	"context"

	"github.com/djylb/timeshim"
)

// CheckDeadline arbitrates completion on the clock that set the context
// deadline. Its timer may still be waiting to run at the cutoff.
func CheckDeadline(ctx context.Context, clk timeshim.Clock) error {
	if err := context.Cause(ctx); err != nil {
		return err
	}
	if d, ok := ctx.Deadline(); ok && clk != nil && !clk.Now().Before(d) {
		return context.DeadlineExceeded
	}
	return nil
}
