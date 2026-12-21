package carrier

import (
	"context"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/carrierio"
)

// HandleLane routes a stream that the peer opened on a lane-capable
// carrier connection, on an endpoint without a listener: its
// first record names the session by Lane Key. A stream that names no pipe
// is closed, and so is one whose first record, the lane header, does not
// arrive within DefaultFirstRecordTimeout (the session is not known before
// the header is read, so a listener's FirstRecordTimeout cannot apply). It
// blocks until the lane ends.
func HandleLane(ctx context.Context, p zmux.PipeIO) error { return carrierio.RouteLane(ctx, p) }
