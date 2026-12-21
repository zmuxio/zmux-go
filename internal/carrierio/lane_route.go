package carrierio

import "context"

// RouteLane connects the carrier package to the session registry. The
// root installs it at initialization before a carrier can submit PipeIO.
var RouteLane func(context.Context, any) error
