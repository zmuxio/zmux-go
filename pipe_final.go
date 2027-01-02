package zmux

import (
	"maps"
	"slices"
	"time"
)

// pipeFinal is what a pipe showed last, taken as the session gave it up. It
// lives as long as a handle of the pipe.
type pipeFinal struct {
	stats       PipeStats
	lanes       PipeLanes
	diagnostics PipeDiagnostics
	shaping     PipeShapingStats
}

// keepFinalLocked runs while the core still has the pipe.
func (c *Conn) keepFinalLocked(id uint64) {
	pd := c.pipes.get(id)
	if pd == nil {
		return
	}
	v := c.pipeViewLocked()
	if !v.core.Pipe(id, &v.x) {
		return
	}
	f := new(pipeFinal)
	v.project(&f.stats)
	v.diagnose(&f.diagnostics)
	f.lanes, _ = c.lanesLocked(id)
	f.shaping, _ = c.shapingLocked(id)
	f.stats.EndedAt, f.lanes.EndedAt = f.stats.At, f.stats.At
	f.diagnostics.EndedAt, f.shaping.EndedAt = f.stats.At, f.stats.At
	pd.end.final = f
}

// forgottenAt is the time in the snapshots of a pipe that left no last ones: its
// attachment was refused before its driver started, while a handle of it was
// taken from Conn.Pipes. It has ended, at the latest now.
func (c *Conn) forgottenAt() time.Time { return c.clk.wall(c.snapshotTimeLocked()) }

func copyOf[T any](p *T) *T {
	if p == nil {
		return nil
	}
	return new(*p)
}

func (l PipeLanes) clone() PipeLanes {
	l.Send, l.Receive = slices.Clone(l.Send), slices.Clone(l.Receive)
	return l
}

func (x PipeShapingStats) clone() PipeShapingStats {
	x.Accounts, x.LocalAccounts = maps.Clone(x.Accounts), maps.Clone(x.LocalAccounts)
	return x
}

func (d PipeDiagnostics) clone() PipeDiagnostics {
	d.Epoch, d.PeerRequest = copyOf(d.Epoch), copyOf(d.PeerRequest)
	d.DatagramsInRecords, d.DatagramsNative = copyOf(d.DatagramsInRecords), copyOf(d.DatagramsNative)
	return d
}
