//go:build !zmux_interop

package helpers

// Ignore completions after the final snapshot.
func (p *spliceProgress) late() bool { return p.sealed }
