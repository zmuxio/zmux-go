//go:build zmux_interop

package helpers

// Make an out-of-order completion fail the interop run at its source.
func (p *spliceProgress) late() bool {
	if p.sealed {
		panic("zmux: splice progress counted after its final notification")
	}
	return false
}
