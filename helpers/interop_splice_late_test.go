//go:build zmux_interop

package helpers

import "testing"

func TestSpliceProgressAfterFinal(t *testing.T) {
	p := newSpliceProgress(SpliceBtoA, func(SpliceProgress) {})
	p.finish()
	defer func() {
		if recover() == nil {
			t.Fatal("a count after the final notification was accepted")
		}
	}()
	p.addBytes(1)
}
