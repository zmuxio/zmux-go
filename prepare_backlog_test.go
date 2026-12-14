package zmux

import (
	"io"
	"testing"
)

// unsentHalf is a sending half that reports a count and is no TCP connection.
type unsentHalf struct{ io.WriteCloser }

func (unsentHalf) Unsent() (uint64, bool) { return 0, true }

// TestPreparePipeBacklogOnly: a sending half that implements UnsentReporter
// and has no low-water mark of its own is backlog-bound: Backlog set,
// LowWater clear. A half without the count has neither.
func TestPreparePipeBacklogOnly(t *testing.T) {
	for _, x := range []struct {
		name    string
		w       io.WriteCloser
		backlog bool
	}{
		{"reporter", unsentHalf{nopWriter{}}, true},
		{"plain", nopWriter{}, false},
	} {
		t.Run(x.name, func(t *testing.T) {
			c := &Conn{cfg: &defaultDriverConfig}
			a, err := c.preparePipe(0, PipeIO{R: io.NopCloser(nil), W: x.w}, PipeIO{W: x.w}, singleLowWater)
			if err != nil {
				t.Fatal(err)
			}
			if a.info.Backlog != x.backlog || a.info.LowWater {
				t.Fatalf("Backlog %v LowWater %v", a.info.Backlog, a.info.LowWater)
			}
		})
	}
}
