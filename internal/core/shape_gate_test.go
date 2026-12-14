package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// recordData returns the STREAM data bytes of each record of a byte-stream
// batch.
func recordData(t *testing.T, b *Batch) []int {
	t.Helper()
	var all []byte
	for _, x := range b.Bufs() {
		all = append(all, x...)
	}
	var out []int
	for len(all) > 0 {
		size, n := varint.ConsumeVarint(all)
		rec := all[n : n+int(size)]
		all = all[n+int(size):]
		d := 0
		for len(rec) > 0 {
			var f wire.Frame
			l, err := decodeTestFrame(rec, &f)
			if err != nil {
				t.Fatal(err)
			}
			if f.Kind == wire.KindStream {
				d += len(f.Data)
			}
			rec = rec[l:]
		}
		out = append(out, d)
	}
	return out
}
