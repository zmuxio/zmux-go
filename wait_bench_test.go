package zmux

import (
	"io"
	"net"
	"runtime"
	"testing"
)

// Alternate endpoints on one carrier. The idle case leaves other
// established pairs parked after the same transfer as the active pair.
func BenchmarkReceiveTurns(b *testing.B) {
	for _, tc := range []struct {
		name         string
		bytes, pairs int
	}{
		{"burst", 64, 1}, {"bulk", 256 << 10, 1}, {"idle", 64, 64},
	} {
		b.Run(tc.name, func(b *testing.B) {
			type ends struct{ client, server *Stream }
			peers := make([]ends, tc.pairs)
			buf := make([]byte, 256<<10)
			reply := make([]byte, len(buf))
			transfer := func(p ends, n int) {
				if _, err := p.client.Write(buf[:n]); err != nil {
					b.Fatal(err)
				}
				if _, err := io.ReadFull(p.server, reply[:n]); err != nil {
					b.Fatal(err)
				}
				if _, err := p.server.Write(reply[:n]); err != nil {
					b.Fatal(err)
				}
				if _, err := io.ReadFull(p.client, buf[:n]); err != nil {
					b.Fatal(err)
				}
			}
			var start, parked runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&start)
			for i := range peers {
				a, z := net.Pipe()
				c, s := pair(b, a, z, nil, nil)
				st, err := c.OpenBi(b.Context())
				if err != nil {
					b.Fatal(err)
				}
				if _, err = st.Write(buf[:1]); err != nil {
					b.Fatal(err)
				}
				other, err := s.AcceptBi(b.Context())
				if err != nil {
					b.Fatal(err)
				}
				if _, err = io.ReadFull(other, reply[:1]); err != nil {
					b.Fatal(err)
				}
				peers[i] = ends{st, other}
				transfer(peers[i], len(buf))
			}
			runtime.GC()
			runtime.ReadMemStats(&parked)
			b.ReportAllocs()
			b.SetBytes(int64(2 * tc.bytes))
			for b.Loop() {
				transfer(peers[0], tc.bytes)
			}
			b.ReportMetric(float64(int64(parked.HeapAlloc)-int64(start.HeapAlloc))/float64(2*tc.pairs), "heap-B/session")
		})
	}
}
