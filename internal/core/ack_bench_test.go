package core

import (
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// BenchmarkPipeAckAdvance measures one cumulative advance of a pipe in
// steady flow: one batch in flight, acknowledged 1 ms after the previous
// one. "plain" has no delivery evidence consumer; "evidence" has path
// quality and peer quality reports, which publish delivery observations.
func BenchmarkPipeAckAdvance(b *testing.B) {
	for _, evidence := range []bool{false, true} {
		name := "plain"
		if evidence {
			name = "evidence"
		}
		b.Run(name, func(b *testing.B) {
			s := capacitySession()
			if evidence {
				s.mp = &multiPath{}
				s.pipes[0].mp = &attach{out: OutActive, in: InOpen, probOpt: -1, weight: 1}
				s.enablePathQuality(s.pipes[0])
				s.feat.PeerQuality = true
			}
			a := newAckState(s)
			p := s.pipes[0]
			ol := p.out.lanes[0]
			ps := &p.out.snd
			const batch = 16 << 10
			now := Time(Second)
			var end uint64
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				sent := now
				end += batch
				ol.pos, ps.so = end, end
				ps.samples.push(sample{end: end, lead: batch, sent: sent, delivered: ps.cum, deliveredAt: ps.deliveredAt, firstSentAt: sent})
				now = now.Add(Millisecond)
				s.now = now
				ol.acked = end
				a.advanced(p, ol, wire.AckEntry{Position: end, Delay: 100}, now)
				if evidence && ps.qualityReport() != nil && ps.cum%(64*batch) == 0 {
					ps.qualityReported() // as a report would
				}
			}
		})
	}
}
