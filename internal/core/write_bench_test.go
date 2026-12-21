package core

import "testing"

// Keep the same stream and recycle the accepted prefix without carrier I/O.
func BenchmarkWriteAdmission(b *testing.B) {
	for _, size := range []int{64, blockSize, smallHeld} {
		b.Run(map[int]string{64: "small", blockSize: "block", smallHeld: "floor"}[size], func(b *testing.B) {
			s := capacitySession()
			s.cfg.Budget = NewBudget(1 << 20)
			s.sendMemory = newBudgetAllowance(s.cfg.Budget, 0)
			st := s.newStream(true, true)
			p := make([]byte, size)
			b.ReportAllocs()
			for b.Loop() {
				if n, err := s.Write(st, p, false); n != size || err != nil {
					b.Fatal(n, err)
				}
				st.snd.q.drop()
				s.syncUnsent(st)
			}
		})
	}
}
