package core

import "testing"

func BenchmarkWriteBatchSegments(b *testing.B) {
	s := capacitySession()
	s.cfg.Budget = NewBudget(1 << 20)
	s.sendMemory = newBudgetAllowance(s.cfg.Budget, 0)
	st := s.newStream(true, true)
	var batch Batch
	for range 16 {
		batch.segs = append(batch.segs, bseg{ext: make([]byte, 64)})
		batch.n += 64
	}
	b.ReportAllocs()
	b.SetBytes(int64(batch.n))
	for b.Loop() {
		var cursor BatchCursor
		var wait WriteWait
		if err := s.WriteBatch(st, &batch, &cursor, &wait); err != nil || cursor.Written != batch.n {
			b.Fatal(cursor.Written, err)
		}
		st.snd.q.drop()
		s.syncUnsent(st)
	}
}
