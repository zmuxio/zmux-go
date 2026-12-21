package zmux

import "testing"

func BenchmarkAttachmentJoin(b *testing.B) {
	e := newMPEnv(b, mpConfig(), mpConfig())
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		p := e.addPipe(b, PipeOptions{})
		if err := p.Close(); err != nil {
			b.Fatal(err)
		}
		if err := p.Wait(); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkLocalOpen measures handle and stream allocation without peer I/O.
// Reset and Stop retire each provisional stream before it needs a wire ID.
func BenchmarkLocalOpen(b *testing.B) {
	e := newMPEnv(b, mpConfig(), mpConfig())
	b.ReportAllocs()
	for b.Loop() {
		st, err := e.client.TryOpenBi()
		if err != nil {
			b.Fatal(err)
		}
		st.Reset(0)
		st.Stop(0)
	}
}
