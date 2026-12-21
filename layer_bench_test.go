package zmux

import (
	"errors"
	"io"
	"net"
	"testing"
)

// Compare the complete idle pair lifetime, including worker teardown.
func BenchmarkIdlePair(b *testing.B) {
	for b.Loop() {
		a, z := net.Pipe()
		client, server := startTestPair(b, a, z, nil, nil)
		client.Abort(0, "")
		server.Abort(0, "")
		_ = a.Close()
		_ = z.Close()
		_ = client.Wait()
		_ = server.Wait()
	}
}

func BenchmarkStreamIO(b *testing.B) {
	a, z := net.Pipe()
	c, s := pair(b, a, z, nil, nil)
	w, err := c.TryOpenBi()
	if err != nil {
		b.Fatal(err)
	}
	if err = w.Flush(); err != nil {
		b.Fatal(err)
	}
	r, err := s.AcceptBi(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	defer w.Reset(0)
	defer r.Reset(0)
	data := make([]byte, 64)
	b.Run("transfer", func(b *testing.B) {
		for b.Loop() {
			if _, err := w.Write(data); err != nil {
				b.Fatal(err)
			}
			if _, err := io.ReadFull(r, data); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("empty", func(b *testing.B) {
		for b.Loop() {
			if n, err := r.TryRead(data); !errors.Is(err, ErrWouldBlock) || n != 0 {
				b.Fatal(n, err)
			}
		}
	})
	b.Run("overBudget", func(b *testing.B) {
		large := make([]byte, 8<<20)
		for b.Loop() {
			if ok, err := w.TryWriteAll(large); ok || !errors.Is(err, ErrMemoryBudget) {
				b.Fatal(ok, err)
			}
		}
	})
}

func BenchmarkNoCredit(b *testing.B) {
	a, z := net.Pipe()
	c, _ := pair(b, a, z, nil, &Config{MaxIncomingStreams: -1})
	for b.Loop() {
		if _, err := c.TryOpenBi(); err == nil {
			b.Fatal("unexpected stream credit")
		}
	}
}
