package carrierio

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

type messageSink struct{ got [][]byte }

func (m *messageSink) Write(b []byte) (int, error) { return len(b), nil }
func (m *messageSink) WriteMessage(b []byte) error {
	m.got = append(m.got, bytes.Clone(b))
	return nil
}

type shortWriter struct{}

func (shortWriter) Write(b []byte) (int, error) { return len(b) - 1, nil }

// A unit is one message on a message carrier and one complete write on a
// byte stream; a partial write without an error is a short write.
func TestWriteUnit(t *testing.T) {
	var m messageSink
	if err := WriteUnit(&m, true, []byte("unit")); err != nil || len(m.got) != 1 || string(m.got[0]) != "unit" {
		t.Fatalf("message: %v, %q", err, m.got)
	}
	if err := WriteUnit(io.Discard, true, []byte("unit")); err == nil {
		t.Fatal("records framing accepted a plain writer")
	}
	var b bytes.Buffer
	if err := WriteUnit(&b, false, []byte("unit")); err != nil || b.String() != "unit" {
		t.Fatalf("stream: %v, %q", err, b.String())
	}
	if err := WriteUnit(shortWriter{}, false, []byte("unit")); !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("short write: %v", err)
	}
}
