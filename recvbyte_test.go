package zmux

import (
	"bytes"
	"testing"

	"github.com/zmuxio/zmux-go/internal/core"
)

func TestByteReceiverReleasesPublishedBulkTail(t *testing.T) {
	var r byteReceiver
	defer r.release()

	read := func(b []byte) core.Input {
		t.Helper()
		n, input, err := r.read(bytes.NewReader(b))
		if n != len(b) || err != nil {
			t.Fatalf("read %d bytes, want %d: %v", n, len(b), err)
		}
		return input
	}

	idle := make([]byte, core.RecvIdleSize)
	read(idle)
	r.advance(0) // The record needs more than the idle block.

	body := bytes.Repeat([]byte{0x53}, 2*core.RecvIdleSize)
	input := read(body)
	if input.Second.Buf == nil {
		t.Fatal("read did not complete across the carry and bulk block")
	}
	published := input.Second
	published.Buf.Ref()
	defer published.Buf.Unref()
	r.advance(input.Len())

	if r.current.Buf != published.Buf || r.current.Len() != 0 {
		t.Fatal("bulk reader did not keep reading into its block")
	}
	next := read(bytes.Repeat([]byte{0xab}, core.RecvIdleSize))
	if next.First.Buf != published.Buf || !bytes.Equal(published.Bytes(), body) {
		t.Fatal("bulk read did not continue in the tail past the published bytes")
	}
	r.advance(next.Len())
	short := read([]byte{0x07})
	r.advance(short.Len())
	if r.current.Buf != nil {
		t.Fatal("short read kept the bulk block")
	}
	if next := read([]byte{0x08}); len(next.First.Buf.B) != core.RecvIdleSize {
		t.Fatal("quiet reader did not return to the idle class")
	}
	if !bytes.Equal(published.Bytes(), body) {
		t.Fatal("later reads overwrote published bytes")
	}
}

func TestByteReceiverRewindsExclusiveBulkBacking(t *testing.T) {
	r := byteReceiver{bulk: true}
	defer r.release()
	b := core.GetRecvBuf(core.RecvBlockSize)
	r.current = b.Span(0, core.RecvBlockSize)
	r.advance(core.RecvBlockSize)
	if r.current.Buf != b || r.current.End != 0 || r.carry.Buf != nil {
		t.Fatal("bulk receiver did not reuse its exclusive block")
	}
	shared := b.Span(0, 0)
	b.Ref()
	defer b.Unref()
	r.current.End = core.RecvBlockSize
	r.advance(core.RecvBlockSize)
	if r.current.Buf != nil || shared.Buf.Refs() != 1 {
		t.Fatal("bulk receiver rewound a block another view still holds")
	}
}

func TestByteReceiverPrepaidHeader(t *testing.T) {
	var r byteReceiver
	defer r.release()
	_, input, err := r.read(bytes.NewReader([]byte{1}))
	if err != nil {
		t.Fatal(err)
	}
	r.advance(1)
	if r.current.Buf != input.First.Buf || r.current.End != 0 {
		t.Fatal("lost private idle scratch")
	}
	r.bulk = true
	_, input, err = r.read(bytes.NewReader([]byte{2}))
	if err != nil {
		t.Fatal(err)
	}
	r.advance(0)
	if r.carry.Buf != input.First.Buf {
		t.Fatal("split header")
	}
	n, v, err := r.read(bytes.NewReader(make([]byte, 1024)))
	if err != nil {
		t.Fatal(err)
	}
	if n != 1024 || v.Len() != 1025 || len(v.Second.Buf.B) != core.RecvBlockSize {
		t.Fatal(n, v.Len())
	}
	r.advance(v.Len())
	if r.carry.Buf != nil || r.current.Buf != v.Second.Buf || r.current.Len() != 0 {
		t.Fatal("bulk reader did not continue in its block")
	}
}
