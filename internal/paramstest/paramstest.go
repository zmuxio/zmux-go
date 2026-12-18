// Package paramstest reads the session parameters a listener offers, for
// tests of the layers that carry them.
package paramstest

import (
	"bytes"
	"testing"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// Of decodes a parameters record, of a byte stream (length first) or of
// records.
func Of(t testing.TB, rec []byte) wire.Params {
	t.Helper()
	body := rec
	typ, n := varint.ConsumeVarint(body)
	if typ != wire.TypeTransportParams {
		_, m := varint.ConsumeVarint(rec)
		body = rec[m:]
		typ, n = varint.ConsumeVarint(body)
	}
	if typ != wire.TypeTransportParams {
		t.Fatalf("first bytes are no parameters record: type %#x", typ)
	}
	size, m := varint.ConsumeVarint(body[n:])
	var p wire.Params
	if err := wire.DecodeParams(body[n+m:n+m+int(size)], &p); err != nil {
		t.Fatal(err)
	}
	return p
}

// Locator is the Session Locator in a parameters record.
func Locator(t testing.TB, rec []byte) []byte {
	t.Helper()
	p := Of(t, rec)
	if len(p.Locator) == 0 {
		t.Fatal("no Locator in the parameters")
	}
	return p.Locator
}

// Known reports whether a Join Hello for loc names a session of l.
func Known(t testing.TB, l *zmux.Listener, loc []byte) bool {
	t.Helper()
	g, _ := join.LookupGroup(join.GroupX25519MLKEM768)
	j, err := join.NewJoiner(join.JoinerConfig{Suite: join.Preferred([]uint64{join.SuiteAES}), Group: g, Mode: join.Sealed,
		Framing: join.Stream, Locator: loc, PSK: bytes.Repeat([]byte{1}, 32)})
	if err != nil {
		t.Fatal(err)
	}
	h, err := j.WriteHello(nil, join.HelloPayload{Pipe: join.Pipe{ID: 2, Direction: 2}})
	if err != nil {
		t.Fatal(err)
	}
	known, _ := l.Adapter().KnownJoin(h)
	return known
}
