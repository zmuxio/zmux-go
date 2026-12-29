package proto

import (
	"errors"
	"testing"

	"github.com/zmuxio/zmux-go/internal/join"
)

// No incomplete flight may reach authentication, even at a length
// boundary. A complete unit must consume exactly the recorded bytes.
func TestCutSealedFlights(t *testing.T) {
	var flights, prefixes [2]int
	check := func(kind int, name string, step int, data []byte, parse func([]byte) (int, error)) {
		t.Helper()
		if n, err := parse(data); err != nil || n != len(data) || n == 0 {
			t.Fatalf("%s flight %d complete: %d %v", name, step, n, err)
		}
		for at := range data {
			n, err := parse(data[:at])
			if !errors.Is(err, ErrIncomplete) || n <= at || n > len(data) {
				t.Fatalf("Go %s flight=%d from=%d EOF byte=%d: %d %v", name, step, step%2, at, n, err)
			}
		}
		flights[kind]++
		prefixes[kind] += len(data)
	}
	frame := func(data []byte) (int, error) { _, n, err := CutFrame(data, Stream); return n, err }
	for _, v := range readVectors[[]handshakeVector](t, "handshake.json") {
		if v.Mode != uint8(Sealed) {
			continue
		}
		for step, msg := range v.Messages {
			parse := frame
			if step == 0 {
				parse = func(data []byte) (int, error) { _, n, err := ParseHelloExact(data, Stream); return n, err }
			}
			check(0, v.Name, step, msg.WireStream, parse)
		}
	}
	for _, v := range readVectors[[]joinVector](t, "join.json") {
		if v.Mode != uint8(Sealed) {
			continue
		}
		suite, ok := join.LookupSuite(v.Suite)
		if !ok {
			t.Fatal(v.Suite)
		}
		check(1, v.Name, 0, v.HelloStream, func(data []byte) (int, error) { _, n, err := join.ParseHelloExact(data, join.Stream); return n, err })
		check(1, v.Name, 1, v.ReplyStream, func(data []byte) (int, error) { _, _, n, err := join.CutReply(data, join.Stream, suite); return n, err })
		check(1, v.Name, 2, v.ConfirmStream, frame)
	}
	if flights[0] == 0 || flights[1] == 0 {
		t.Fatal("no sealed flights")
	}
	t.Logf("Go sealed flights=%v prefixes=%v", flights, prefixes)
}
