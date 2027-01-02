package zmux

import (
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/shaping"
)

// The shaping gate releases stream data on time, whatever else the writer
// sends while the gate is closed and with no other event to wake it.
func TestShapingGateReleasesAfterOtherFrames(t *testing.T) {
	const opens = time.Second
	for _, test := range []struct {
		name string
		send func(out, in *Stream) error
	}{
		{"alone", func(*Stream, *Stream) error { return nil }},
		{"acknowledgement", func(_, in *Stream) error { _, err := in.Write([]byte{1}); return err }},
		{"control frame", func(out, _ *Stream) error { out.Stop(1); return nil }},
	} {
		for name, gate := range map[string]struct{ pause, limit time.Duration }{
			"pause over":          {opens, 2 * opens},
			"added delay used up": {2 * opens, opens},
		} {
			t.Run(test.name+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					c, peer, _ := shapedPair(t, nil, false)
					open := func() (out, in *Stream) {
						out, err := c.TryOpenBi()
						if err != nil {
							t.Fatal(err)
						}
						if _, err = out.Write([]byte{1}); err != nil {
							t.Fatal(err)
						}
						if in, err = peer.AcceptBi(t.Context()); err != nil {
							t.Fatal(err)
						}
						if _, err = io.ReadFull(in, make([]byte, 1)); err != nil {
							t.Fatal(err)
						}
						return out, in
					}
					data, received := open()
					other, otherIn := open()
					time.Sleep(time.Second)
					mustSetShaper(t, c, func(ShapedPipe) shaping.Shaper {
						return &fnShaper{event: func(e *shaping.Event, r *shaping.Effects) {
							if e.Kind == shaping.EventStart {
								r.Set, r.PauseUntil = shaping.EffectGate, e.Now+gate.pause
							}
						}}
					}, func() shaping.Budget { return windowBudget(1_000_000, 1<<20, gate.limit) })
					begin := time.Now()
					if _, err := data.Write([]byte{1}); err != nil {
						t.Fatal(err)
					}
					time.Sleep(opens / 4)
					if err := test.send(other, otherIn); err != nil {
						t.Fatal(err)
					}
					if err := received.SetReadDeadline(begin.Add(time.Hour)); err != nil {
						t.Fatal(err)
					}
					_, err := io.ReadFull(received, make([]byte, 1))
					if d := time.Since(begin); err != nil || d != opens {
						t.Errorf("data after %v, %v; the gate opened after %v", d, err, opens)
					}
				})
			})
		}
	}
}

// Data that the gate held goes at once when shaping of the pipe ends.
func TestShapingEndReleasesHeldData(t *testing.T) {
	const ends = time.Second
	for _, name := range []string{"stop", "panic", "replaced"} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, peer, _ := shapedPair(t, nil, false)
				transfer(t, c, peer, 1)
				time.Sleep(time.Second)
				mustSetShaper(t, c, func(ShapedPipe) shaping.Shaper {
					return &fnShaper{event: func(e *shaping.Event, r *shaping.Effects) {
						switch {
						case e.Kind == shaping.EventStart:
							r.Set, r.PauseUntil = shaping.EffectGate|shaping.EffectWake, e.Now+time.Minute
							r.HasWake, r.Wake = true, e.Now+ends
						case e.Kind != shaping.EventTimer:
						case name == "stop":
							r.Set = shaping.EffectStop
						case name == "panic":
							panic("shaper fault")
						}
					}}
				}, func() shaping.Budget { return windowBudget(1_000_000, 1<<20, time.Hour) })
				begin := time.Now()
				if name == "replaced" {
					time.AfterFunc(ends, func() { _ = c.Shaping().SetShaper(nil) })
				}
				transfer(t, c, peer, 1)
				if d := time.Since(begin); d != ends {
					t.Errorf("data after %v; shaping ended after %v", d, ends)
				}
			})
		})
	}
}
