package zmux

import (
	"context"
	"errors"
	"net/netip"
	"sync/atomic"
	"testing"
)

type entryProbe struct {
	CarrierCredential
	calls, closes atomic.Int32
}

func (p *entryProbe) HandshakeContext(context.Context) error { p.calls.Add(1); return nil }
func (p *entryProbe) Prefix(*CarrierInfo) ([]byte, error)    { p.calls.Add(1); return []byte{1}, nil }
func (p *entryProbe) Write(b []byte) (int, error)            { p.calls.Add(1); return len(b), nil }
func (p *entryProbe) Close() error                           { p.closes.Add(1); return nil }

func TestArrivalValidation(t *testing.T) {
	for _, op := range []string{"handle", "take", "admit", "first"} {
		t.Run(op, func(t *testing.T) {
			probe := new(entryProbe)
			l, err := NewListener(&ListenerConfig{Admission: &Admission{Decide: func(context.Context, CarrierInfo, []byte) Decision {
				probe.calls.Add(1)
				return Decision{Verdict: VerdictAccept}
			}}})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = l.Close() }()
			a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
			if err != nil {
				t.Fatal(err)
			}
			p := PipeIO{W: probe, WriteOverhead: -1}
			ctx := t.Context()
			var accepted bool
			switch op {
			case "handle":
				accepted = a.HandlePipe(ctx, p, PipeHint{}) == nil
			case "take":
				_, err = a.Take(ctx, p, PipeHint{})
				accepted = err == nil
			case "admit":
				_, accepted = a.Admit(ctx, p)
			case "first":
				_, accepted = a.AdmitFirst(ctx, func(context.Context) (PipeIO, error) { return p, nil })
			}
			a.Release()
			if st := l.Stats(); accepted || probe.calls.Load() != 0 || probe.closes.Load() != 1 || st.SetupFailures != 1 || l.pending.Total() != 0 {
				t.Fatalf("accepted=%v calls=%d closes=%d failures=%d pending=%d", accepted, probe.calls.Load(), probe.closes.Load(), st.SetupFailures, l.pending.Total())
			}
		})
	}
}

func TestPresentPipeValidation(t *testing.T) {
	probe := new(entryProbe)
	for _, p := range []PipeIO{{W: probe, WriteOverhead: -1}, {W: probe, Framing: FramingRecords}, {W: probe, Framing: 99}, {W: probe, MaxRecord: 1}} {
		if err := PresentPipe(t.Context(), p, probe); err == nil || probe.calls.Load() != 0 {
			t.Errorf("err=%v calls=%d", err, probe.calls.Load())
		}
	}
}

func TestArrivalHandoffValidation(t *testing.T) {
	for _, take := range []bool{false, true} {
		probe := new(entryProbe)
		l, err := NewListener(&ListenerConfig{Admission: &Admission{Decide: func(context.Context, CarrierInfo, []byte) Decision {
			probe.calls.Add(1)
			return Decision{Verdict: VerdictAccept}
		}}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = l.Close() })
		a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
		if err != nil {
			t.Fatal(err)
		}
		p, ok := a.Admit(t.Context(), PipeIO{W: probe})
		if !ok {
			t.Fatal("admit")
		}
		p.WriteOverhead = -1
		if take {
			_, err = a.Take(t.Context(), p, PipeHint{})
		} else {
			err = a.HandlePipe(t.Context(), p, PipeHint{})
		}
		a.Release()
		if st := l.Stats(); !errors.Is(err, ErrInvalidConfig) || probe.calls.Load() != 2 || probe.closes.Load() != 1 || st.Admission.Accepted != 1 || st.SetupFailures != 1 || l.pending.Total() != 0 {
			t.Fatalf("take=%v err=%v calls=%d closes=%d stats=%+v", take, err, probe.calls.Load(), probe.closes.Load(), st)
		}
	}
}
