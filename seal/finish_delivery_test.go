package seal_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// finishPeer answers the server's Reply with a real Finish carrying the
// first transport record. The ordinary client leaves this field empty.
type finishPeer struct {
	*recordEstablish
	hs          *proto.Handshake
	framing     proto.Framing
	first, tail []byte
}

func (p *finishPeer) WriteMessage(b []byte) error {
	reply, _, err := proto.CutFrame(b, p.framing)
	if err != nil {
		return err
	}
	if _, err = p.hs.ReadMessage(reply); err != nil {
		return err
	}
	p.hs.SetHead(proto.FrameHeaderLen(p.framing))
	msg, err := p.hs.WriteMessage(nil, proto.Payload{FirstBytes: p.first})
	if err != nil {
		return err
	}
	unit, err := proto.AppendFrame(nil, p.framing, msg)
	if err == nil {
		p.Reset(append(unit, p.tail...))
	}
	return err
}
func (p *finishPeer) Write(b []byte) (int, error) {
	if err := p.WriteMessage(b); err != nil {
		return 0, err
	}
	return len(b), nil
}

func TestFinishDeliversFirstRecord(t *testing.T) {
	for _, tc := range []struct {
		name    string
		profile proto.Profile
		mode    zmux.RecordMode
		framing proto.Framing
	}{
		{"stream", proto.ProfileEstablish, zmux.RecordTrusted, proto.Stream},
		{"message", proto.ProfileEstablishPSK, zmux.RecordTrusted, proto.Message},
		{"sealed-stream", proto.ProfileEstablishPSK, zmux.RecordSealed, proto.Stream},
		{"sealed-message", proto.ProfileEstablish, zmux.RecordSealed, proto.Message},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.server.AcceptedProfiles = []proto.Profile{tc.profile}
			f.server.AllowRecordMode = anyMode
			handle, psk := f.handle, f.psk
			if tc.profile == proto.ProfileEstablish {
				handle, psk = nil, nil
			}
			hs, err := proto.NewInitiator(proto.Config{Profile: tc.profile, Mode: proto.Mode(tc.mode), Handle: handle, PSK: psk, Static: newKey(t)})
			if err != nil {
				t.Fatal(err)
			}
			hs.SetHead(proto.HelloHeaderLen(tc.framing, tc.profile))
			msg, err := hs.WriteMessage(nil, proto.Payload{})
			if err != nil {
				t.Fatal(err)
			}
			hello, err := proto.AppendHello(nil, tc.framing, proto.Hello{Profile: tc.profile, Mode: proto.Mode(tc.mode), Handle: handle, Msg1: msg})
			if err != nil {
				t.Fatal(err)
			}
			cfg := core.DefaultConfig()
			block, we := wire.AppendParams(nil, &cfg.Local)
			if we != nil {
				t.Fatal(we)
			}
			first := wire.AppendTransportParams(nil, block)
			peer := &finishPeer{recordEstablish: &recordEstablish{Reader: bytes.NewReader(hello)}, hs: hs, framing: tc.framing, first: first}
			if tc.framing == proto.Stream && tc.mode == zmux.RecordTrusted {
				peer.first = append(varint.AppendVarint(nil, uint64(len(first))), first...)
				peer.tail = []byte{1, 1}
			}
			p := peer.Pipe(tc.framing)
			p.R, p.W = peer, peer
			q, err := f.server.WrapPipe(t.Context(), p, zmux.PipeHint{})
			if err != nil {
				t.Fatal(err)
			}
			defer zmux.ClosePipeIO(q)
			if q.Framing == zmux.FramingRecords {
				m, e := q.R.(zmux.MessageReader).ReadMessage(zmux.MaxRecordSize)
				defer m.Release()
				if e != nil || !bytes.Equal(m.Bytes(), first) {
					t.Fatalf("first message %x, %v", m.Bytes(), e)
				}
			} else {
				got, e := io.ReadAll(q.R)
				if e != nil || !bytes.Equal(got, append(peer.first, peer.tail...)) {
					t.Fatalf("replayed %x, %v", got, e)
				}
			}
		})
	}
}

func TestCarriedRefusalUsesOfferPolicy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		f := newFixture(t)
		var calls, draws, abandoned int
		start := make(chan shaping.Meters, 1)
		refused := errors.New("session refused")
		l, err := zmux.NewListener(&zmux.ListenerConfig{WrapPipe: &f.server,
			OnAbandon: func(id zmux.CarrierIdentity, err error) {
				// After Gate.Commit: the committed peer, the refusal.
				if id.Admitted.(*seal.Peer).Value == "client 1" && errors.Is(err, refused) {
					abandoned++
				}
			},
			OfferConfig: func(context.Context, *zmux.OfferRequest) *zmux.Config {
				return &zmux.Config{Shaping: zmux.ShapingConfig{Shaper: &zmux.ShapingPolicy{
					Budget:  func() shaping.Budget { draws++; return shaping.Lightweight() },
					Factory: func(zmux.ShapedPipe) shaping.Shaper { return firstRecordPadding{start} },
				}}}
			},
			SessionConfig: func(_ context.Context, r *zmux.SessionRequest) (*zmux.Config, error) {
				if r.Admitted.(*seal.Peer).Value == "client 1" {
					calls++
				}
				return nil, refused
			}})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		left, right := net.Pipe()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(ctx, zmux.NetPipe(right), zmux.PipeHint{}) }()
		p, err := seal.Establish(ctx, zmux.NetPipe(left), &f.client)
		if err != nil {
			t.Fatal(err, <-done)
		}
		c, err := zmux.Start(ctx, p, zmux.RoleClient, bubbleConfig())
		checkRemoteClose(t, ctx, c, err, zmux.TransportConnectionRefused)
		// The close behind the Reply is shaped like the Reply, under the
		// implicit Lightweight budget of a carrier no session owns.
		if err = <-done; !errors.Is(err, refused) || calls != 1 || draws != 0 || abandoned != 1 {
			t.Fatalf("HandlePipe %v, session calls %d, budget draws %d, abandoned %d", err, calls, draws, abandoned)
		}
		select {
		case m := <-start:
			if m.WireOut == 0 {
				t.Fatal("missing Reply observation")
			}
		default:
			t.Fatal("missing offer policy")
		}
	})
}

func TestSealedFirstRecordProtocolClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		f := newFixture(t)
		l, err := zmux.NewListener(&zmux.ListenerConfig{Config: bubbleConfig(), WrapPipe: &f.server})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		left, right := net.Pipe()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(ctx, zmux.NetPipe(right), zmux.PipeHint{}) }()
		p, err := seal.Establish(ctx, zmux.NetPipe(left), &f.client)
		if err != nil {
			t.Fatal(err, <-done)
		}
		defer zmux.ClosePipeIO(p)
		r := p.R.(zmux.MessageReader)
		params, err := r.ReadMessage(zmux.MaxRecordSize)
		defer params.Release()
		if err != nil || core.ClassifyMessage(params.Bytes(), zmux.MaxRecordSize) != core.ClassSession {
			t.Fatalf("parameters %x, %v", params.Bytes(), err)
		}
		if err = p.W.(adapter.MessageWriter).WriteMessage([]byte{0}); err != nil {
			t.Fatal(err)
		}
		m, err := r.ReadMessage(zmux.MaxRecordSize)
		defer m.Release()
		if err != nil || !bytes.Equal(m.Bytes(), wire.AppendClose(nil, false, wire.ProtocolViolation, 0, nil)) {
			t.Fatalf("close %x, %v", m.Bytes(), err)
		}
		if err = <-done; err == nil {
			t.Fatal("invalid first record accepted")
		}
	})
}
