package zmux

import (
	"errors"
	"testing"
	"testing/synctest"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
)

type firstRTTHost struct {
	conn  *Conn
	peer  *core.Session
	scope CarrierID
}

// newFirstRTTHostWith lets peerEdit rewrite the transport parameters the
// peer sends, for example to make it a plain QMux endpoint.
func newFirstRTTHostWith(t *testing.T, cfg, server *Config, peerEdit func(*wire.Params)) firstRTTHost {
	t.Helper()
	cc, err := cfg.coreConfig(core.RoleInitiator, core.RoleInitiator)
	if err != nil {
		t.Fatal(err)
	}
	sc, err := server.coreConfig(core.RoleResponder, core.RoleResponder)
	if err != nil {
		t.Fatal(err)
	}
	sc.Local.Locator = []byte("fixture-locator")
	cc.Local.SessionNonce[0], sc.Local.SessionNonce[0] = 1, 2
	c := newConn(cfg, cc, newClock(cfg.Runtime.ClockDomain))
	pd := c.newPipeDrv(0, PipeIO{})
	c.pipes.set(0, pd)
	scope := carrierstats.NewCarrierID()
	info := core.CarrierInfo{Framing: core.FramingRecords, MinRTT: true, LowWater: true, ReceiveCarrier: scope}
	c.s.AttachBootstrap(info, info, nil)
	peer := core.New(sc, 0)
	peer.AttachBootstrap(info, info, nil)
	t.Cleanup(func() { peer.EndInternal("fixture complete") })
	h := firstRTTHost{conn: c, peer: peer, scope: CarrierID(scope)}
	var b core.Batch
	c.locked(func() {
		if !c.s.PollTransmit(0, 0, &b, core.DefaultBatch, 0) {
			t.Error("local bootstrap did not write transport parameters")
			return
		}
		for _, msg := range b.Messages() {
			peer.ReceiveMessage(0, 0, core.NewBuf(msg).Span(0, len(msg)), 0)
		}
		c.s.WriteDone(&b, b.Len(), nil, 0)
	})
	// Commit the peer's local write as well. Deliver just its transport
	// parameters so the fixture still controls every ACK independently.
	var reply core.Batch
	if !peer.PollTransmit(0, 0, &reply, core.DefaultBatch, 0) {
		t.Fatal("peer bootstrap did not write transport parameters")
	}
	peer.WriteDone(&reply, reply.Len(), nil, 0)
	local := peer.Config().Local
	if peerEdit != nil {
		peerEdit(&local)
	}
	peerParams, paramErr := wire.AppendParams(nil, &local)
	if paramErr != nil {
		t.Fatal(paramErr)
	}
	h.receive(t, 0, wire.AppendTransportParams(nil, peerParams))
	return h
}

func (h firstRTTHost) receive(t *testing.T, id PipeID, msg []byte) {
	t.Helper()
	c := h.conn
	result := lockedValue(c, func() core.RecordValidation {
		return c.s.ReceiveMessage(uint64(id), 0, core.NewBuf(msg).Span(0, len(msg)), c.clk.now())
	})
	if result != core.RecordValid {
		t.Fatalf("input on pipe %d = %d: %v", id, result, c.closedErr())
	}
}

// A session without PIPE_ACK never has a protocol RTT sample.
func TestWaitFirstRTTNotNegotiatedWithoutPipeAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cfg, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		host := newFirstRTTHostWith(t, cfg, server, func(p *wire.Params) { p.Has &^= wire.HasAnyZmux })
		defer host.conn.locked(func() { host.conn.s.EndInternal("fixture complete") })
		p, ok := host.conn.Pipe(0)
		if !ok {
			t.Fatal("no bootstrap handle")
		}
		if err := p.WaitFirstRTT(t.Context()); !errors.Is(err, ErrNotNegotiated) {
			t.Fatalf("WaitFirstRTT = %v, want ErrNotNegotiated", err)
		}
	})
}

func newFirstRTTHost(t *testing.T, cfg, server *Config) firstRTTHost {
	t.Helper()
	return newFirstRTTHostWith(t, cfg, server, nil)
}

func (h firstRTTHost) poll(t *testing.T, id PipeID) []wire.Frame {
	t.Helper()
	c := h.conn
	return lockedValue(c, func() []wire.Frame {
		var frames []wire.Frame
		var batch core.Batch
		now := c.clk.now()
		if c.s.PollTransmit(uint64(id), 0, &batch, core.DefaultBatch, now) {
			for _, msg := range batch.Messages() {
				for len(msg) != 0 {
					var f wire.Frame
					n, err := wire.DecodeFrameWith(wire.Parts{Head: msg}, &f, wire.Syntax{AckTime: true})
					if err != nil {
						t.Error(err)
						break
					}
					frames = append(frames, f)
					msg = msg[n:]
				}
			}
			c.s.WriteDone(&batch, batch.Len(), nil, now)
		}
		return frames
	})
}

func (h firstRTTHost) join(t *testing.T) *Pipe {
	t.Helper()
	return h.joinWithOptions(t, PipeOptions{}, true)
}

func (h firstRTTHost) joinWithOptions(t *testing.T, opts PipeOptions, complete bool) *Pipe {
	t.Helper()
	c := h.conn
	info := core.CarrierInfo{Framing: core.FramingRecords, LowWater: true, ReceiveCarrier: carrierstats.CarrierID(h.scope)}
	options, err := opts.join(opts.Direction)
	if err != nil {
		t.Fatal(err)
	}
	options.In, options.Out, options.Mode = info, info, join.Sealed
	id, err := lockedResult(c, func() (uint64, error) {
		id, _, err := c.s.AddPipe(options)
		if err != nil {
			return 0, err
		}
		pd := c.newPipeDrv(id, PipeIO{})
		pd.end.opts = &opts
		c.pipes.set(id, pd)
		if !complete {
			return id, nil
		}
		return id, h.finishJoin(id, info)
	})
	if err != nil {
		t.Fatal(err)
	}
	p, ok := c.Pipe(PipeID(id))
	if !ok {
		t.Fatal("no Join attachment")
	}
	return p
}

func (h firstRTTHost) finishJoin(id uint64, info core.CarrierInfo) error {
	s := h.conn.s
	if _, ready, err := s.JoinPrepare(id, nil); err != nil || !ready {
		return errors.New("JoinPrepare")
	}
	plan := &core.JoinWrite{}
	hello, _, err := s.JoinHello(id, info.Framing, 0, plan)
	if err != nil {
		return err
	}
	msg, _, err := join.ParseHelloExact(hello, join.Message)
	if err != nil {
		return err
	}
	pj, result := h.peer.OpenHello(msg, info.Framing, nil)
	if result != core.JoinAccepted {
		return errors.New("OpenHello")
	}
	carrier := core.Carrier{HasIn: true, HasOut: true, In: info, Out: info}
	reply, result, _ := h.peer.ClaimHello(pj, carrier, 0, len(hello), plan)
	if result != core.JoinAccepted || s.VerifyReply(id, reply, 0).Status != core.JoinProven {
		return errors.New("ClaimHello or VerifyReply")
	}
	confirm, _, err := s.JoinConfirm(id, 0, plan)
	if err != nil {
		return err
	}
	if s.ActivateJoin(id, core.HandshakePayment{}) != core.JoinAccepted {
		return errors.New("ActivateJoin")
	}
	if _, _, done, err := pj.ReadConfirm(confirm); err != nil || !done {
		return errors.New("ReadConfirm")
	}
	if h.peer.ConfirmJoin(pj, carrier) != core.JoinAccepted {
		return errors.New("ConfirmJoin")
	}
	return nil
}
