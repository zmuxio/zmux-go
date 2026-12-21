package helpers

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

func TestPacketEgressReplacementAndControl(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		ca, cb := newChanPair(a, b)
		dc := dgramCfg()
		dc.Runtime.ClockDomain = zmux.NewClockDomain(timeshim.Real)
		client, server := pair(t, ca, cb, dc, dc)
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		cs, ss := openPackets(t, ctx, client, server)
		w, r := mustPackets(t, cs, nil), mustPackets(t, ss, nil)
		synctest.Wait()
		cfg := &zmux.PacketEgressPolicy{MaxPayload: 1400, Candidates: []zmux.PacketEgressCandidate{{PipeID: 0, Forms: zmux.PacketEgressNative}}}
		set := func() {
			t.Helper()
			if err := cs.SetPacketEgressPolicy(cfg); err != nil {
				t.Fatal(err)
			}
		}
		check := func(id uint64, n int, f zmux.PacketForm) {
			t.Helper()
			form, err := w.TrySendPacket(id, make([]byte, n), zmux.DatagramSendOptions{})
			if err != nil || form != f {
				t.Fatalf("write %d: %v, %v", id, form, err)
			}
			p, err := r.ReceivePacket(ctx, nil)
			if err != nil {
				t.Fatalf("read packet: %v", err)
			}
			if p.Datagram != (f == zmux.PacketFormDatagram) || p.ContextID != id || len(p.Data) != n {
				t.Fatalf("read %d: got context=%d len=%d datagram=%v", id, p.ContextID, len(p.Data), p.Datagram)
			}
		}
		set()
		cfg.Candidates[0].Forms = zmux.PacketEgressCapsule
		check(1, 100, zmux.PacketFormDatagram) // installed slice is immutable
		set()
		check(2, 1300, zmux.PacketFormCapsule)
		cfg.Candidates[0].Forms = zmux.PacketEgressNative
		set()
		check(3, 100, zmux.PacketFormDatagram)
		if err := cs.SetPacketEgressPolicy(&zmux.PacketEgressPolicy{}); err != nil {
			t.Fatal(err)
		}
		control := mustPackets(t, cs, &zmux.PacketOptions{Policy: zmux.PacketStreamOnly})
		if f, err := control.TrySendPacket(3, []byte("receipt"), zmux.DatagramSendOptions{}); f != zmux.PacketFormCapsule || err != nil {
			t.Fatalf("control write: %v, %v", f, err)
		}
		if p, err := r.ReceivePacket(ctx, nil); err != nil || p.Datagram || p.ContextID != 3 || string(p.Data) != "receipt" {
			t.Fatalf("control packet: %+v, %v", p, err)
		}
		if err := cs.SetPacketEgressPolicy(nil); err != nil {
			t.Fatal(err)
		}
		check(4, 100, zmux.PacketFormDatagram)
	})
}

func TestSplicePacketsEgressAsymmetric(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		cfg := &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(timeshim.Real)}, EnableDatagrams: true, Datagram: zmux.DatagramConfig{QueueDelay: -1}}
		a, b := net.Pipe()
		client, in := pair(t, a, b, cfg, cfg)
		a, b = net.Pipe()
		capped := *cfg
		capped.Datagram.StreamReceiveBytes = 16
		peer := *cfg
		peer.Windows.InitialStreamReceiveWindow, peer.Windows.MaxStreamReceiveWindow = 4096, 4096
		out, server := pair(t, a, b, &capped, &peer)
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		progress := &progressLog{}
		target := make(chan *zmux.Stream, 1)
		lim := newSpliceScriptLimiter(&spliceVectorLimiter{Available: 20000}, ctx.Done())
		cs, ss, done := relayStreams(t, ctx, client, in, out, server, func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			err := a.SetPacketEgressPolicy(&zmux.PacketEgressPolicy{MaxPayload: 32,
				Candidates: []zmux.PacketEgressCandidate{{PipeID: 0, Forms: zmux.PacketEgressRecord, RecordMaxPayload: 8}}})
			if err != nil {
				t.Error(err)
				return SpliceResult{}, err
			}
			err = b.SetPacketEgressPolicy(&zmux.PacketEgressPolicy{MaxPayload: 32,
				Candidates: []zmux.PacketEgressCandidate{{PipeID: 0, Forms: zmux.PacketEgressCapsule}}})
			if err != nil {
				t.Error(err)
				return SpliceResult{}, err
			}
			b.SetSendBuffer(4096)
			target <- b
			return SplicePackets(ctx, a, b, &SpliceOptions{MaxPacketPayload: 6000, AtoB: lim, OnProgress: progress.observe})
		})
		forward := mustPackets(t, cs, &zmux.PacketOptions{Policy: zmux.PacketDatagramOnly})
		reverse := mustPackets(t, ss, &zmux.PacketOptions{Policy: zmux.PacketDatagramOnly})
		control := mustPackets(t, cs, &zmux.PacketOptions{Policy: zmux.PacketStreamOnly})
		write := func(w *zmux.PacketStream, id uint64, n int) {
			t.Helper()
			if _, err := w.TrySendPacket(id, make([]byte, n), zmux.DatagramSendOptions{}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
		read := func(r *zmux.PacketStream, id uint64, n int, datagram bool) {
			t.Helper()
			p, err := r.ReceivePacket(ctx, nil)
			if err != nil || p.ContextID != id || len(p.Data) != n || p.Datagram != datagram {
				t.Fatalf("want packet %d/%d datagram=%v, got %d/%d datagram=%v, %v",
					id, n, datagram, p.ContextID, len(p.Data), p.Datagram, err)
			}
		}
		write(forward, 1, 33) // negotiated bound
		write(forward, 2, 17) // destination DatagramStreamBytes
		write(reverse, 3, 9)  // destination record bound
		write(reverse, 4, 8)
		read(forward, 4, 8, true)
		write(control, 5, 5000) // blocks after using the target's receive credit
		write(forward, 6, 16)   // conversion waits behind the reliable prefix
		write(control, 7, 2)
		read(reverse, 5, 5000, false)
		read(reverse, 6, 16, false)
		read(reverse, 7, 2, false)

		write(control, 8, 5000)
		write(forward, 9, 10) // priced as a capsule while X holds the reliable slot
		egress := <-target
		policy := &zmux.PacketEgressPolicy{MaxPayload: 32,
			Candidates: []zmux.PacketEgressCandidate{{PipeID: 0, Forms: zmux.PacketEgressRecord}}}
		if err := egress.SetPacketEgressPolicy(policy); err != nil {
			t.Fatal(err)
		}
		write(control, 10, 2)
		read(reverse, 8, 5000, false)
		read(reverse, 10, 2, false) // the old selection failed closed
		write(forward, 11, 4)
		read(reverse, 11, 4, true)
		if err := cs.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := reverse.ReceivePacket(ctx, nil); !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		if err := ss.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := forward.ReceivePacket(ctx, nil); !errors.Is(err, io.EOF) {
			t.Fatal(err)
		}
		res := <-done
		ab, ba := res.AtoB, res.BtoA
		if ab.DatagramsAsCapsules != 1 || ab.DatagramBytes != 10024 || ab.Drops[SpliceDropTooLarge] != 1 ||
			ab.Drops[SpliceDropQueueFull] != 1 || ab.Drops[SpliceDropNoPath] != 1 || ba.DatagramsAsCapsules != 0 || ba.DatagramBytes != 8 || ba.Drops[SpliceDropTooLarge] != 1 {
			t.Fatalf("AtoB %+v; BtoA %+v", ab, ba)
		}
		stats := ab.Handoffs.Stats()
		if stats.Accepted != ab.CompleteOutputBytes+4 || stats.PreAdmissionRefunded != 33 {
			t.Fatalf("handoffs %+v, complete bytes %d", stats, ab.CompleteOutputBytes)
		}
		progress.check(t, res)
	})
}
