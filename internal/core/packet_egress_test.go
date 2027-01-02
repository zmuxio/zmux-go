package core

import (
	"errors"
	"testing"
)

func TestPacketEgressSelectsBeforeSizing(t *testing.T) {
	s, large := statsMP()
	small, tcp := s.pipes[0], capacityExtra(s)
	s.exchange, s.state = exchanged, StateActive
	s.peerMaxDgram, s.peerMaxRecord = 65535, 65535
	s.feat = Features{Family: true, CarrierDatagrams: true, Multipath: true}
	for _, p := range s.pipes {
		p.out.lanes[0].confirmed = true
	}
	small.out.lanes[0].info.Channel, large.out.lanes[0].info.Channel = true, true
	small.chUse = (&testChannel{id: 100, hasID: true, max: 100}).use()
	large.chUse = (&testChannel{id: 4, hasID: true, max: 1200}).use()
	st := &Stream{id: 64, idSet: true, bidi: true, opened: true, hasS: true}
	s.EnablePacketStream(st, 800)
	t.Cleanup(func() {
		s.closeDatagramSends()
		s.closePacketQueues()
	})
	narrow := PacketEgressCandidate{Pipe: small.id, Forms: PacketEgressNative}
	wide := PacketEgressCandidate{Pipe: large.id, Forms: PacketEgressNative}
	reliable := PacketEgressCandidate{Pipe: tcp.id, Forms: PacketEgressCapsule}
	set := func(candidates ...PacketEgressCandidate) {
		t.Helper()
		if err := s.SetPacketEgressPolicy(st, &PacketEgressPolicy{Candidates: candidates, MaxPayload: 950}); err != nil {
			t.Fatal(err)
		}
	}
	r := DatagramRequest{Stream: st, Context: 99, Representation: DatagramOrCapsule, PacketMax: 800, At: s.now}
	write := func(n int, form PacketForm, want error) error {
		t.Helper()
		r.Payload = make([]byte, n)
		f, _, err := s.SendPacket(r, false)
		if f != form || want != nil && !errors.Is(err, want) || want == nil && form != 0 && err != nil {
			t.Fatalf("write %d: form %v, err %v; want %v, %v", n, f, err, form, want)
		}
		return err
	}
	tooLarge := func(n, maxPayload int) {
		t.Helper()
		err := write(n, 0, nil)
		e, ok := errors.AsType[*DatagramTooLargeError](err)
		if !ok || e.Max != maxPayload {
			t.Fatalf("write %d: %v, want size error at %d", n, err, maxPayload)
		}
	}
	poll := func(p *Pipe, use ChannelUse, count int) {
		t.Helper()
		out, _ := s.PollChannel(p.id, use, nil, s.now)
		if len(out) != count {
			t.Fatalf("pipe %d sent %d datagrams, want %d", p.id, len(out), count)
		}
		s.ChannelDone(out, s.now)
	}
	set(narrow, wide, reliable)
	// Native type (1), pipe stream ID (2), Sequence at its widest (8), Flow (2), Context (2).
	tooLarge(86, 85)
	use := small.chUse
	use.Room = 0
	poll(small, use, 0)
	_ = write(85, PacketDatagram, nil)
	poll(large, large.chUse, 0)
	r.Limited = true
	_ = write(1, 0, DatagramDroppedError{Reason: DatagramDropLimiter})
	r.Limited = false
	// The send_bytes gate: an original that does not fit drops the oldest
	// queued original (the 85-byte one); alone it is kept.
	sendBytes := s.cfg.DatagramSendBytes
	s.cfg.DatagramSendBytes = 1
	dropped := s.stats.DatagramsDroppedSend
	_ = write(1, PacketDatagram, nil)
	if s.stats.DatagramsDroppedSend != dropped+1 || s.dg.sendCount != 1 {
		t.Fatalf("send_bytes overflow dropped %d, %d queued; want the oldest dropped, 1 queued",
			s.stats.DatagramsDroppedSend-dropped, s.dg.sendCount)
	}
	s.cfg.DatagramSendBytes = sendBytes
	poll(small, use, 0)
	use.Room = use.Limit
	poll(small, use, 1)

	narrow.Forms |= PacketEgressRecord
	narrow.RecordMaxPayload = 110
	set(narrow, wide, reliable)
	tooLarge(111, 110)
	_ = write(109, PacketDatagram, nil)
	if f := s.dg.flows[st]; f.route.pipe != small || f.route.channel {
		t.Fatalf("record fallback routed to %+v", f.route)
	}
	if n := datagramFrames(t, s, small); n != 1 {
		t.Fatalf("record frames = %d, want 1", n)
	}
	r.Options.Carrier = DatagramRequireNative
	tooLarge(109, 85)
	r.Options.Carrier = 0

	// A preferred TCP candidate can use the hop bound even while native
	// is usable. The configured packet maximum still bounds the capsule.
	set(reliable, wide)
	tooLarge(801, 800)
	_ = write(800, PacketCapsule, nil)
	s.cfg.DgramStreamSize = uint64(sendCharge(1, 800))
	_ = write(800, PacketCapsuleQueued, nil) // Z3 also applies to a guarded path
	s.cfg.DgramStreamSize = uint64(sendCharge(3, 2000))
	set(wide, reliable)
	s.DispatchCapsules()
	if stats := s.PacketStats(st); stats.SentCapsules != 1 || stats.PendingCapsuleBytes != 800 {
		t.Fatalf("replaced capsule still pending: %+v", stats)
	}

	_ = write(700, PacketDatagram, nil)
	shrunk := large.chUse
	shrunk.Limit, shrunk.Room = 600, 600
	poll(large, shrunk, 0) // MTU changed after admission
	_ = write(500, PacketDatagram, nil)
	set(reliable)
	poll(large, shrunk, 0) // policy changed after admission
	set()
	_ = write(1, 0, DatagramDroppedError{Reason: DatagramDropNoEligiblePath})
}
