package core

import (
	"errors"
	"slices"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// Originals and copies share one send_bytes bound: a copy planned while
// its original is still charged does not fit a bound of one datagram, and
// each requested copy not made counts once as degraded by budget.
func TestDatagramCopiesShareSendBytes(t *testing.T) {
	s, a, _, _ := adaptiveDatagramPaths(t)
	s.cfg.DatagramCopyLimit = 3
	err := s.TrySendDatagram(nil, 0, []byte("shared bound"), DatagramOptions{Copy: DatagramDuplicate, Copies: 3}, s.now)
	if err != nil {
		t.Fatal(err)
	}
	s.cfg.DatagramSendBytes = s.dg.sendBytes // exactly the queued original
	out, _ := s.PollChannel(a.id, a.chUse, nil, s.now)
	if len(out) != 1 {
		t.Fatalf("%d originals sent, want 1", len(out))
	}
	s.ChannelDone(out, s.now)
	if s.dg.copyCount != 0 {
		t.Fatalf("%d copies made beyond the shared bound", s.dg.copyCount)
	}
	if got := s.stats.DatagramCopyBudgetDropped; got != 2 {
		t.Fatalf("DatagramCopyBudgetDropped %d, want 2 (one per requested copy)", got)
	}
}

// Copy degradation has three classes: a requested independent copy with
// only pipes that share the original's fate is counted as independence,
// not as path.
func TestDatagramCopyIndependenceDropped(t *testing.T) {
	s, a, b, c := adaptiveDatagramPaths(t)
	for _, p := range []*Pipe{b, c} {
		p.out.lanes[0].info.FateDomain = a.out.lanes[0].info.FateDomain
	}
	s.cfg.DatagramCopyLimit = 3
	err := s.TrySendDatagram(nil, 0, []byte("x"), DatagramOptions{Copy: DatagramDuplicate, Copies: 3, Independent: true, HasIndependent: true}, s.now)
	if err != nil {
		t.Fatal(err)
	}
	out, _ := s.PollChannel(a.id, a.chUse, nil, s.now)
	if len(out) != 1 {
		t.Fatalf("%d originals sent, want 1", len(out))
	}
	s.ChannelDone(out, s.now)
	if s.stats.DatagramCopyIndependenceDropped != 2 || s.stats.DatagramCopyPathDropped != 0 {
		t.Fatalf("independence %d path %d, want 2 and 0",
			s.stats.DatagramCopyIndependenceDropped, s.stats.DatagramCopyPathDropped)
	}
}

// send_bytes counts payload bytes, never the capacity of the buffers that
// hold them.
func TestDatagramSendBytesCountsPayload(t *testing.T) {
	s, _ := channelSession(t, nil, false)
	for range 5 {
		if err := s.TrySendDatagram(nil, 0, make([]byte, 100), DatagramOptions{}, s.Now()); err != nil {
			t.Fatal(err)
		}
	}
	if s.dg.sendBytes != 500 || s.datagramSendRoom() != s.cfg.DatagramSendBytes-500 {
		t.Fatalf("send bytes %d for 500 payload bytes", s.dg.sendBytes)
	}
}

// Originals, copies waiting for dispatch and native submissions share one
// send_queue count: a copy that finds it full is not made, never evicts
// an original, and counts once as degraded by budget.
func TestDatagramCopiesShareSendQueue(t *testing.T) {
	s, a, b, _ := adaptiveDatagramPaths(t)
	s.cfg.DgramSendQ = 2
	err := s.TrySendDatagram(nil, 0, []byte("x"), DatagramOptions{Copy: DatagramDuplicate, Copies: 2}, s.now)
	if err != nil {
		t.Fatal(err)
	}
	out, _ := s.PollChannel(a.id, a.chUse, nil, s.now)
	if len(out) != 1 || len(b.datagramCopies) != 1 {
		t.Fatalf("%d originals, %d copies", len(out), len(b.datagramCopies))
	}
	// The native original and the queued copy fill the count.
	if s.datagramSendSlots() != 0 || !s.DatagramQueueFull() {
		t.Fatalf("send slots %d with a native original and a queued copy", s.datagramSendSlots())
	}
	s.ChannelDone(out, s.now)
	s.cfg.DgramSendQ = 1
	err = s.TrySendDatagram(nil, 0, []byte("y"), DatagramOptions{Copy: DatagramDuplicate, Copies: 2}, s.now)
	if !errors.Is(err, DatagramDroppedError{Reason: DatagramDropQueueOverflow}) {
		t.Fatalf("original beside a full queue of copies: %v", err)
	}
	// The queued copy holds the only slot: the new original evicts no
	// copy and drops as an overflow.
	if s.dg.sendCount != 0 || len(b.datagramCopies) != 1 || s.stats.DatagramSendDrops.QueueOverflow != 1 {
		t.Fatalf("queued originals %d, copies %d, overflow %d", s.dg.sendCount, len(b.datagramCopies), s.stats.DatagramSendDrops.QueueOverflow)
	}
}

// An explicit Duplicate on a single-path session counts its copies as
// degraded by path; an Adaptive packet there requests none.
func TestDatagramDuplicateSinglePathCountsPath(t *testing.T) {
	s, p := channelSession(t, &testChannel{max: 1200}, true)
	s.cfg.DatagramCopyLimit = 3
	send := func(o DatagramOptions) {
		t.Helper()
		if err := s.TrySendDatagram(nil, 0, []byte("x"), o, s.now); err != nil {
			t.Fatal(err)
		}
		out, _ := s.PollChannel(p.id, p.chUse, nil, s.now)
		if len(out) != 1 {
			t.Fatalf("%d originals sent", len(out))
		}
		s.ChannelDone(out, s.now)
	}
	send(DatagramOptions{Copy: DatagramDuplicate, Copies: 3})
	if s.stats.DatagramCopyPathDropped != 2 {
		t.Fatalf("path degradation %d, want 2", s.stats.DatagramCopyPathDropped)
	}
	send(DatagramOptions{Copy: DatagramAdaptive})
	if s.stats.DatagramCopyPathDropped != 2 || s.stats.DatagramCopyBudgetDropped != 0 {
		t.Fatalf("Adaptive counted: path %d, budget %d", s.stats.DatagramCopyPathDropped, s.stats.DatagramCopyBudgetDropped)
	}
}

// A datagram larger than send_bytes is admitted only when nothing else
// holds send bytes; next to a native submission it drops as an overflow.
func TestDatagramOversizedAloneOnlyWhenNothingHeld(t *testing.T) {
	s, p := channelSession(t, &testChannel{max: 1200}, true)
	s.cfg.DatagramSendBytes = 100
	if err := s.TrySendDatagram(nil, 0, make([]byte, 150), DatagramOptions{}, s.Now()); err != nil || s.dg.sendCount != 1 {
		t.Fatalf("lone oversized datagram: %v, queued %d", err, s.dg.sendCount)
	}
	out, _ := s.PollChannel(p.id, p.chUse, nil, s.now)
	if len(out) != 1 || s.dg.nativeBytes != 150 {
		t.Fatalf("%d sent, native bytes %d", len(out), s.dg.nativeBytes)
	}
	if err := s.TrySendDatagram(nil, 0, make([]byte, 150), DatagramOptions{}, s.Now()); err == nil || s.dg.sendCount != 0 ||
		s.stats.DatagramSendDrops.QueueOverflow != 1 {
		t.Fatalf("oversized beside a native submission: %v, queued %d", err, s.dg.sendCount)
	}
	s.ChannelDone(out, s.now)
}

// A record original already written is no longer held: a copy planned for
// it fits a send_bytes bound of exactly one datagram.
func TestDatagramWrittenRecordOriginalNotHeld(t *testing.T) {
	s, first, second := quietWriterPipes()
	s.peerMaxDgram = 65535
	s.feat.Family = true
	second.out.lanes[0].writing = true // keep the copy queued
	options := DatagramOptions{Copy: DatagramDuplicate, Copies: 2}
	if err := s.TrySendDatagram(nil, 0, []byte("payload"), options, s.now); err != nil {
		t.Fatal(err)
	}
	s.cfg.DatagramSendBytes = s.dg.sendBytes
	if frames := drainRequested(t, s, first); !slices.Contains(frames, wire.KindDatagram) {
		t.Fatalf("first pipe sent %v", frames)
	}
	if len(second.datagramCopies) != 1 || s.stats.DatagramCopyBudgetDropped != 0 {
		t.Fatalf("copies %d, budget degraded %d", len(second.datagramCopies), s.stats.DatagramCopyBudgetDropped)
	}
}

// A datagram that cannot fit beside a native submission even with every
// queued original dropped is refused at once and drops no queued original.
func TestDatagramOversizedRefusedWithoutEviction(t *testing.T) {
	s, p := channelSession(t, &testChannel{max: 1200}, true)
	s.cfg.DatagramSendBytes = 100
	if err := s.TrySendDatagram(nil, 0, make([]byte, 40), DatagramOptions{}, s.Now()); err != nil {
		t.Fatal(err)
	}
	out, _ := s.PollChannel(p.id, p.chUse, nil, s.now)
	if len(out) != 1 || s.dg.nativeBytes != 40 {
		t.Fatalf("%d sent, native bytes %d", len(out), s.dg.nativeBytes)
	}
	s.SetWritable(p.id, 0, false, 0)
	if err := s.TrySendDatagram(nil, 0, make([]byte, 30), DatagramOptions{}, s.Now()); err != nil {
		t.Fatal(err)
	}
	err := s.TrySendDatagram(nil, 0, make([]byte, 70), DatagramOptions{}, s.Now())
	if !errors.Is(err, DatagramDroppedError{Reason: DatagramDropQueueOverflow}) {
		t.Fatalf("datagram larger than the room left: %v", err)
	}
	if s.dg.sendCount != 1 || s.dg.sendBytes != 30 || s.stats.DatagramSendDrops.QueueOverflow != 1 {
		t.Fatalf("queued %d (%d bytes), overflow %d", s.dg.sendCount, s.dg.sendBytes, s.stats.DatagramSendDrops.QueueOverflow)
	}
	s.ChannelDone(out, s.now)
}

// Every send-side drop reason counts under its own field and in the total.
func TestCountSendDropEveryReason(t *testing.T) {
	var s Session
	for _, reason := range []DatagramDropReason{DatagramDropNoNativePath, DatagramDropNoEligiblePath,
		DatagramDropQueueOverflow, DatagramDropLimiter, DatagramDropCoDel, DatagramDropDeadline,
		DatagramDropSequenceExhausted, DatagramDropFlowClosed} {
		s.countSendDrop(reason)
	}
	if want := (DatagramDrops{1, 1, 1, 1, 1, 1, 1, 1}); s.stats.DatagramSendDrops != want || s.stats.DatagramsDroppedSend != 8 {
		t.Fatalf("drops %+v of %d", s.stats.DatagramSendDrops, s.stats.DatagramsDroppedSend)
	}
}
