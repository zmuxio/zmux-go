package core

import (
	"errors"
	"math/rand/v2"
	"testing"
)

// refuse ends the channel sends of out as too large for a shrunk room.
func refuse(s *Session, out []ChannelOut) {
	for i := range out {
		out[i].Failed, out[i].TooLarge = true, true
	}
	s.ChannelDone(out, s.now)
}

func queuedSizes(s *Session) (sizes []int) {
	for _, o := range s.dg.flows[nil].queue {
		sizes = append(sizes, o.n)
	}
	return sizes
}

// A datagram that the channel refuses for its size leaves in a record, under
// the Sequence it has and once. One that needs the channel is dropped.
func TestRefusedDatagramUsesRecord(t *testing.T) {
	s, native, _ := sizePaths(t)
	budget := NewBudget(1 << 20)
	s.datagramMemory = newBudgetAllowance(budget, 0)
	setChannel(s, native, 1415)
	for _, o := range []DatagramOptions{{}, {Carrier: DatagramRequireNative}, {TTL: Millisecond, DeadlineMode: DatagramDeadlineAfter}} {
		if err := s.TrySendDatagram(nil, 0, []byte("refused once"), o, s.now); err != nil {
			t.Fatal(err)
		}
	}
	out := setChannel(s, native, 1415)
	if len(out) != 3 {
		t.Fatalf("%d on the channel", len(out))
	}
	sequence := s.dg.nextSequence
	s.SetNow(s.now.Add(Millisecond))
	refuse(s, out)
	st := s.SessionStats()
	if st.DatagramSendDrops != (DatagramDrops{TooLarge: 1, Expiry: 1}) || s.dg.sendCount != 1 || s.dg.nativeCount != 0 {
		t.Fatalf("drops %+v, %d queued", st.DatagramSendDrops, s.dg.sendCount)
	}
	if out := setChannel(s, native, 1415); len(out) != 0 {
		t.Fatal("offered to the channel again")
	}
	if n := written(t, s); n != 1 || s.dg.nextSequence != sequence || s.dg.sendCount != 0 || s.SessionStats().DatagramsSent != 1 {
		t.Fatalf("%d in records, Sequence %d after %d", n, s.dg.nextSequence, sequence)
	}
	if used := budget.Used(); used != 0 {
		t.Fatalf("%d bytes still held", used)
	}
}

// Refused datagrams return ahead of those admitted after them.
func TestRefusedDatagramKeepsPlace(t *testing.T) {
	s, native, plain := sizePaths(t)
	setChannel(s, native, 1415)
	for n := 1; n <= 3; n++ {
		if err := trySize(s, n, 0); err != nil {
			t.Fatal(err)
		}
	}
	out := setChannel(s, native, 1415)
	plain.out.lanes[0].writing, native.out.lanes[0].writing = true, true
	if err := trySize(s, 1300, 0); err != nil {
		t.Fatal(err)
	}
	refuse(s, out)
	if got := queuedSizes(s); len(got) != 4 || got[0] != 1 || got[1] != 2 || got[2] != 3 || got[3] != 1300 {
		t.Fatalf("queue %v", got)
	}
}

// While a large datagram waits for a busy record lane, those the channel
// takes leave. It keeps its place for the lane.
func TestDatagramPassesHeldHead(t *testing.T) {
	s, native, plain := sizePaths(t)
	busy := func(v bool) {
		plain.out.lanes[0].writing, native.out.lanes[0].writing = v, v
		s.routeWaitingDatagrams()
	}
	busy(true)
	for _, n := range []int{1300, 1350, 100, 1400, 200} {
		if err := trySize(s, n, 0); err != nil {
			t.Fatal(err)
		}
	}
	if out := setChannel(s, native, 1243); len(out) != 2 || out[0].payload != 100 || out[1].payload != 200 {
		t.Fatalf("%d passed", len(out))
	}
	if written(t, s) != 0 {
		t.Fatal("wrote on a busy lane")
	}
	if got := queuedSizes(s); len(got) != 3 || got[0] != 1300 || got[1] != 1350 || got[2] != 1400 {
		t.Fatalf("queue %v", got)
	}
	busy(false)
	if n := written(t, s); n != 3 || s.dg.sendCount != 0 {
		t.Fatalf("%d in records, %d queued", n, s.dg.sendCount)
	}
}

// A lane that becomes busy after the head was routed to it lets others pass
// as well.
func TestDatagramPassesHeadOfBusyLane(t *testing.T) {
	s, native, plain := sizePaths(t)
	native.out.lanes[0].notWritable = true
	for _, n := range []int{1300, 1350, 100} {
		if err := trySize(s, n, 0); err != nil {
			t.Fatal(err)
		}
	}
	b := GetBatch()
	defer PutBatch(b)
	if !s.PollTransmit(plain.id, 0, b, 1400, s.now) {
		t.Fatal("no record")
	}
	if out := setChannel(s, native, 1243); len(out) != 1 || out[0].payload != 100 {
		t.Fatalf("%d passed, queue %v", len(out), queuedSizes(s))
	}
}

// A search ends after a fixed number of members.
func TestDatagramPassIsBounded(t *testing.T) {
	s, native, plain := sizePaths(t)
	s.cfg.DgramSendQ = 100
	plain.out.lanes[0].writing, native.out.lanes[0].writing = true, true
	for range datagramPassLimit {
		if err := trySize(s, 1300, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := trySize(s, 100, 0); err != nil {
		t.Fatal(err)
	}
	if out := setChannel(s, native, 1243); len(out) != 0 {
		t.Fatal("looked beyond the limit")
	}
}

// The room moves between two datagram sizes, before and during the send.
// Every datagram is delivered or dropped under a reason.
func TestDatagramsUnderMovingRoom(t *testing.T) {
	for _, carrier := range []uint8{0, DatagramRequireNative} {
		s, native, _ := sizePaths(t)
		s.cfg.DgramTarget = 0
		r := rand.New(rand.NewPCG(uint64(carrier), 7))
		given := uint64(0)
		for i := range 2000 {
			for range r.IntN(4) {
				switch err := trySize(s, 1150+r.IntN(250), carrier); {
				case err == nil:
					given++
				case carrier == 0 || !errors.As(err, new(*DatagramTooLargeError)):
					t.Fatal(err)
				}
			}
			out := setChannel(s, native, []int{1200, 1415}[i%2])
			room := []int{1200, 1415}[r.IntN(2)]
			for j := range out {
				out[j].TooLarge = len(out[j].Frame) > room
				out[j].Failed = out[j].TooLarge
			}
			s.ChannelDone(out, s.now)
			if i%3 == 0 {
				written(t, s)
			}
			conserved(t, s, given, "moving room")
		}
		written(t, s)
		s.ChannelDone(setChannel(s, native, 1415), s.now)
		st := s.SessionStats()
		if st.DatagramsSent+st.DatagramSendDrops.TooLarge != given || (carrier == 0) != (st.DatagramSendDrops.TooLarge == 0) {
			t.Fatalf("carrier %d: %d of %d sent, %+v", carrier, st.DatagramsSent, given, st.DatagramSendDrops)
		}
	}
}
