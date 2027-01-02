package core

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"testing"

	"github.com/zmuxio/zmux-go/internal/wire"
)

func dropsByReason(d DatagramDrops) (n uint64) {
	for _, f := range reflect.ValueOf(d).Fields() {
		n += f.Uint()
	}
	return n
}

// conserved checks that the datagrams given to s are sent, dropped under a
// reason or still queued.
func conserved(t *testing.T, s *Session, given uint64, op string) {
	t.Helper()
	st, queued := s.SessionStats(), uint64(0)
	if s.dg != nil {
		queued = uint64(s.dg.sendCount + s.dg.nativeCount)
	}
	if st.DatagramsSent+st.DatagramsDroppedSend+queued != given || dropsByReason(st.DatagramSendDrops) != st.DatagramsDroppedSend {
		t.Fatalf("%s: given %d, sent %d, queued %d, dropped %d by %+v",
			op, given, st.DatagramsSent, queued, st.DatagramsDroppedSend, st.DatagramSendDrops)
	}
}

// Every datagram given to the session is sent, dropped under a reason or
// still queued, whatever becomes of its paths.
func TestDatagramConservation(t *testing.T) {
	var all DatagramDrops
	for seed := range uint64(60) {
		r := rand.New(rand.NewPCG(seed, 9))
		s, _, _ := sizePaths(t)
		s.feat.Multipath = true
		s.cfg.DgramSendQ, s.cfg.DgramTarget = 8, Duration(r.IntN(2))*Millisecond
		given := uint64(0)
		var flying []ChannelOut
		settle := func() {
			for i := range flying {
				flying[i].Failed = r.IntN(4) == 0
				flying[i].TooLarge = flying[i].Failed && r.IntN(2) == 0
			}
			s.ChannelDone(flying, s.now)
			flying = nil
		}
		check := func(op string) {
			t.Helper()
			conserved(t, s, given, fmt.Sprintf("seed %d, %s", seed, op))
		}
		for range 300 {
			op := "send"
			switch k := r.IntN(20); {
			case k < 9:
				o := DatagramOptions{Carrier: uint8(r.IntN(2)) * DatagramRequireNative}
				if r.IntN(3) == 0 {
					o.TTL, o.DeadlineMode = Duration(1+r.IntN(3000))*Microsecond, DatagramDeadlineAfter
				}
				err := s.TrySendDatagram(nil, 0, make([]byte, r.IntN(2000)), o, s.now)
				if err == nil || errors.As(err, new(DatagramDroppedError)) {
					given++
				} else if !errors.As(err, new(*DatagramTooLargeError)) {
					t.Fatal(err)
				}
			case k < 14:
				op = "channel"
				settle()
				p := s.pipes[r.IntN(len(s.pipes))]
				use := p.chUse
				if use.Limit != 0 {
					use = ChannelUse{Limit: 1415, Room: []int{0, 500, 900, 1243, 1415}[r.IntN(5)]}
				}
				flying, _ = s.PollChannel(p.id, use, nil, s.now)
			case k < 17:
				op = "records"
				written(t, s)
			case k < 19:
				op = "time"
				s.SetNow(s.now.Add(Duration(r.IntN(1000)) * Microsecond))
				s.expireDatagramSends(s.now)
			case r.IntN(6) == 0 && len(s.pipes) < 6:
				op = "pipe" // what its channel holds completes later
				if p := s.pipes[len(s.pipes)-1]; p.chUse.Limit != 0 {
					s.PipeWriteFailed(p.id, 0, errors.New("lost"), nil, s.now)
				}
				if r.IntN(2) == 0 {
					p := capacityExtra(s)
					p.out.lanes[0].info.Channel, p.out.lanes[0].confirmed = true, true
					s.noteDatagramPath()
				}
			}
			check(op)
		}
		s.finishClose()
		check("close")
		settle()
		check("carrier completion after close")
		if s.dg != nil && s.dg.sendCount+s.dg.nativeCount != 0 {
			t.Fatal("datagrams left after close")
		}
		sum := reflect.ValueOf(&all).Elem()
		for i, f := range reflect.ValueOf(s.SessionStats().DatagramSendDrops).Fields() {
			sum.FieldByIndex(i.Index).SetUint(sum.FieldByIndex(i.Index).Uint() + f.Uint())
		}
	}
	if all.TooLarge == 0 || all.NoNativePath == 0 || all.Carrier == 0 || all.Expiry == 0 || all.FlowClosed == 0 || all.QueueOverflow == 0 {
		t.Fatalf("cases not reached: %+v", all)
	}
}

// The count holds while the session has lost every pipe, with datagrams on
// the lost channel, and after it resumes on a new one.
func TestDatagramConservationAcrossRecovery(t *testing.T) {
	cfg := cwMPConfigs()
	for i := range cfg {
		c := &cfg[i]
		c.Local.Has |= wire.HasDatagram | wire.HasFamily | wire.HasResume
		c.Local.MaxDatagramFrameSize, c.Local.ResumeGrace, c.Resume = 65535, 30000, 30*Second
		c.DgramTarget = 0
	}
	m := newCWSim(t, cfg, CarrierInfo{Framing: FramingRecords, Channel: true}, 5*Millisecond)
	m.seed([2]uint64{1, 2})
	for _, s := range m.end {
		t.Cleanup(s.finishClose)
	}
	m.established()
	s, given := m.end[0], uint64(0)
	send := func(n int) {
		t.Helper()
		for i := range n {
			o := DatagramOptions{Carrier: uint8(i%2) * DatagramRequireNative, TTL: 20 * Millisecond, DeadlineMode: DatagramDeadlineNever}
			if i%3 == 0 {
				o.DeadlineMode = DatagramDeadlineAfter
			}
			err := s.TrySendDatagram(nil, 0, make([]byte, 100*i), o, m.now)
			if err != nil && !errors.As(err, new(DatagramDroppedError)) {
				t.Fatal(err)
			}
			given++
		}
	}
	poll := func(id uint64) []ChannelOut {
		out, _ := s.PollChannel(id, ChannelUse{Limit: 1415, Room: 1243}, nil, m.now)
		return out
	}
	for round := range 3 {
		id := s.pipes[0].id
		poll(id)
		send(10)
		flying := poll(id)
		if len(flying) == 0 {
			t.Fatal("nothing on the channel")
		}
		send(6)
		m.fail(id)
		if s.state != StateSuspended {
			t.Fatalf("state %v without a pipe", s.state)
		}
		conserved(t, s, given, "suspended")
		for i := range flying {
			flying[i].Failed = i%2 == 0
			flying[i].TooLarge = i%4 == 0
		}
		s.ChannelDone(flying, m.now)
		conserved(t, s, given, "completion after the loss")
		send(10)
		m.run(50*Millisecond, func() bool { return false })
		conserved(t, s, given, "after the lifetimes")
		id = m.join()
		if !m.run(2*Second, func() bool { return s.state == StateActive }) {
			t.Fatalf("round %d: state %v", round, s.state)
		}
		m.run(100*Millisecond, func() bool {
			s.ChannelDone(poll(id), m.now)
			return false
		})
		conserved(t, s, given, "resumed")
		if s.dg.sendCount+s.dg.nativeCount != 0 {
			t.Fatalf("round %d: %d still queued after the recovery", round, s.dg.sendCount)
		}
	}
	if st := s.SessionStats(); st.DatagramsSent == 0 || st.DatagramSendDrops.Expiry == 0 {
		t.Fatalf("sent %d, drops %+v", st.DatagramsSent, st.DatagramSendDrops)
	}
}
