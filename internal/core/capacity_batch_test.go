package core

import (
	"errors"
	"slices"
	"testing"
)

func replacementSession(steady, headroom int) *Session {
	cfg := DefaultConfig()
	cfg.SessionPolicy.Limits.SteadyAttachments, cfg.SessionPolicy.Limits.JoinHeadroom = steady, headroom
	s := New(cfg, 0)
	s.exchange, s.state = exchanged, StateActive
	s.mp = &multiPath{ownCap: 16}
	return s
}

func replacementMember(s *Session, local bool) MemberID {
	m := s.NewMember("c", DirectionBoth, 1)
	if m == nil {
		panic("member IDs exhausted")
	}
	p := &Pipe{id: uint64(len(s.pipes) + 1), mp: &attach{joinerLocal: local, out: OutActive, in: InOpen}}
	s.pipes = append(s.pipes, p)
	m.pipes, p.member = append(m.pipes, p), m
	return m.ID
}

// The controller's room and the batch admission are one rule: a
// replacement first takes free steady slots, then the slots its drained
// local attachments return, and coexists beyond the quota only within
// JoinHeadroom.
func TestReplacementRoomMatchesAdmission(t *testing.T) {
	for _, tc := range []struct {
		name              string
		steady, headroom  int
		local, peer       int
		drainLocal, drain int // drained local members, then drained peer members
		want              int
	}{
		{name: "free_slot_no_headroom", steady: 3, local: 2, drainLocal: 1, want: 1},
		{name: "full_one_headroom", steady: 2, headroom: 1, local: 2, drainLocal: 2, want: 1},
		{name: "full_no_headroom", steady: 2, local: 2, drainLocal: 1, want: 0},
		{name: "peer_member_no_headroom", steady: 2, local: 2, peer: 1, drain: 1, want: 0},
		// A peer-joined member returns no local slot: headroom alone does
		// not admit its replacement.
		{name: "peer_member_headroom", steady: 2, headroom: 1, local: 2, peer: 1, drain: 1, want: 0},
		{name: "peer_member_free_slot", steady: 3, local: 2, peer: 1, drain: 1, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := replacementSession(tc.steady, tc.headroom)
			var locals, peers []MemberID
			for range tc.local {
				locals = append(locals, replacementMember(s, true))
			}
			for range tc.peer {
				peers = append(peers, replacementMember(s, false))
			}
			drain := slices.Concat(locals[:tc.drainLocal], peers[:tc.drain])
			if got := s.ReplacementJoinRoom(drain); got != tc.want {
				t.Fatalf("ReplacementJoinRoom = %d, want %d", got, tc.want)
			}
			for n := 1; n <= tc.want+1; n++ {
				err := s.allowCapacityBatch(n, DirectionBoth, s.drainedJoins(drain), 0)
				if fits := n <= tc.want; fits != (err == nil) {
					t.Fatalf("batch of %d: %v, room %d", n, err, tc.want)
				}
			}
		})
	}
}

// A drained member's failed local attachment already left the steady
// count, so retiring it returns no further slot.
func TestReplacementRoomSkipsFailedDrained(t *testing.T) {
	s := replacementSession(2, 2)
	failed := replacementMember(s, true)
	replacementMember(s, true)
	s.member(failed).pipes[0].mp.out = OutFailed
	drain := []MemberID{failed}
	if got := s.ReplacementJoinRoom(drain); got != 1 {
		t.Fatalf("ReplacementJoinRoom = %d, want 1", got)
	}
	if err := s.allowCapacityBatch(2, DirectionBoth, s.drainedJoins(drain), 0); err == nil {
		t.Fatal("batch of 2 admitted beyond the steady quota")
	}
}

// A member short of an attachment or with an uncovered direction is
// unconfirmed; the controller reports it as a confirmation wait.
func TestMemberReadyUnconfirmed(t *testing.T) {
	s := replacementSession(4, 0)
	if err := s.memberReady(nil, false); !errors.Is(err, ErrChangeUnconfirmed) {
		t.Fatalf("nil member: %v", err)
	}
	m := s.NewMember("c", DirectionBoth, 2)
	if err := s.memberReady(m, false); !errors.Is(err, ErrChangeUnconfirmed) {
		t.Fatalf("no attachment yet: %v", err)
	}
	if !errors.Is(ErrChangeUnconfirmed, ErrChangePending) {
		t.Fatal("an unconfirmed change is not pending")
	}
}
