package zmux

import (
	"fmt"
	"net"
	"slices"

	"github.com/zmuxio/zmux-go/internal/core"
)

// MemberClaim names pipes that together form one member of a candidate: the
// bootstrap pipe, or pipes the host added itself.
type MemberClaim struct {
	Candidate CandidateID
	Pipes     []PipeID
	// Keep reserves retiring the member to the host. It counts toward quotas
	// like any other, but the controller does not drain it: not in rotation,
	// not for a better candidate, and not when the target shrinks or no
	// longer wants it. A quota takes kept members first, so a surplus drains
	// the others. The host still retires it with a capacity change, a
	// ReplaceIntent that names it, or by closing its pipes.
	Keep bool
}

// validClaim is a claim that passed validation, with the candidate as it was
// registered then.
type validClaim struct {
	candidate Candidate
	pipes     []uint64
	keep      bool
}

// Claim attributes pipes the controller did not open to a registered
// candidate, as one member. From then on the controller treats it like a
// member it opened: it fills quotas, rotates, and drains when the target no
// longer wants it, unless the claim keeps it. Unclaimed pipes stay with the
// host. Claim opens nothing and does not stop an attempt already running.
//
// The carrier kind and variant of every pipe match the candidate, and the
// directions of the pipes match its Layout one to one; an empty Layout means
// one bidirectional pipe. The pipes are confirmed, not draining, not joined
// by the peer, and make up whole members that have no candidate yet. Several
// members become one: it keeps the lowest MemberID and the earliest join
// time, and the other IDs retire. Claiming a member for the candidate it
// already belongs to, whoever opened it, only sets its Keep. Keeping a member
// this controller is about to replace withdraws that replacement.
//
// The candidate and Keep stay with the member across Release and TakeOver;
// Unclaim ends both.
//
// A refused claim changes nothing. Claim returns ErrNoEligibleCandidate for
// an unregistered candidate, ErrUnknownMember for an unknown pipe,
// ErrChangePending while an unfinished capacity change adds or drains the
// member, ErrStaleDecision when the member was attributed under a different
// registration of the candidate, and ErrInvalidConfig for any other
// mismatch. It returns ErrStaleBinding once another handle owns the session
// or this one was released, and net.ErrClosed once the session or the
// controller closed.
func (sc *SessionControl) Claim(claim MemberClaim) error {
	if sc == nil {
		return net.ErrClosed
	}
	return lockedError(sc.c, func() error {
		if err := sc.ownsLocked(); err != nil {
			return err
		}
		claims, err := sc.ctl.validateClaimsLocked(sc.c, nil, sc, []MemberClaim{claim})
		if err != nil {
			return err
		}
		sc.applyClaimsLocked(claims)
		sc.commitAffinityLocked()
		return nil
	})
}

// Unclaim returns a member to the host. Its pipes, their settings, its
// MemberID and its join time stay; it no longer counts toward a quota, which
// is filled again. If this controller is about to replace the member, that
// replacement is withdrawn. Unclaiming a member without a candidate succeeds
// and changes nothing.
//
// A refused call changes nothing. Unclaim returns ErrUnknownMember for an
// unknown member, ErrInvalidConfig for one that already drains, and
// ErrChangePending while an unfinished capacity change added it or a change of
// the host drains it. It returns ErrStaleBinding and net.ErrClosed as Claim
// does.
func (sc *SessionControl) Unclaim(member MemberID) error {
	if sc == nil {
		return net.ErrClosed
	}
	return lockedError(sc.c, func() error {
		if err := sc.ownsLocked(); err != nil {
			return err
		}
		c := sc.c
		c.s.SetNow(c.clk.now())
		members := c.s.Members(nil)
		i := slices.IndexFunc(members, func(m core.MemberSnapshot) bool { return m.ID == core.MemberID(member) })
		if i < 0 {
			return ErrUnknownMember
		}
		if members[i].Candidate == "" {
			return nil
		}
		if err := c.retainableLocked(members[i], sc); err != nil {
			return err
		}
		sc.withdrawDrainLocked(members[i].ID)
		sc.endFeedbackLocked(member, c.clk.source().Now())
		c.s.UnclaimMember(members[i].ID)
		sc.commitAffinityLocked()
		return nil
	})
}

// retainableLocked checks that m can be withheld from the changes of own.
func (c *Conn) retainableLocked(m core.MemberSnapshot, own *SessionControl) error {
	if m.Draining {
		return fmt.Errorf("%w: member %d already drains", ErrInvalidConfig, m.ID)
	}
	if c.memberChangingLocked(m.ID, own) {
		return fmt.Errorf("%w: a capacity change holds member %d", ErrChangePending, m.ID)
	}
	return nil
}

// withdrawDrainLocked withdraws this binding's change that drains member id.
func (sc *SessionControl) withdrawDrainLocked(id core.MemberID) {
	if tx := sc.batch; tx != nil && tx.batch.Drains(id) {
		tx.cancel(errReplan)
		tx.cancelLocked()
	}
}

// mayDrainLocked reports whether the members are still this controller's to
// drain, or named by the host in the target.
func (sc *SessionControl) mayDrainLocked(ids []MemberID) bool {
	hostChange := sc.c.hostChangingLocked()
	for _, m := range sc.c.s.Members(nil) {
		if id := MemberID(m.ID); (hostChange || m.Candidate == "" || m.Keep) && slices.Contains(ids, id) && !intentsName(sc.target.Replace, id) {
			return false
		}
	}
	return true
}

// validateClaimsLocked checks every claim without changing anything. The
// changes of previous, the binding being replaced, are about to be withdrawn
// and drain nothing; own is the binding whose drains a kept member escapes.
func (ctl *SessionController) validateClaimsLocked(c *Conn, previous, own *SessionControl, claims []MemberClaim) ([]validClaim, error) {
	if len(claims) == 0 {
		return nil, nil
	}
	c.s.SetNow(c.clk.now())
	reg := ctl.candidates()
	members := c.s.Members(nil)
	named := make(map[PipeID]bool)
	valid := make([]validClaim, 0, len(claims))
	for _, claim := range claims {
		candidate := reg.candidate(claim.Candidate)
		if candidate.ID == "" {
			return nil, fmt.Errorf("%w: claimed candidate %q is not registered", ErrNoEligibleCandidate, claim.Candidate)
		}
		if len(claim.Pipes) == 0 {
			return nil, fmt.Errorf("%w: claim for candidate %q names no pipe", ErrInvalidConfig, candidate.ID)
		}
		pipes := make([]uint64, 0, len(claim.Pipes))
		for _, id := range claim.Pipes {
			if named[id] {
				return nil, fmt.Errorf("%w: pipe %d is claimed twice", ErrInvalidConfig, id)
			}
			named[id] = true
			pipes = append(pipes, uint64(id))
		}
		if err := candidate.matchesPipes(c, pipes); err != nil {
			return nil, err
		}
		if err := reg.claimable(c, previous, own, validClaim{candidate, pipes, claim.Keep}, members); err != nil {
			return nil, err
		}
		valid = append(valid, validClaim{candidate, pipes, claim.Keep})
	}
	return valid, nil
}

// matchesPipes checks the carrier and direction of each pipe against the
// candidate's registration.
func (c Candidate) matchesPipes(conn *Conn, pipes []uint64) error {
	directions := make([]Directions, 0, len(pipes))
	for _, id := range pipes {
		pd := conn.pipes.get(id)
		if pd == nil || conn.s.MemberOf(id) == 0 {
			return fmt.Errorf("%w: no pipe %d to claim for candidate %q", ErrUnknownMember, id, c.ID)
		}
		if actual := &pd.hc.io; actual.Carrier != c.Kind || actual.Variant != c.Variant {
			return fmt.Errorf("%w: candidate %q uses %v variant %q, pipe %d uses %v variant %q",
				ErrInvalidConfig, c.ID, c.Kind, c.Variant, id, actual.Carrier, actual.Variant)
		}
		directions = append(directions, Directions(conn.s.PipeDirections(id)))
	}
	if !c.matchesLayout(directions) {
		return fmt.Errorf("%w: the claimed pipes do not match the layout of candidate %q", ErrInvalidConfig, c.ID)
	}
	return nil
}

// matchesLayout reports whether pipes with these directions supply the
// candidate's layout one to one, in any order.
func (c Candidate) matchesLayout(directions []Directions) bool {
	layout := []byte(c.registeredLayout())
	actual := make([]byte, len(directions))
	for i, d := range directions {
		actual[i] = byte(d)
	}
	slices.Sort(layout)
	slices.Sort(actual)
	return slices.Equal(layout, actual)
}

// claimable checks the members that own pipes: already the one member
// claimed, which nothing changes, or unattributed, whole, in service and the
// host's.
func (r *candidateRegistry) claimable(c *Conn, previous, own *SessionControl, claim validClaim, members []core.MemberSnapshot) error {
	candidate, pipes := claim.candidate, claim.pipes
	owned, attributed := 0, false
	for _, m := range members {
		claimed := 0
		for _, id := range m.Pipes {
			if slices.Contains(pipes, id) {
				claimed++
			}
		}
		if claimed == 0 {
			continue
		}
		owned++
		if m.Candidate == string(candidate.ID) && claimed == len(m.Pipes) {
			attributed = true
			if _, keyed := attributionKey(c.s.CandidateIdentity(m.ID)); keyed && !r.indexedMember(c.s, MemberID(m.ID)) {
				return ErrStaleDecision
			}
			if claim.keep != m.Keep {
				if err := c.retainableLocked(m, own); err != nil {
					return err
				}
			}
			continue
		}
		switch {
		case m.Peer:
			return fmt.Errorf("%w: the peer joined member %d", ErrInvalidConfig, m.ID)
		case !m.Complete || m.Draining:
			return fmt.Errorf("%w: member %d is not confirmed and available", ErrInvalidConfig, m.ID)
		case claimed != len(m.Pipes):
			return fmt.Errorf("%w: the claim names only some pipes of member %d", ErrInvalidConfig, m.ID)
		case m.Candidate != "":
			return fmt.Errorf("%w: member %d already belongs to candidate %q", ErrInvalidConfig, m.ID, m.Candidate)
		case c.memberChangingLocked(m.ID, previous):
			return fmt.Errorf("%w: a capacity change holds member %d", ErrChangePending, m.ID)
		}
	}
	if attributed && owned != 1 {
		return fmt.Errorf("%w: the claim extends a member of candidate %q", ErrInvalidConfig, candidate.ID)
	}
	return nil
}

// memberChangingLocked reports whether an unfinished change added member id,
// and may roll it back, or will drain it. Withdrawing the changes of a
// binding cancels their drains but still rolls back what they added.
func (c *Conn) memberChangingLocked(id core.MemberID, withdrawn *SessionControl) bool {
	return slices.ContainsFunc(c.activeChanges(), func(tx *CapacityChange) bool {
		return tx.batch.Adds(id) || tx.batch.Drains(id) && (withdrawn == nil || tx.owner != withdrawn)
	})
}

// hostChangingLocked reports whether a capacity change of the host is unfinished.
func (c *Conn) hostChangingLocked() bool {
	return slices.ContainsFunc(c.activeChanges(), func(tx *CapacityChange) bool { return tx.owner == nil })
}

// applyClaimsLocked attributes validated claims and starts the feedback of
// their members. It cannot fail.
func (sc *SessionControl) applyClaimsLocked(claims []validClaim) {
	if len(claims) == 0 {
		return
	}
	claimed := make(map[core.MemberID]bool, len(claims))
	for _, claim := range claims {
		if m := claim.attribute(sc.c.s); m != nil {
			claimed[m.ID] = true
			if claim.keep {
				sc.withdrawDrainLocked(m.ID)
			}
		}
	}
	for _, m := range sc.c.s.Members(nil) {
		if claimed[m.ID] {
			sc.adoptMemberLocked(m)
		}
	}
}

// attribute makes the members that own the pipes one member of the candidate
// and binds it to the candidate's cache key, unless it already has one.
func (v validClaim) attribute(s *core.Session) *core.Member {
	m := s.ClaimMember(string(v.candidate.ID), v.keep, v.pipes)
	if m != nil && m.AttributionLayout == "" {
		v.candidate.recordAttribution(m)
	}
	return m
}
