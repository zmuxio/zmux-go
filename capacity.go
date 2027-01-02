package zmux

import (
	"net"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// Directions is a set of local directions.
type Directions core.Directions

const (
	// Send is the local outbound direction.
	Send = Directions(core.DirectionSend)
	// Receive is the local inbound direction.
	Receive = Directions(core.DirectionReceive)
	// Both includes both local directions.
	Both = Directions(core.DirectionBoth)
)

// CapacitySnapshot reports the session's locally enforced capacity and
// directional coverage. It is part of a ConnSnapshot; Membership.Changed tells when to
// look again.
type CapacitySnapshot struct {
	BindingGeneration, TargetRevision uint64
	Members                           []MemberSnapshot
	// Limits reports effective values. Edit Membership.SessionPolicy to retain automatic limits.
	Limits         CapacityLimits
	Openers        int
	Observed       uint64
	PolicyRevision uint64
	AuthGeneration uint64
	// AttachmentLimit is SteadyAttachments + JoinHeadroom in force. It bounds
	// OwnAttachments and PeerAttachments separately.
	AttachmentLimit int
	OwnAttachments  int
	PeerAttachments int
	// PeerRetryAt is when the next join may start after the peer refused
	// one for its own limits; zero when nothing has to wait.
	PeerRetryAt          time.Time
	Reserved             int
	LocalCarriers        int
	PendingPeerJoins     int
	AuthorizingPeerJoins int
	// Held counts the held attachments (PipeUpdate.Hold), which cover no
	// direction.
	Held     int
	Required Directions
	Covered  Directions
	Stable   Directions
}

// MemberSnapshot is one member. The statistics of its pipes have the
// measurements: those with its MemberID in ConnSnapshot.Pipes.
type MemberSnapshot struct {
	JoinedAt                  time.Time
	Candidate                 CandidateID
	Pipes                     []PipeID
	ID                        MemberID
	Attachments               int
	Held                      int  // held attachments: they keep their slot and cover nothing
	Kept                      bool // only the host retires it (MemberClaim.Keep)
	Rotate                    bool
	Expected, Covered, Stable Directions
	Complete, Draining        bool
}

// Changed returns a channel that closes at the next change of what
// ConnSnapshot.Capacity describes. To miss nothing, take the channel first, then
// the snapshot, then wait:
//
//	for {
//		changed := conn.Membership().Changed()
//		conn.Snapshot(&now)
//		// Use now.Capacity.
//		select {
//		case <-changed:
//		case <-conn.Done():
//			return
//		}
//	}
//
// It closes when a pipe or a member is added, confirmed, drained or removed, when
// the health or the hold of a pipe changes, when attempts to add pipes start, end
// or are refused, when a policy or a target takes effect, when new key material
// comes into use, and when evidence that a ReplaceIntent can rest on is withdrawn
// or renewed. Traffic alone does not close it. One channel can stand for several
// changes, and a change can leave the snapshot as it was.
//
// The start of closing closes it once, and so does the end of the session. Only
// Conn.Done tells that the session has ended: a snapshot tells how it was at its
// moment, and can show the end shortly before. A channel taken from then on
// closes together with Conn.Done.
func (view Membership) Changed() (changed <-chan struct{}) {
	c := view.c
	if !c.ok() {
		return closedDone
	}
	c.peek(func() { changed = c.changedLocked() })
	return changed
}

func (c *Conn) changedLocked() <-chan struct{} {
	if c.s.EndedAt() != 0 {
		return c.side.finished()
	}
	return c.s.WatchCapacity()
}

// MemberOf resolves a currently indexed PipeID to its whole member.
func (view Membership) MemberOf(pipe PipeID) (MemberID, error) {
	c := view.c
	if !c.ok() {
		return 0, net.ErrClosed
	}
	var id MemberID
	c.peek(func() { id = MemberID(c.s.MemberOf(uint64(pipe))) })
	if id == 0 {
		return 0, ErrUnknownMember
	}
	return id, nil
}

func (c *Conn) capacityLocked() (v CapacitySnapshot) {
	c.readCapacityLocked(&v, c.clk.now())
	return v
}

// readCapacityLocked overwrites v and reuses its slices.
func (c *Conn) readCapacityLocked(v *CapacitySnapshot, at core.Time) {
	c.s.SetNow(at) // the clock otherwise advances only on events
	members, headroom := v.Members[:0], v.Limits.JoinHeadroom
	*v = CapacitySnapshot{}
	if c.control != nil {
		v.BindingGeneration, v.TargetRevision = c.control.view.BindingGeneration, c.control.target.Revision
	}
	p := c.s.SessionPolicy()
	v.Observed = c.s.CapacitySeq()
	v.PolicyRevision, v.AuthGeneration = p.Revision, c.s.AuthGeneration()
	v.Required = Directions(c.s.RequiredDirections())
	covered, stable := c.s.Coverage(nil)
	v.Covered, v.Stable = Directions(covered), Directions(stable)
	v.Held = c.s.HeldAttachments()
	v.OwnAttachments, v.PeerAttachments, v.Reserved = c.s.ProtocolCapacity()
	v.AttachmentLimit = p.Limits.AttachmentLimit()
	if now := c.s.Now(); c.s.JoinBackoffLeft(now) > 0 {
		v.PeerRetryAt = c.clk.wall(now.Add(c.s.JoinBackoffLeft(now)))
	}
	v.LocalCarriers = c.s.CarrierCount()
	v.Openers = c.s.Openers()
	v.PendingPeerJoins = c.s.PendingPeerJoins()
	v.AuthorizingPeerJoins = c.s.AuthorizingPeers()
	if headroom == nil || *headroom != p.Limits.JoinHeadroom {
		headroom = new(p.Limits.JoinHeadroom)
	}
	v.Limits = CapacityLimits{
		SteadyAttachments: p.Limits.SteadyAttachments,
		JoinHeadroom:      headroom,
		LocalCarriers:     c.s.CarrierLimit(),
		PendingPeerJoins:  c.s.PeerJoinLimit(),
	}
	w := c.snapshotWorkLocked()
	w.members = forgetRest(c.s.Members(w.members[:0]))
	members = slices.Grow(members, len(w.members))
	for i := range w.members {
		member := &w.members[i]
		members = members[:i+1]
		pipes := slices.Grow(members[i].Pipes[:0], len(member.Pipes))
		for _, id := range member.Pipes {
			pipes = append(pipes, PipeID(id))
		}
		members[i] = MemberSnapshot{Kept: member.Keep, Rotate: member.Rotate, ID: MemberID(member.ID), Candidate: CandidateID(member.Candidate),
			Expected: Directions(member.Expected), Covered: Directions(member.Covered), Stable: Directions(member.Stable),
			Complete: member.Complete, Draining: member.Draining, Attachments: member.Attachments, Held: member.Held,
			JoinedAt: c.clk.wall(member.JoinedAt), Pipes: pipes}
	}
	v.Members = forgetRest(members)
}

func (x Directions) String() string { return core.Directions(x).String() }
