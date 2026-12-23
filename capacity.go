package zmux

import (
	"net"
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
// directional coverage. Changed closes on the next capacity commit.
type CapacitySnapshot struct {
	BindingGeneration, TargetRevision uint64
	Changed                           <-chan struct{}
	Members                           []MemberSnapshot
	// Limits reports effective values. Edit Membership.SessionPolicy to retain automatic limits.
	Limits               CapacityLimits
	Openers              int
	Observed             uint64
	PolicyRevision       uint64
	AuthGeneration       uint64
	Envelope             int
	OwnAttachments       int
	PeerAttachments      int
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

// Capacity atomically observes capacity and subscribes to changes future
// callers can use to refresh that snapshot.
func (view Membership) Capacity() (CapacitySnapshot, error) {
	c := view.c
	var v CapacitySnapshot
	if !c.ok() {
		return v, net.ErrClosed
	}
	var err error
	fault := c.drive(func() bool {
		if c.closing {
			err = c.errLocked()
		} else {
			v = c.capacityLocked()
		}
		return false
	})
	if fault != nil {
		return CapacitySnapshot{}, fault
	}
	return v, err
}

// MemberSnapshot projects the core membership and directional evidence.
type MemberSnapshot struct {
	Paths                     []AttachmentQuality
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

func (c *Conn) capacityLocked() CapacitySnapshot {
	// Required: quality expiry is judged against the session clock, which
	// otherwise advances only on events. SetNow is monotonic and moves it
	// only to the present.
	c.s.SetNow(c.clk.now())
	var v CapacitySnapshot
	if c.control != nil {
		v.BindingGeneration, v.TargetRevision = c.control.view.BindingGeneration, c.control.target.Revision
	}
	p := c.s.SessionPolicy()
	v.Observed, v.Changed = c.s.WatchCapacity()
	v.PolicyRevision, v.AuthGeneration = p.Revision, c.s.AuthGeneration()
	v.Required = Directions(c.s.RequiredDirections())
	covered, stable := c.s.Coverage(nil)
	v.Covered, v.Stable = Directions(covered), Directions(stable)
	v.Held = c.s.HeldAttachments()
	v.OwnAttachments, v.PeerAttachments, v.Reserved, v.Envelope = c.s.ProtocolCapacity()
	v.LocalCarriers = c.s.CarrierCount()
	v.Openers = c.s.Openers()
	v.PendingPeerJoins = c.s.PendingPeerJoins()
	v.AuthorizingPeerJoins = c.s.AuthorizingPeers()
	v.Limits = CapacityLimits{
		SteadyAttachments: p.Limits.SteadyAttachments,
		JoinHeadroom:      new(p.Limits.JoinHeadroom),
		LocalCarriers:     c.s.CarrierLimit(),
		PendingPeerJoins:  p.Limits.PendingPeerJoins,
	}
	physical := directionLossView{local: make(map[CarrierID]*CarrierLoss), peer: c.s.ReceiveCarrierLosses()}
	for _, member := range c.s.Members(nil) {
		m := MemberSnapshot{Kept: member.Keep, Rotate: member.Rotate, ID: MemberID(member.ID), Candidate: CandidateID(member.Candidate),
			Expected: Directions(member.Expected), Covered: Directions(member.Covered), Stable: Directions(member.Stable),
			Complete: member.Complete, Draining: member.Draining, Attachments: member.Attachments, Held: member.Held,
			JoinedAt: c.clk.wall(member.JoinedAt), Pipes: make([]PipeID, len(member.Pipes))}
		for i, id := range member.Pipes {
			m.Pipes[i] = PipeID(id)
			m.Paths = append(m.Paths, c.attachmentQualityLocked(m.ID, PipeID(id), &physical))
		}
		v.Members = append(v.Members, m)
	}
	return v
}

func (x Directions) String() string { return core.Directions(x).String() }
