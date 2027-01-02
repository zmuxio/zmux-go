package zmux

import (
	"cmp"
	"fmt"
	"net"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// CapacityLimits bounds local attachment, carrier and peer Join work.
type CapacityLimits struct {
	// JoinHeadroom defaults to eight. An explicit zero disables headroom.
	JoinHeadroom *int
	// SteadyAttachments defaults to one. Multipath is offered above one,
	// so start with at least two to add pipes later. Raising it makes room
	// for more pipes; the application dials and adds them.
	SteadyAttachments int
	// LocalCarriers defaults to twice the attachment limit, or twice
	// the unretired attachments of both ends while they exceed it. A value
	// set here stays as it is when SteadyAttachments changes.
	LocalCarriers int
	// PendingPeerJoins bounds the peer's Joins that wait for confirmation,
	// and the AuthorizeJoin calls in progress; a further Join waits for a
	// call to end within its join timeout. It defaults to
	// SteadyAttachments + JoinHeadroom, at least four.
	PendingPeerJoins int
}

func (l CapacityLimits) resolve() (core.CapacityLimits, error) {
	r := core.CapacityLimits{
		SteadyAttachments: l.SteadyAttachments,
		JoinHeadroom:      core.DefaultJoinHeadroom,
		LocalCarriers:     l.LocalCarriers,
		PendingPeerJoins:  l.PendingPeerJoins,
	}
	if l.JoinHeadroom != nil {
		r.JoinHeadroom = *l.JoinHeadroom
	}
	r, ok := r.Resolve()
	if !ok {
		return r, l.invalidLimit(r)
	}
	return r, nil
}

func (l CapacityLimits) invalidLimit(r core.CapacityLimits) error {
	switch {
	case l.SteadyAttachments < 0 || l.SteadyAttachments > core.MaxAttachmentLimit:
		return configRange("SteadyAttachments", l.SteadyAttachments, core.MaxAttachmentLimit)
	case r.JoinHeadroom < 0 || r.JoinHeadroom > core.MaxAttachmentLimit-r.SteadyAttachments:
		return configRange("JoinHeadroom", r.JoinHeadroom, core.MaxAttachmentLimit-r.SteadyAttachments)
	case l.LocalCarriers < 0:
		return configNonnegative("LocalCarriers", l.LocalCarriers)
	default:
		return configNonnegative("PendingPeerJoins", l.PendingPeerJoins)
	}
}

// CandidateRule constrains the local directions of a registered candidate.
type CandidateRule struct {
	ID    CandidateID
	Allow Directions
}

// SessionPolicy declares the host's local capacity and Join authorization.
type SessionPolicy struct {
	StabilityPolicy StabilityPolicy
	AuthorizeJoin   JoinAuthorizer
	Topology        []CandidateRule
	Limits          CapacityLimits
	Revision        uint64
	// RevokeJoinAuthorization advances the authorization generation and revokes
	// previously authorized inbound members when this policy is committed.
	RevokeJoinAuthorization bool
}

func (p SessionPolicy) resolve(path string) (core.SessionPolicy, error) {
	limits, err := p.Limits.resolve()
	r := core.SessionPolicy{Revision: p.Revision, Limits: limits}
	if err != nil {
		if path == "SessionPolicy" {
			path += ".Limits"
		}
		return r, fmt.Errorf("%s.%w", path, err)
	}
	hold, set := p.StabilityPolicy.HoldFor.get()
	if hold < 0 {
		return r, configNonnegative(path+".StabilityPolicy.HoldFor", hold)
	}
	r.StabilityHold = core.Duration(hold)
	if set && hold == 0 {
		r.StabilityHold = -1
	}
	if len(p.Topology) > 0 {
		r.Topology = make(map[string]core.Directions, len(p.Topology))
	}
	for i, rule := range p.Topology {
		_, duplicate := r.Topology[string(rule.ID)]
		if rule.ID == "" || duplicate || rule.Allow&^Both != 0 {
			return r, fmt.Errorf("%w: %s.Topology[%d]: use a unique nonempty ID and Allow in [0, %d] (got %d)", ErrInvalidConfig, path, i, Both, rule.Allow)
		}
		r.Topology[string(rule.ID)] = core.Directions(rule.Allow)
	}
	return r, nil
}

// SetSessionPolicy applies a newer local policy revision. The authorizer
// applies to subsequent Joins. RevokeJoinAuthorization also invalidates
// earlier authorizations at Claim and confirmation.
func (view Membership) SetSessionPolicy(policy SessionPolicy) error {
	c := view.c
	if !c.ok() {
		return net.ErrClosed
	}
	next, err := policy.resolve("SessionPolicy")
	if err != nil {
		return err
	}
	return lockedError(c, func() error {
		if c.closing {
			return c.errLocked()
		}
		c.s.SetNow(c.clk.now())
		if err := c.s.SetSessionPolicy(next, policy.RevokeJoinAuthorization); err != nil {
			return apiErr(err)
		}
		c.authorizeJoin = policy.AuthorizeJoin
		var cause error
		if policy.RevokeJoinAuthorization {
			cause = ErrJoinAuthorizationChanged
		}
		for len(c.activeChanges()) != 0 {
			c.activeChanges()[0].cancelWithCauseLocked(cause)
		}
		return nil
	})
}

func (m *MultipathConfig) policy() SessionPolicy {
	return SessionPolicy{StabilityPolicy: m.StabilityPolicy, AuthorizeJoin: m.AuthorizeJoin, Topology: m.Topology, Revision: m.Revision,
		Limits: CapacityLimits{JoinHeadroom: m.JoinHeadroom, SteadyAttachments: m.SteadyAttachments, LocalCarriers: m.LocalCarriers, PendingPeerJoins: m.PendingPeerJoins}}
}

// SessionPolicy returns the active revision. Revocation is a one-time action.
func (view Membership) SessionPolicy() SessionPolicy {
	c := view.c
	if !c.ok() {
		return SessionPolicy{}
	}
	return lockedValue(c, func() SessionPolicy {
		p := c.s.SessionPolicy()
		l := p.Limits
		out := SessionPolicy{Revision: p.Revision, AuthorizeJoin: c.authorizeJoin, Limits: CapacityLimits{SteadyAttachments: l.SteadyAttachments, JoinHeadroom: &l.JoinHeadroom, LocalCarriers: l.LocalCarriers, PendingPeerJoins: l.PendingPeerJoins}}
		if p.StabilityHold != 0 {
			out.StabilityPolicy.HoldFor = Set(max(0, time.Duration(p.StabilityHold)))
		}
		for id, allow := range p.Topology {
			out.Topology = append(out.Topology, CandidateRule{ID: CandidateID(id), Allow: Directions(allow)})
		}
		slices.SortFunc(out.Topology, func(a, b CandidateRule) int { return cmp.Compare(a.ID, b.ID) })
		return out
	})
}
