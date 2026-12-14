package zmux

import (
	"fmt"
	"net"

	"github.com/zmuxio/zmux-go/internal/core"
)

// CapacityLimits bounds local attachment, carrier and peer Join work.
type CapacityLimits struct {
	// JoinHeadroom defaults to eight. An explicit zero disables headroom.
	JoinHeadroom *int
	// SteadyAttachments defaults to one. Multipath is offered above one.
	SteadyAttachments int
	// LocalCarriers defaults to twice the initial attachment envelope.
	LocalCarriers int
	// PendingPeerJoins defaults to four.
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
		return r, fmt.Errorf("%w: invalid CapacityLimits", ErrInvalidConfig)
	}
	return r, nil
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

func (p SessionPolicy) resolve() (core.SessionPolicy, error) {
	limits, err := p.Limits.resolve()
	r := core.SessionPolicy{Revision: p.Revision, Limits: limits}
	if err != nil {
		return r, err
	}
	hold, set := p.StabilityPolicy.HoldFor.get()
	if hold < 0 {
		return r, fmt.Errorf("%w: negative StabilityPolicy.HoldFor", ErrInvalidConfig)
	}
	r.StabilityHold = core.Duration(hold)
	if set && hold == 0 {
		r.StabilityHold = -1
	}
	if len(p.Topology) > 0 {
		r.Topology = make(map[string]core.Directions, len(p.Topology))
	}
	for _, rule := range p.Topology {
		_, duplicate := r.Topology[string(rule.ID)]
		if rule.ID == "" || duplicate || rule.Allow&^Both != 0 {
			return r, fmt.Errorf("%w: invalid candidate topology", ErrInvalidConfig)
		}
		r.Topology[string(rule.ID)] = rule.Allow
	}
	return r, nil
}

// SetSessionPolicy applies a newer local policy revision. The authorizer
// applies to subsequent Joins. RevokeJoinAuthorization also invalidates
// earlier authorizations at Claim and confirmation.
func (c *Conn) SetSessionPolicy(policy SessionPolicy) error {
	if c == nil {
		return net.ErrClosed
	}
	next, err := policy.resolve()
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
