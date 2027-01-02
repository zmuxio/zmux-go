package core

import (
	"math"
	"slices"
)

// CapacityLimits preserves zero for automatic LocalCarriers and
// PendingPeerJoins. Every check reads the limits in force, so an update
// applies at once.
type CapacityLimits struct {
	SteadyAttachments int
	JoinHeadroom      int
	LocalCarriers     int
	PendingPeerJoins  int
}

const (
	DefaultJoinHeadroom = 8
	// MaxAttachmentLimit allows a replay window twice its size. Comparisons add
	// twice the window to a protocol PipeID.
	MaxAttachmentLimit = min(math.MaxInt/2, (1<<62-1)/4)
)

func DefaultCapacityLimits() CapacityLimits {
	l, _ := (CapacityLimits{JoinHeadroom: DefaultJoinHeadroom}).Resolve()
	return l
}

func (l CapacityLimits) Resolve() (CapacityLimits, bool) {
	if l.SteadyAttachments == 0 {
		l.SteadyAttachments = 1
	}
	return l, l.Valid()
}

func (l CapacityLimits) validAttachments() bool {
	return l.SteadyAttachments > 0 && l.SteadyAttachments <= MaxAttachmentLimit &&
		l.JoinHeadroom >= 0 && l.JoinHeadroom <= MaxAttachmentLimit-l.SteadyAttachments
}

func (l CapacityLimits) Valid() bool {
	return l.validAttachments() && l.LocalCarriers >= 0 && l.PendingPeerJoins >= 0
}

// AttachmentLimit bounds the unretired attachments each end has joined.
func (l CapacityLimits) AttachmentLimit() int { return l.SteadyAttachments + l.JoinHeadroom }

// SessionPolicy describes policy state needed by the core. Host callbacks
// associated with it are installed by the driver under the same lock.
type SessionPolicy struct {
	StabilityHold Duration
	Topology      map[string]Directions
	Limits        CapacityLimits
	Revision      uint64
}

func (s *Session) SessionPolicy() SessionPolicy { return s.policy }

// CarrierLimit resolves automatic capacity. Attachments kept after the limit
// was lowered count too, or their repairs could get no carrier.
func (s *Session) CarrierLimit() int {
	if n := s.policy.Limits.LocalCarriers; n != 0 {
		return n
	}
	n := 0
	for _, p := range s.pipes {
		if p.mp == nil || !p.mp.retired {
			n++
		}
	}
	return 2 * max(s.policy.Limits.AttachmentLimit(), n)
}

// PeerJoinLimit resolves the automatic bound on unfinished peer Joins: every
// attachment the policy allows can be joining at once.
func (s *Session) PeerJoinLimit() int {
	if n := s.policy.Limits.PendingPeerJoins; n != 0 {
		return n
	}
	return max(DefaultMaxUnconfirmed, s.policy.Limits.AttachmentLimit())
}

func (s *Session) AuthGeneration() uint64 { return s.authGeneration }

func (s *Session) SetSessionPolicy(next SessionPolicy, revokeJoinAuthorization bool) error {
	if s.isClosing() {
		return s.err
	}
	if !next.Limits.Valid() {
		return ErrInvalid
	}
	if next.Revision <= s.policy.Revision {
		return ErrPolicyConflict
	}
	current := s.policy
	s.policy = next
	if revokeJoinAuthorization {
		s.authGeneration++
	}
	if s.multipathActive() {
		if next.Limits.SteadyAttachments < current.Limits.SteadyAttachments ||
			next.Limits.AttachmentLimit() < current.Limits.AttachmentLimit() {
			s.trimJoinReservations()
		}
		s.joinHoldChanged()
		for _, p := range s.pipes {
			s.applyMemberTopology(p)
			if next.StabilityHold != current.StabilityHold {
				s.syncPipeHealth(p)
			}
		}
		if revokeJoinAuthorization {
			s.revokePeerMembers(s.authGeneration)
		}
	}
	s.NotifyCapacity()
	return nil
}

// BeginPeerAuthorization bounds host authorization work before Claim. False
// means no slot is free: EndPeerAuthorization signals WatchCapacity.
// A slot is held until the callback exits, including after cancellation.
func (s *Session) BeginPeerAuthorization(pj *PeerJoin) bool {
	if pj.owner != s || pj.authorizing || s.isClosing() || s.authorizingPeers >= s.PeerJoinLimit() {
		return false
	}
	pj.authorizing = true
	s.authorizingPeers++
	s.NotifyCapacity()
	return true
}

func (s *Session) EndPeerAuthorization(pj *PeerJoin) {
	if pj.owner == s && pj.authorizing {
		pj.authorizing = false
		s.authorizingPeers--
		s.NotifyCapacity()
	}
}

func (s *Session) AuthorizingPeers() int { return s.authorizingPeers }

func (s *Session) PendingPeerJoins() int { return len(s.pendingPeers) }

func (s *Session) NotifyCapacity() {
	if s.capacitySeq < math.MaxUint64 {
		s.capacitySeq++
	}
	if s.capacityWatch != nil {
		close(s.capacityWatch)
		s.capacityWatch = nil
	}
}

// CapacitySeq counts the changes WatchCapacity announces.
func (s *Session) CapacitySeq() uint64 { return s.capacitySeq }

// WatchCapacity returns the channel that closes on the next NotifyCapacity.
func (s *Session) WatchCapacity() <-chan struct{} {
	if s.capacityWatch == nil {
		s.capacityWatch = make(chan struct{})
	}
	return s.capacityWatch
}

func (s *Session) ProtocolCapacity() (own, peer, reserved int) {
	if !s.multipathActive() {
		if s.role == RoleResponder {
			return 0, len(s.pipes), 0
		}
		return len(s.pipes), 0, 0
	}
	return s.ownGoing(), s.peerAttachments(), s.mp.reservedJoins
}

// Directions is the set of local directions required or provided.
type Directions uint8

const (
	DirectionSend Directions = 1 << iota
	DirectionReceive
	DirectionBoth = DirectionSend | DirectionReceive
)

// RequiredDirections reports the directions the session must keep covered.
func (*Session) RequiredDirections() Directions { return DirectionBoth }

// directionCoverage is what p covers: nothing while it is held.
func (s *Session) directionCoverage(p *Pipe) (covered, stable Directions) {
	if p.mp != nil && p.mp.keepaliveOnly() {
		return 0, 0 // a held attachment covers neither direction
	}
	return s.healthCoverage(p)
}

// healthCoverage is what p's health covers, whether or not it is held. When
// only ACKs on other pipes proved p's sending again, such as those a
// replacement brings, its receive side has to prove itself by new input.
func (s *Session) healthCoverage(p *Pipe) (covered, stable Directions) {
	h := s.pipeHealth(p)
	if !h.PeerAttached {
		return 0, 0
	}
	if h.Send.State == HealthUsable || h.Send.State == HealthUnknown {
		covered |= DirectionSend
		if h.Send.Settled {
			stable |= DirectionSend
		}
	}
	if h.Receive.State == HealthUsable || h.Receive.State == HealthUnknown {
		covered |= DirectionReceive
		if h.Receive.Settled {
			stable |= DirectionReceive
		}
	}
	if covered == DirectionBoth && p.mp != nil && p.mp.unheard {
		return DirectionSend, stable & DirectionSend
	}
	return covered, stable
}

func (s *Session) Coverage(except []uint64) (covered, stable Directions) {
	return s.coverage(func(p *Pipe) bool { return slices.Contains(except, p.id) })
}

func (s *Session) coverage(skip func(*Pipe) bool) (covered, stable Directions) {
	var heard bool
	for _, p := range s.pipes {
		if skip(p) {
			continue
		}
		directions, settled := s.directionCoverage(p)
		covered |= directions
		stable |= settled
		heard = heard || directions&DirectionReceive != 0 && (p.mp == nil || !p.mp.unheard)
	}
	// Service returns in both directions only with a pipe known to receive.
	if covered == DirectionBoth && !heard {
		return DirectionSend, stable & DirectionSend
	}
	return covered, stable
}

// DrainAttachments commits a batch after checking all participating
// attachments and coverage under the same owner.
func (s *Session) DrainAttachments(ids []uint64) error {
	return s.drainAttachments(ids, nil)
}

func (s *Session) drainAttachments(ids []uint64, admit func([]uint64) error) error {
	if s.isClosing() {
		return s.err
	}
	if !s.multipathActive() {
		return ErrNotNegotiated
	}
	for i, id := range ids {
		if slices.Contains(ids[:i], id) {
			return ErrInvalid
		}
		p := s.pipe(id)
		if p == nil || p.mp == nil || p.mp.retired {
			return ErrPipeGone
		}
	}
	if covered, _ := s.Coverage(ids); s.RequiredDirections()&^covered != 0 {
		return ErrNoDirectionCoverage
	}
	if admit != nil {
		if err := admit(ids); err != nil {
			return err
		}
	}
	for _, id := range ids {
		if err := s.removePipe(id, true); err != nil {
			return err
		}
	}
	return nil
}
