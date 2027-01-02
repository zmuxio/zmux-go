package core

import (
	"errors"
	"fmt"
	"math"
	"slices"
)

var (
	ErrCapacityBlocked   = errors.New("zmux: blocked_capacity")
	ErrChangePending     = errors.New("zmux: settle_pending")
	ErrUnknownMember     = errors.New("zmux: unknown_member")
	ErrCandidateExcluded = errors.New("zmux: candidate_excluded")
	// ErrChangeUnconfirmed is a pending change whose added member is not
	// yet confirmed: an attachment is missing or a direction uncovered.
	ErrChangeUnconfirmed = fmt.Errorf("%w: confirmation", ErrChangePending)
)

type ChangeMember struct {
	Candidate   string
	Directions  Directions
	Attachments int
}

type CapacityBatch struct {
	s        *Session
	reserved []*JoinReservation
	plans    []ChangeMember
	added    []*Member
	drain    []MemberID
	revision uint64
	minEpoch uint64
	finished bool
	recovery bool
}

func (s *Session) BeginCapacityBatch(revision, minEpoch uint64, deadline Time, add []ChangeMember, drain []MemberID) (*CapacityBatch, error) {
	return s.beginCapacityBatch(revision, minEpoch, deadline, add, drain, false)
}

func (s *Session) beginCapacityBatch(revision, minEpoch uint64, deadline Time, add []ChangeMember, drain []MemberID, recovery bool) (*CapacityBatch, error) {
	if s.isClosing() {
		return nil, s.err
	}
	if !s.multipathActive() {
		return nil, ErrNotNegotiated
	}
	if revision != s.policy.Revision {
		return nil, ErrPolicyConflict
	}
	if s.now >= deadline || deadline == Never && !recovery {
		return nil, ErrJoinTimeout
	}
	for i, id := range drain {
		m := s.member(id)
		if m == nil {
			return nil, ErrUnknownMember
		}
		if m.batch != nil || slices.Contains(drain[:i], id) {
			return nil, ErrCapacityBlocked
		}
	}
	count := 0
	var directions Directions
	for _, plan := range add {
		if plan.Attachments <= 0 || plan.Directions == 0 || plan.Directions&^DirectionBoth != 0 || plan.Attachments > math.MaxInt-count {
			return nil, ErrInvalid
		}
		if !s.CandidateAllowed(plan.Candidate, plan.Directions) {
			return nil, ErrCandidateExcluded
		}
		count += plan.Attachments
		directions |= plan.Directions
	}
	if count != 0 {
		covered, _ := s.Coverage(nil)
		if err := s.allowCapacityBatch(count, directions, s.drainedJoins(drain), s.RequiredDirections()&^covered); err != nil {
			return nil, err
		}
	}
	b := &CapacityBatch{s: s, plans: slices.Clone(add), drain: slices.Clone(drain), added: make([]*Member, len(add)),
		reserved: make([]*JoinReservation, len(add)), revision: revision, minEpoch: minEpoch, recovery: recovery}
	for i, plan := range add {
		b.reserved[i] = s.reserveJoins(plan.Attachments)
	}
	for _, id := range drain {
		s.member(id).batch = b
	}
	s.NotifyCapacity()
	return b, nil
}

// ReplacementJoinRoom is the number of local attachments a replacement
// batch draining drain may add now: the rule BeginCapacityBatch applies.
func (s *Session) ReplacementJoinRoom(drain []MemberID) int {
	if !s.multipathActive() {
		return 0
	}
	return s.replacementRoom(s.drainedJoins(drain))
}

// drainedJoins counts the drained members' attachments that still hold a
// steady slot: only those return one when the members retire. Unknown
// members count nothing.
func (s *Session) drainedJoins(drain []MemberID) int {
	n := 0
	for _, id := range drain {
		if m := s.member(id); m != nil {
			for _, p := range m.pipes {
				if p.mp.holdsSteadySlot() {
					n++
				}
			}
		}
	}
	return n
}

// replacementRoom is the single rule for replacement capacity. A
// replacement first takes free steady slots, then the slots its drained
// local attachments will return; JoinHeadroom bounds only what coexists
// beyond the steady quota, through the join cap.
func (s *Session) replacementRoom(removing int) int {
	m := s.mp
	steadyRoom := s.maintenanceJoinRoom() - m.reservedJoins
	return max(0, min(max(steadyRoom, 0)+removing, s.localJoinRoom()))
}

func (s *Session) allowCapacityBatch(n int, directions Directions, removing int, need Directions) error {
	m := s.mp
	if m.keysPending {
		return s.joinPendingErr()
	}
	if s.now < m.backoffUntil {
		return ErrCapacityBlocked
	}
	room := s.localJoinRoom()
	if directions&need == 0 && min(n, room) > s.replacementRoom(removing) {
		return ErrCapacityBlocked
	}
	if n > room {
		// A reduced cap leaves no free slots, but one-for-one changes
		// can still use each distinct eligible target exactly once.
		_, slots := s.replacementSlots(true, directions)
		if n > room+slots {
			return ErrCapacityBlocked
		}
	}
	return nil
}

// Valid does not read the clock: the batch deadline is the host's
// deadline verdict, which commits a batch committable when it runs and
// otherwise cancels it. A commit before that verdict succeeds whenever
// the batch is committable.
func (b *CapacityBatch) Valid() error {
	switch {
	case b.finished:
		return ErrTooLate
	case b.s.isClosing():
		return b.s.err
	case b.revision != b.s.policy.Revision:
		return ErrPolicyConflict
	}
	return nil
}

func (b *CapacityBatch) StartMember(index int) (*Member, *JoinReservation, error) {
	if err := b.Valid(); err != nil {
		return nil, nil, err
	}
	if index < 0 || index >= len(b.plans) || b.added[index] != nil {
		return nil, nil, ErrInvalid
	}
	if b.reserved[index].remaining == 0 {
		return nil, nil, ErrCapacityBlocked
	}
	if b.s.Epoch() < b.minEpoch {
		return nil, nil, ErrChangePending
	}
	plan := b.plans[index]
	m := b.s.NewMember(plan.Candidate, plan.Directions, plan.Attachments)
	if m == nil {
		return nil, nil, ErrCapacityBlocked
	}
	b.added[index] = m
	return m, b.reserved[index], nil
}

// BeginRecoveryBatch opens one logical member transaction. Alternatives
// reserve their concrete layout only when the owner grants an attempt.
func (s *Session) BeginRecoveryBatch(revision uint64) (*CapacityBatch, error) {
	return s.beginCapacityBatch(revision, 0, Never, nil, nil, true)
}

// RecoveryNeed excludes all provisional members of this transaction. A
// partial confirmation cannot hide work from another alternative. Nor does a
// pipe count that a join of this transaction replaces: the peer may have
// retired it already, and without the join neither would be left.
func (b *CapacityBatch) RecoveryNeed() Directions {
	var replaced []uint64
	for _, p := range b.s.pipes {
		if p.member != nil && p.member.batch == b && p.mp.replace != 0 {
			replaced = append(replaced, p.mp.replace-1)
		}
	}
	covered, _ := b.s.coverage(func(p *Pipe) bool {
		return p.member != nil && p.member.batch == b || slices.Contains(replaced, p.id)
	})
	return b.s.RequiredDirections() &^ covered
}

func (b *CapacityBatch) StartAlternative(plan ChangeMember) (*Member, *JoinReservation, error) {
	if !b.recovery || plan.Attachments <= 0 || plan.Directions == 0 || plan.Directions&^DirectionBoth != 0 {
		return nil, nil, ErrInvalid
	}
	if err := b.Valid(); err != nil {
		return nil, nil, err
	}
	if !b.s.CandidateAllowed(plan.Candidate, plan.Directions) {
		return nil, nil, ErrCandidateExcluded
	}
	if err := b.s.allowCapacityBatch(plan.Attachments, plan.Directions, 0, b.RecoveryNeed()); err != nil {
		return nil, nil, err
	}
	m := b.s.NewMember(plan.Candidate, plan.Directions, plan.Attachments)
	if m == nil {
		return nil, nil, ErrCapacityBlocked
	}
	r := b.s.reserveJoins(plan.Attachments)
	m.batch = b
	b.added, b.reserved = append(b.added, m), append(b.reserved, r)
	return m, r, nil
}

func (b *CapacityBatch) releaseAlternative(m *Member) {
	m.batch = nil
	i := slices.Index(b.added, m)
	b.s.ReleaseJoins(b.reserved[i])
	b.added = slices.Delete(b.added, i, i+1)
	b.reserved = slices.Delete(b.reserved, i, i+1)
}

func (b *CapacityBatch) DiscardAlternative(m *Member) {
	if m.batch == b {
		b.releaseAlternative(m)
		b.s.RollbackMember(m)
	}
}

// CommitAlternative makes the confirmed member's directions available to
// the rest of the transaction. Other provisional layouts retain their slots.
func (b *CapacityBatch) CommitAlternative(m *Member) error {
	if !b.recovery || m.batch != b {
		return ErrInvalid
	}
	if err := b.Valid(); err != nil {
		return err
	}
	if err := b.s.memberReady(m, false); err != nil {
		return err
	}
	b.releaseAlternative(m)
	return nil
}

// FinishRecovery closes a transaction after all remaining alternatives
// have been resolved under the same owner.
func (b *CapacityBatch) FinishRecovery() {
	if !b.recovery || len(b.added) != 0 {
		panic("zmux: recovery transaction still holds alternatives")
	}
	b.finish()
}

func (b *CapacityBatch) Commit() ([]MemberID, error) {
	return b.CommitWithRetirement(nil)
}

// CommitWithRetirement admits host cleanup after validating the complete drain.
func (b *CapacityBatch) CommitWithRetirement(admit func([]uint64) error) ([]MemberID, error) {
	if err := b.Valid(); err != nil {
		return nil, err
	}
	if b.recovery {
		return nil, ErrChangePending
	}
	// A drained member that left the session meanwhile (its attachments
	// failed or were aborted) is already retired: the batch's goal for it
	// is met. Failing the batch would roll back the replacement that
	// covers its slot, a make-before-break inversion.
	var pipes []uint64
	draining := make([]MemberID, 0, len(b.drain))
	for _, id := range b.drain {
		var ok bool
		if pipes, ok = b.s.MemberPipes(id, pipes); ok {
			draining = append(draining, id)
		}
	}
	if b.s.Epoch() < b.minEpoch {
		return nil, ErrChangePending
	}
	var pending error
	for _, m := range b.added {
		if b.s.memberLost(m) {
			return nil, ErrUnknownMember
		}
		// Only a batch that still drains needs settled replacements.
		// An unconfirmed member names the wait over an unstable one.
		if err := b.s.memberReady(m, len(draining) != 0); err != nil && !errors.Is(pending, ErrChangeUnconfirmed) {
			pending = err
		}
	}
	if pending != nil {
		return nil, pending
	}
	if len(pipes) != 0 {
		if err := b.s.drainAttachments(pipes, admit); err != nil {
			return nil, err
		}
	}
	b.finish()
	return draining, nil
}

// Adds reports whether member id was added by b, which may still roll it back.
func (b *CapacityBatch) Adds(id MemberID) bool {
	return slices.ContainsFunc(b.added, func(m *Member) bool { return m != nil && m.ID == id })
}

// Drains reports whether b drains member id when it commits.
func (b *CapacityBatch) Drains(id MemberID) bool { return slices.Contains(b.drain, id) }

// memberLost reports that a member can never become ready: it was
// forgotten, or one of its attachments failed or retired. A batch holding
// it then ends at once instead of waiting for its deadline.
func (s *Session) memberLost(m *Member) bool {
	if s.member(m.ID) != m {
		return true
	}
	for _, p := range m.pipes {
		if p.retired() || p.mp != nil && !p.mp.alive() {
			return true
		}
	}
	return false
}

// memberReady reports what m still waits for: ErrChangeUnconfirmed while
// an attachment is missing or a direction uncovered, ErrChangePending
// while, with requireStable, a covered direction is not yet stable.
func (s *Session) memberReady(m *Member, requireStable bool) error {
	if m == nil {
		return ErrChangeUnconfirmed
	}
	var err error
	if len(m.pipes) != m.Attachments {
		err = ErrChangeUnconfirmed
	}
	for _, p := range m.pipes {
		covered, stable := s.directionCoverage(p)
		expected := directionsOf(p.in != nil, p.out != nil)
		switch {
		case covered != expected:
			err = ErrChangeUnconfirmed
		case requireStable && stable != expected:
			if err == nil {
				err = ErrChangePending
			}
		default:
			continue
		}
		s.ObserveStability(p.id)
	}
	return err
}

func (b *CapacityBatch) Cancel() {
	if b.finished {
		return
	}
	b.finish()
	if b.recovery {
		for len(b.added) > 0 {
			b.DiscardAlternative(b.added[len(b.added)-1])
		}
	} else {
		for _, m := range b.added {
			b.s.RollbackMember(m)
		}
	}
}

func (b *CapacityBatch) finish() {
	b.finished = true
	for _, r := range b.reserved {
		b.s.ReleaseJoins(r)
	}
	for _, id := range b.drain {
		if m := b.s.member(id); m != nil && m.batch == b {
			m.batch = nil
		}
	}
	b.s.NotifyCapacity()
}

func (s *Session) RollbackMember(m *Member) {
	if m == nil {
		return
	}
	for _, p := range slices.Clone(m.pipes) {
		var except = [1]uint64{p.id}
		covered, _ := s.directionCoverage(p)
		remaining, _ := s.Coverage(except[:])
		if covered&^remaining == 0 {
			_ = s.removePipe(p.id, covered != 0 || !s.pipeHealth(p).PeerAttached)
		}
	}
	s.ForgetEmptyMember(m)
}
