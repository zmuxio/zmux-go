package core

import (
	"bytes"
	"errors"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/zmuxio/zmux-go/internal/wire"
)

// ErrMemoryBudget reports work that cannot be admitted by a memory budget.
var ErrMemoryBudget = errors.New("zmux: memory budget exhausted")

const (
	// One logical byte and one byte of backing slack. nextReceiveCredit
	// debits live storage before making the remainder available as credit.
	receiveCreditCost = 2
	// A backing being published and one packed destination can coexist.
	receiveWorkingSpace = 2 * RecvBlockSize
	// A read can hand off a full backing while the advertised receive
	// window remains available to the peer.
	receiveLoanFloor = RecvBlockSize
	// A second carrier can authenticate and start while receive credit and
	// writes are using the rest of the budget.
	joinFlightSpace = 3 * RecvBlockSize
	// A full small-direction write can proceed independently of MAX_DATA.
	sendWorkingSpace = (smallHeld / blockSize) * sendBlockCharge
	// Open streams keep their index for as long as they live. They get a
	// workspace of their own, so that idle ones never hold up a write.
	openWorkingSpace = 2 * sendBlockCharge
	// An implicit peer open allocates a Stream, a map entry and accept-queue
	// storage. Reserve the fixed send index too, so an incoming open
	// never depends on a later grant. Larger tables pay separately.
	receiveSlotCost = directionIndexCost
)

// A multipath direction may materialize its ACK index alongside the
// send queue. Plain sessions cannot use that side storage.
func (c *sessionSettings) slotCost() uint64 {
	if c.Local.Has&wire.HasMultipath != 0 {
		return receiveSlotCost + multipathIndexCost
	}
	return receiveSlotCost
}

func (c *Config) receiveOverhead() uint64 {
	fixed := uint64(receiveWorkingSpace + receiveLoanFloor + sendWorkingSpace + openWorkingSpace)
	if c.Local.Has&wire.HasMultipath != 0 {
		fixed += joinFlightSpace + uint64(historyFloor)
	}
	return fixed
}

// ReserveReceive funds the initial connection window and the first
// MAX_STREAMS grants before any transport parameters can leave.
func (c *Config) ReserveReceive() error { return c.reserveReceive(false) }

// ReserveOffer is ReserveReceive for parameters sent before the peer is
// known to start a session. An offer fits in half of the room left after
// deducting what other offers hold. Offers together then never hold more
// than they leave to identified work. ConfirmOffer ends the restriction.
func (c *Config) ReserveOffer() error { return c.reserveReceive(true) }

// ConfirmOffer turns an offer's grant into an ordinary session grant.
func (c *Config) ConfirmOffer() {
	if c.offerHold != 0 {
		b := c.Budget
		b.mu.Lock()
		b.offers -= c.offerHold
		b.mu.Unlock()
		c.offerHold = 0
	}
}

func (c *Config) reserveReceive(offer bool) error {
	if c.receiveHold != 0 {
		return nil // reserved once, when the session was prepared
	}
	c.InitBudget()
	b := c.Budget
	b.mu.Lock()
	defer b.unlock()
	overhead := c.receiveOverhead()
	room := b.roomWithSpare(0)
	if offer && b.Limit() != UnlimitedBudget {
		room = (room - min(room, b.offers)) / 2
	}
	if room < overhead {
		return ErrMemoryBudget
	}
	v, ok := c.requestedAdmission().fit(room-overhead, c.slotCost())
	if !ok {
		return ErrMemoryBudget
	}
	slots := [2]uint64{v.Bidi, v.Uni}
	granted := v.Window
	fixed := overhead + (v.Bidi+v.Uni)*c.slotCost()
	b.reserves.workspace += overhead
	b.reserves.credit += granted * receiveCreditCost
	b.reserves.grantSlots(v.Bidi+v.Uni, c.slotCost())
	b.bootstrap += overhead + granted*receiveCreditCost
	b.chargeLocked(fixed + granted*receiveCreditCost)
	if offer {
		c.offerHold = fixed + granted*receiveCreditCost
		b.offers += c.offerHold
	}
	if c.Local.Has&wire.HasMultipath != 0 {
		c.joinHold = joinFlightSpace
	}
	c.setReceiveTargets()
	c.Local.MaxStreamsBidi, c.Local.MaxStreamsUni = slots[0], slots[1]
	c.Local.InitialMaxData = granted
	c.receiveHold = overhead + receiveCreditCost*granted
	c.receiveSlots = slots
	return nil
}

func (c *Config) setReceiveTargets() {
	c.receiveTargets = [2]uint64{c.Local.MaxStreamsBidi, c.Local.MaxStreamsUni}
	if c.StagedUni {
		c.receiveTargets[1] = max(c.receiveTargets[1], c.UniTarget)
	}
}

// AdoptParams moves the parameters already on the wire and their backing
// reservation to the final settings of the same session. Only the funded
// initial grants are promises. The new targets may grow or shrink as long
// as they cover those grants and the other wire parameters stay the same.
func (c *Config) AdoptParams(offer *Config) bool {
	p, sent := c.Local, &offer.Local
	p.MaxStreamsBidi = min(p.MaxStreamsBidi, sent.MaxStreamsBidi)
	p.MaxStreamsUni = min(p.MaxStreamsUni, sent.MaxStreamsUni)
	p.InitialMaxData = min(p.InitialMaxData, sent.InitialMaxData)
	p.LaneKey, p.SessionNonce, p.Locator = sent.LaneKey, sent.SessionNonce, sent.Locator
	p.GreaseID, p.GreaseValue = sent.GreaseID, sent.GreaseValue
	want, e := wire.AppendParams(nil, sent)
	got, err := wire.AppendParams(nil, &p)
	if e != nil || err != nil || !bytes.Equal(want, got) {
		return false
	}
	c.setReceiveTargets()
	c.Local, c.LocatorPrefix, c.Budget = offer.Local, offer.LocatorPrefix, offer.Budget
	c.receiveHold, c.joinHold = offer.receiveHold, offer.joinHold
	c.receiveSlots = offer.receiveSlots
	offer.TransferReserved()
	return true
}

// ReleaseReserved gives back what ReserveReceive took for a session that
// was prepared but never created.
func (c *Config) ReleaseReserved() {
	if c.receiveHold != 0 && c.Budget != nil {
		b := c.Budget
		b.mu.Lock()
		slots := c.receiveSlots[0] + c.receiveSlots[1]
		b.reserves.refundSlots(slots, c.slotCost())
		b.reserves.workspace -= c.receiveOverhead()
		b.reserves.credit -= c.receiveHold - c.receiveOverhead()
		b.bootstrap -= c.receiveHold
		b.releaseLocked(c.receiveHold + slots*c.slotCost())
		b.unlock()
	}
	c.TransferReserved()
}

// TransferReserved disarms a source configuration after its funded copy
// was accepted by a session or by AdoptParams.
func (c *Config) TransferReserved() {
	c.ConfirmOffer()
	c.receiveHold, c.joinHold = 0, 0
	c.receiveSlots = [2]uint64{}
}

func (c *Config) InitBudget() {
	if c.Budget == nil {
		c.Budget = NewBudget(DefaultMemoryBudget)
	}
}

// Budget tracks committed backing capacity, including reservations for work
// that cannot be refused after admission. Updates never take a session lock.
type Budget struct {
	*budgetLedger
	receiveAdmission   uint64
	receiveGrowthLimit int64
	readerBalance      int64 // unused Join workspace less unclassified readers, under mu
}

const (
	DefaultMemoryBudget = 1 << 30
	UnlimitedBudget     = math.MaxUint64
)

// A listener has its own grant policy. All views share commitments,
// notification generations, suspension tickets and pressure state.
type budgetLedger struct {
	// A drive may commit several physical grants before settling its
	// logical balances. Only host snapshots exclude in-progress drives.
	cut sync.RWMutex
	// Pool returns can run outside a drive or nested within one.
	returning             sync.RWMutex
	mu                    ledgerMutex
	limit                 atomic.Uint64
	used                  atomic.Uint64
	high, low, generation uint64
	peak                  uint64 // high-water mark of published commitments
	reserves              reserveTotals
	logical               *logicalMemory
	outstanding           uint64
	*cacheDomain
	dispatch, spare                *BudgetWait
	purge, relieving               bool
	waiters, observers             *BudgetWait
	consumers, watching, bootstrap uint64
	offers                         uint64 // receive grants of unidentified carriers
	age, offered                   uint64
	notifications                  *pressureNotifications
	sequence                       atomic.Uint64
	suspended                      map[Suspension]struct{}
	turns                          turnHeap
}

// room is what Reserve could still grant (unlimited: half the range).
func (b *Budget) room() uint64 {
	return b.roomWithSpare(0)
}

// free is zero while commitments are at or above a finite limit.
func (b *Budget) free() uint64 {
	limit := b.Limit()
	switch {
	case limit == UnlimitedBudget:
		return math.MaxInt64
	case b.high != 0:
		return 0
	}
	return limit - min(b.low, limit)
}

func (b *Budget) roomWithSpare(spare uint64) uint64 {
	free := b.free()
	if b.Limit() == UnlimitedBudget {
		return free
	}
	spare = max(spare, b.protected())
	return free - min(free, spare)
}

// NewBudget returns a budget of limit bytes.
func NewBudget(limit uint64) *Budget {
	b := &Budget{budgetLedger: &budgetLedger{cacheDomain: new(cacheDomain)}}
	b.limit.Store(limit)
	b.over.Store(limit == 0)
	return b
}

// RegisterListener installs an independent receive growth policy.
func (c *Config) RegisterListener(shared *Budget, growthLimit int64) *Budget {
	b := &Budget{budgetLedger: shared.budgetLedger}
	v := c.requestedAdmission()
	b.receiveAdmission = c.receiveOverhead() + MinConnWindow*receiveCreditCost + (v.Bidi+v.Uni)*c.slotCost()
	b.receiveGrowthLimit = growthLimit
	return b
}

func (s *Session) grantSlots(minimum, want uint64) (granted uint64, paid bool, wait *BudgetWait) {
	b := s.cfg.Budget
	if b == nil || want == 0 {
		return want, false, nil
	}
	b.mu.Lock()
	defer b.unlock()
	n := want
	if b.Limit() != UnlimitedBudget {
		n = min(n, b.roomWithSpare(0)/s.cfg.slotCost())
	}
	if n < minimum {
		return 0, false, nil
	}
	if n == 0 {
		return 0, false, b.subscribeLocked(&BudgetWait{need: s.cfg.slotCost()})
	}
	hi, lo := bits.Mul64(n, s.cfg.slotCost())
	b.reserves.grantSlots(n, s.cfg.slotCost())
	b.bypass()
	b.account(hi, lo, false)
	return n, true, nil
}

// Limit is the current budget size.
func (b *Budget) Limit() uint64 { return b.limit.Load() }

// SetLimit changes the limit on future grants at one cut with grants and
// refunds. Existing commitments stay, even above the new limit.
func (b *Budget) SetLimit(limit uint64) {
	b.mu.Lock()
	defer b.unlock()
	if b.Limit() == limit {
		return
	}
	b.limit.Store(limit)
	b.generation++
	b.updatePressure()
	b.waiters.refresh()
	b.observers.refresh()
	b.signalRelease()
}

// Used is the sum currently charged.
func (b *Budget) Used() uint64 {
	n := b.used.Load()
	if t := b.mu.move.Load(); t != nil {
		<-t.done
		return b.Used()
	}
	return n
}

// Pressure reports the host pressure state.
func (b *Budget) Pressure() bool {
	n := b.over.Load()
	if t := b.mu.move.Load(); t != nil {
		<-t.done
		return b.Pressure()
	}
	return n
}

// Release returns bytes previously charged to the budget.
func (b *Budget) Release(n uint64) bool {
	if n == 0 {
		return true
	}
	b.mu.Lock()
	defer b.unlock()
	if b.high == 0 && n > b.low {
		return false
	}
	b.releaseLocked(n)
	return true
}

func (b *Budget) releaseLocked(n uint64) {
	if n != 0 {
		b.account(0, n, true)
	}
}

// Reserve grants up to want units at cost bytes per unit after reserving
// the fixed overhead. If the minimum cannot fit, it leaves the ledger intact.
func (b *Budget) Reserve(fixed, cost, minimum, want uint64) (uint64, bool) {
	return b.reserve(fixed, cost, minimum, want, 0)
}

func (b *Budget) reserve(fixed, cost, minimum, want, spare uint64) (uint64, bool) {
	b.mu.Lock()
	defer b.unlock()
	return b.reserveLocked(fixed, cost, minimum, want, spare)
}

func (b *Budget) reserveLocked(fixed, cost, minimum, want, spare uint64) (uint64, bool) {
	room := b.roomWithSpare(spare)
	if fixed > room {
		return 0, false
	}
	granted := min(want, (room-fixed)/cost)
	if granted < minimum {
		return 0, false
	}
	b.chargeLocked(fixed + granted*cost)
	return granted, true
}

func (b *Budget) chargeLocked(n uint64) {
	if n > 0 && b.waiters != nil {
		b.bypass()
	}
	b.account(0, n, false)
}

// receiveGrowthRoom returns the remaining window growth in logical bytes.
// The bootstrap grant and the current window are expressed in the same unit.
func (b *Budget) receiveGrowthRoom(initial, current uint64) uint64 {
	limit := b.receiveGrowthLimit
	room := uint64(math.MaxInt64)
	switch {
	case limit > 0:
		room = uint64(limit) / receiveCreditCost
	case limit == 0 && b.Limit() != UnlimitedBudget:
		room = b.Limit() / 4 / receiveCreditCost
	}
	room -= min(room, current-min(current, initial))
	return room
}

func (b *Budget) TryCharge(n uint64) bool {
	_, ok := b.reserve(n, 1, 0, 0, 0)
	return ok
}

// budgetAllowance applies separately reserved space to holdings that can
// outlive their session. Positive available is unused reservation, while
// negative available represents space already charged beyond the reservation.
type budgetAllowance struct {
	b         *Budget
	available atomic.Int64
	floor     int64
	credit    int64
	kind      allowanceKind
	blocks    blockPlan // immutable for the lifetime of the allowance
	packets   *packetCharges
	// beyond pays for bytes above the peer's stream credit. The floor pays
	// only for bytes that can leave, so it always becomes free again.
	beyond *budgetAllowance

	*writerGrants
	mu sync.Mutex
}

// Only packet-bearing allowances need this split of live backing.
type packetCharges struct {
	capsule, descriptor int64
}

// Only an allowance with a waiter needs this dependency index and
// in-progress grants. All its fields are protected by the ledger lock.
type writerGrants struct {
	held, granted uint64
	claim         *BudgetWait
	local         map[*BudgetWait]struct{}
}

func (a *budgetAllowance) heldBytes() uint64 {
	if a.writerGrants == nil {
		return 0
	}
	return a.held
}

func (a *budgetAllowance) claimed() *BudgetWait {
	if a.writerGrants == nil {
		return nil
	}
	return a.claim
}

func newBudgetAllowance(b *Budget, floor int64) *budgetAllowance {
	a := &budgetAllowance{b: b, floor: floor, blocks: pooledBlocks}
	a.available.Store(floor)
	return a
}

func newSendAllowance(b *Budget) *budgetAllowance {
	a := newBudgetAllowance(b, sendWorkingSpace)
	a.beyond = newBudgetAllowance(b, 0)
	a.beyond.kind = beyondCredit
	return a
}

// The allowance mutex serializes backing mutations. The ledger sees
// the previous committed balance until replaceGrant publishes the next.
func (a *budgetAllowance) lock() int64 {
	a.mu.Lock()
	return a.available.Load()
}

func (a *budgetAllowance) adjust(d int64) bool { return a.adjustBacking(d, false, 0) }
func (a *budgetAllowance) adjustBacking(d int64, capsule bool, meta int64) bool {
	if a == nil || d == 0 {
		return true
	}
	n := a.lock()
	defer a.mu.Unlock()
	if d > 0 && n < d-math.MaxInt64 {
		return false
	}
	next := n - d
	b := a.b
	b.mu.Lock()
	defer b.unlock()
	if d > 0 && a.kind == historyGrowth && (b.over.Load() || b.waiters != nil) {
		return false
	}
	prepaid, private, ok := a.spendGrant(n, d)
	if !ok {
		return false
	}
	if capsule || meta != 0 {
		if a.packets == nil {
			a.packets = new(packetCharges)
		}
		if capsule {
			a.packets.capsule += d - meta
			b.reserves.capsule += uint64(d - meta)
		}
		a.packets.descriptor += meta
		b.reserves.descriptor += uint64(meta)
		if a.kind == datagramAllowance {
			b.reserves.datagram -= uint64(meta)
		}
	}
	a.replaceGrant(n, next, a.floor, a.credit, prepaid, private)
	return true
}

// shrinkReceive returns unused window backing. Live buffers and loans
// exceeding the smaller floor keep their own charge on the ledger.
func (s *Session) shrinkReceive(positions uint64) {
	r := s.conn.rx.account
	a := r.memory
	change := int64(positions * receiveCreditCost)
	n := a.lock()
	a.b.mu.Lock()
	r.setTurn(s.turnCost(s.unpaidCapacity()))
	a.replace(n, n-change, a.floor-change, a.credit-change)
	a.b.unlock()
	a.mu.Unlock()
}

func (a *budgetAllowance) charged() uint64 {
	if a == nil {
		return 0
	}
	n := a.lock()
	used := a.floor + debt(n)
	a.mu.Unlock()
	return uint64(used)
}

func (a *budgetAllowance) close() {
	if a == nil {
		return
	}
	n := a.lock()
	floor := a.floor
	a.b.mu.Lock()
	a.replace(n, n-floor, 0, 0)
	a.b.unlock()
	a.mu.Unlock()
}

// Charged is the session's current charge on its budget.
func (s *Session) Charged() uint64 {
	return s.Memory().Committed
}

// underPressure reports listener memory pressure for opportunistic growth.
func (s *Session) underPressure() bool {
	return s.cfg.Budget != nil && s.cfg.Budget.over.Load()
}

// Refuse closes a session the listener does not take by its policy
// (CONNECTION_REFUSED after its own parameters).
func (s *Session) Refuse(reason string) {
	s.cancelAccepts()
	s.closeTransport(&SessionError{Kind: CloseTransport, Code: wire.ConnectionRefused, Reason: reason})
}

// NetReleasable excludes pinned buffers and outstanding carrier callbacks.
func (s *Session) NetReleasable() uint64 {
	return s.Memory().NetReleasable
}

// AdjustCarrier accounts for storage owned by carrier adapters.
func (b *Budget) AdjustCarrier(delta int64) bool {
	b.mu.Lock()
	defer b.unlock()
	if delta > 0 {
		if uint64(delta) > b.room() {
			return false
		}
		b.reserves.carrier += uint64(delta)
		b.chargeLocked(uint64(delta))
	} else if delta < 0 {
		n := uint64(-delta)
		if n > b.reserves.carrier {
			return false
		}
		b.reserves.carrier -= n
		b.releaseLocked(n)
	}
	return true
}
