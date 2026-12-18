package shaping

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

// AccountScope says where the instances of an account live and which bytes
// they see.
type AccountScope uint8

// Account scopes.
const (
	// ScopeDirection is one instance for the session's send direction; it
	// sees every byte proved on the direction.
	ScopeDirection AccountScope = iota
	// ScopePipe is one instance per outbound attachment of a pipe; it sees
	// the bytes proved on that attachment and ends with it.
	ScopePipe
)

var scopeNames = [...]string{"direction", "pipe"}

// String returns the scope's name in a configuration.
func (s AccountScope) String() string {
	if int(s) < len(scopeNames) {
		return scopeNames[s]
	}
	return "unknown"
}

// AccountKind says how much an account can pay.
type AccountKind uint8

// Account kinds.
const (
	// KindBalance pays from a balance that Initial, accrual and credit
	// supply up to Ceiling.
	KindBalance AccountKind = iota
	// KindWindow pays an allowance relative to the ordinary bytes its scope
	// proved in the last WindowSeconds; nothing accumulates.
	KindWindow
	// KindOpen pays everything and only meters.
	KindOpen
)

var kindNames = [...]string{"balance", "window", "open"}

// String returns the kind's name in a configuration.
func (k AccountKind) String() string {
	if int(k) < len(kindNames) {
		return kindNames[k]
	}
	return "unknown"
}

// UnitClass is the kind of unit an increment belongs to; it selects the
// default charge.
type UnitClass uint8

// Unit classes.
//
//goland:noinspection GoIrregularIota // Keep the exported count untyped for callers.
const (
	ClassRecord    UnitClass = iota // the padding of a record and the increment of a split group
	ClassDatagram                   // the padding of a native datagram
	ClassCover                      // the cost of active cover
	ClassHandshake                  // the optional bytes of an Establish or Join message
	// UnitClasses is the number of unit classes.
	UnitClasses = iota
)

var classNames = [UnitClasses]string{"record", "datagram", "cover", "handshake"}

// String returns the class's name in a configuration.
func (c UnitClass) String() string {
	if int(c) < len(classNames) {
		return classNames[c]
	}
	return "unknown"
}

// Bounds of a budget.
const (
	// MaxAccounts bounds the accounts of a budget or of local limits, and
	// the charges of a budget.
	MaxAccounts = 64
	// MaxTranches bounds the unexpired released tranches of one instance
	// of a gated balance.
	MaxTranches = 16
	// MaxFrozenAccounts is how many accounts no budget defines any more one
	// scope instance keeps; the one frozen longest goes first.
	MaxFrozenAccounts = 64
	// LightweightWindowSeconds is the window of Lightweight's account
	// "ongoing".
	LightweightWindowSeconds = 10
)

// ValidName reports whether s can name an account or a charge: a lower-case
// letter followed by up to 31 lower-case letters, digits, '_' or '-'.
func ValidName(s string) bool {
	if s == "" || len(s) > 32 || s[0] < 'a' || s[0] > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '_' && c != '-' {
			return false
		}
	}
	return true
}

// Charge is a charge of the installed budget, as Installed.Charge resolved
// it. The zero Charge is the default charge of the unit's class.
type Charge uint8

// AccountRef is an account of the installed budget, as Installed.Account
// resolved it. The zero AccountRef is no account.
type AccountRef uint8

// Installed resolves the names of an installed budget to the handles plans,
// actions and readings carry. Handles belong to one installation: a Shaper
// that names charges or accounts is a Binder and resolves them again
// whenever the budget is replaced.
type Installed struct {
	charges  []string // in byte order; Charge is the index plus one
	accounts []string // in byte order; AccountRef is the index plus one
	defs     []Account
}

// NewInstalled returns the names of b, which is valid.
func NewInstalled(b Budget) *Installed {
	b = b.Resolved()
	i := &Installed{charges: slices.Sorted(maps.Keys(b.Charges)), accounts: slices.Sorted(maps.Keys(b.Accounts))}
	for _, name := range i.accounts {
		i.defs = append(i.defs, b.Accounts[name])
	}
	return i
}

// Charge returns the handle of the charge name.
func (i *Installed) Charge(name string) (Charge, bool) {
	if i == nil {
		return 0, false
	}
	n, ok := slices.BinarySearch(i.charges, name)
	if !ok {
		return 0, false
	}
	return Charge(n + 1), true
}

// Account returns the handle and the definition of the account name.
func (i *Installed) Account(name string) (AccountRef, Account, bool) {
	if i == nil {
		return 0, Account{}, false
	}
	n, ok := slices.BinarySearch(i.accounts, name)
	if !ok {
		return 0, Account{}, false
	}
	return AccountRef(n + 1), i.defs[n], true
}

// Charges returns a copy of the charge names in handle order: the name of
// Charge c is Charges()[c-1].
func (i *Installed) Charges() []string { return slices.Clone(i.charges) }

// Accounts returns a copy of the account names in handle order: the name of
// AccountRef r is Accounts()[r-1].
func (i *Installed) Accounts() []string { return slices.Clone(i.accounts) }

// Binder is implemented by a Shaper whose plans or effects name charges or
// accounts. Each instance binds once, before its first event, to the
// names of the proposed budget. A replacement policy creates new instances.
// Bind reports whether all names resolve to the required kinds of accounts.
// Returning false during SetShaper leaves the current installation in place.
// A panic stops shaping on that pipe. Like the factory, Bind runs under the
// session lock and must never block or call the session.
type Binder interface {
	Bind(*Installed) bool
}

// TransferOp is what a Transfer does.
type TransferOp uint8

// Transfer operations.
const (
	// Release moves min(Len, balance) bytes of a gated balance into a
	// tranche units can pay from until For has passed.
	Release TransferOp = iota
	// Credit adds Len bytes to a balance or, with To, raises it to To when
	// it is lower; both stop at the ceiling.
	Credit
)

// Transfer is one release or credit action of an entry. On an account of
// ScopePipe it acts on the instance of the pipe whose Shaper returned it.
type Transfer struct {
	Len, To uint64        // Credit: exactly one is non-zero
	For     time.Duration // Release: the tranche's lifetime
	Account AccountRef
	Op      TransferOp
}

// AccountReading is what a Shaper sees of one account under CapBudget, from
// the instance its Transfer would act on.
type AccountReading struct {
	Left     uint64 // what the account can pay now; MaxUint64 for an open account
	Consumed uint64 // proved bytes the account paid
	Earned   uint64 // own bytes proved in the account's scope
}

// AccountMeters are the readings of one account. A session reports a
// ScopePipe account as the sum over its attachments, retired ones included,
// without Balance and Left; a pipe reports of a ScopeDirection account only
// what its own units paid: ReservedBytes, ConsumedBytes, UnresolvedBytes and
// ShortBytes.
type AccountMeters struct {
	Scope AccountScope
	Kind  AccountKind
	// Balance is the balance, frozen or not; for a window its current
	// allowance. Left is what the account can pay now: zero while frozen.
	// An open account reports neither.
	Balance, Left uint64
	CreditedBytes uint64 // Initial, accrual and credit added to the balance
	ReleasedBytes uint64 // bytes moved into tranches
	ExpiredBytes  uint64 // tranche bytes that expired unused
	// VoidBytes is balance discarded by a ceiling clamp or at the end of the
	// instance, returned bytes above the ceiling, and unproved bytes settled
	// while frozen.
	VoidBytes       uint64
	ReservedBytes   uint64 // parts in flight not yet proved
	ConsumedBytes   uint64 // proved bytes the account paid
	UnresolvedBytes uint64 // upper estimates kept after unknown terminal results
	// ShortBytes are bytes of admitted increments that reached the account
	// in its chain, that it did not pay and passed down the chain.
	ShortBytes uint64
	// A window: the ordinary bytes its scope proved in the window, and the
	// account's consumed and unresolved bytes in it.
	BaselineBytes, WindowBytes uint64
}

// Requirement makes the units of Classes also pay from the local account
// Account: it appends a chain holding that account alone to every charge
// such a unit uses. Nil Classes is every class.
type Requirement struct {
	Account string
	Classes []UnitClass
}

func (r Requirement) covers(c UnitClass) bool {
	return r.Classes == nil || slices.Contains(r.Classes, c)
}

// overlaps reports whether r and o name the same account for a common
// class: a charge would hold that account twice.
func (r Requirement) overlaps(o Requirement) bool {
	if r.Account != o.Account {
		return false
	}
	for c := range UnitClass(UnitClasses) {
		if r.covers(c) && o.covers(c) {
			return true
		}
	}
	return false
}

// Lightweight returns the budget of a direction that enables shaping
// without one: a window account "ongoing" of 10 seconds, 50000 ppm and a
// floor of 540 bytes for records and native datagrams, an open account
// "handshake" for handshake messages, no charge for cover, and 2 ms of
// added delay.
func Lightweight() Budget {
	return Budget{
		MaxAddedDelay: 2 * time.Millisecond,
		Accounts: map[string]Account{
			"ongoing":   {Kind: KindWindow, WindowSeconds: LightweightWindowSeconds, ExtraBytesPPM: 50000, FloorBytes: 540},
			"handshake": {Kind: KindOpen},
		},
		Charges:  map[string][][]string{"ongoing": {{"ongoing"}}, "handshake": {{"handshake"}}},
		Defaults: map[UnitClass]string{ClassRecord: "ongoing", ClassDatagram: "ongoing", ClassHandshake: "handshake"},
	}
}

// Unset reports whether b defines no accounts, charges or defaults: such a
// budget takes them from Lightweight.
func (b Budget) Unset() bool {
	return b.Accounts == nil && b.Charges == nil && b.Defaults == nil
}

// Resolved returns the budget in force for b: b itself, or for an Unset b
// the accounts, charges and defaults of Lightweight with every other field
// of b; a zero MaxAddedDelay is Lightweight's.
func (b Budget) Resolved() Budget {
	if !b.Unset() {
		return b
	}
	l := Lightweight()
	l.RequiredGateWait, l.MinGateRate, l.NoInjection, l.Boundary = b.RequiredGateWait, b.MinGateRate, b.NoInjection, b.Boundary
	if b.MaxAddedDelay != 0 {
		l.MaxAddedDelay = b.MaxAddedDelay
	}
	return l
}

// validAccount checks one definition; a local account is a balance or a
// window and never gated. A field of another kind must be zero.
func validAccount(a Account, local bool) error {
	balance := a.Ceiling != 0 || a.Initial != 0 || a.PerMB != 0 || a.PerSec != 0 || a.Gated
	window := a.WindowSeconds != 0 || a.ExtraBytesPPM != 0 || a.FloorBytes != 0
	switch {
	case a.Scope > ScopePipe:
		return errors.New("unknown scope")
	case a.Kind > KindOpen || local && a.Kind == KindOpen:
		return errors.New("kind not allowed")
	case a.Kind != KindBalance && balance || a.Kind != KindWindow && window:
		return errors.New("field of another kind")
	case a.Kind == KindBalance && (a.Ceiling > MaxAccountInitial || a.Initial > a.Ceiling || a.PerMB > MaxAccountRate || a.PerSec > MaxAccountRate):
		return errors.New("balance out of range")
	case a.Gated && (a.Kind != KindBalance || local):
		return errors.New("gated not allowed")
	case a.Kind == KindWindow && (a.WindowSeconds == 0 || a.ExtraBytesPPM > 1_000_000 || a.FloorBytes > MaxAccountInitial):
		return errors.New("window out of range")
	}
	return nil
}

func validAccounts(accounts map[string]Account, local bool) error {
	if len(accounts) > MaxAccounts {
		return fmt.Errorf("shaping: %d accounts, limit %d", len(accounts), MaxAccounts)
	}
	for name, a := range accounts {
		if !ValidName(name) {
			return fmt.Errorf("shaping: account name %q", name)
		}
		if err := validAccount(a, local); err != nil {
			return fmt.Errorf("shaping: account %q: %w", name, err)
		}
	}
	return nil
}

// Validate reports why b cannot be installed: an account out of range, a
// charge with no chain, an empty chain, an unknown account, an account
// twice in one charge or an open account sharing a chain, a default naming
// no charge, or a delay that is negative or above MaxDelay. An Unset
// budget is valid.
func (b Budget) Validate() error {
	if b.MaxAddedDelay < 0 || b.MaxAddedDelay > MaxDelay || b.Boundary > BoundaryCarrierInterface {
		return errors.New("shaping: budget out of range")
	}
	if err := validAccounts(b.Accounts, false); err != nil {
		return err
	}
	if len(b.Charges) > MaxAccounts {
		return fmt.Errorf("shaping: %d charges, limit %d", len(b.Charges), MaxAccounts)
	}
	for name, chains := range b.Charges {
		if !ValidName(name) || len(chains) == 0 {
			return fmt.Errorf("shaping: charge %q", name)
		}
		seen := make(map[string]struct{})
		for _, chain := range chains {
			if len(chain) == 0 {
				return fmt.Errorf("shaping: charge %q has an empty chain", name)
			}
			for _, account := range chain {
				a, ok := b.Accounts[account]
				if _, twice := seen[account]; !ok || twice || a.Kind == KindOpen && len(chain) != 1 {
					return fmt.Errorf("shaping: charge %q: account %q", name, account)
				}
				seen[account] = struct{}{}
			}
		}
	}
	for class, charge := range b.Defaults {
		if _, ok := b.Charges[charge]; !ok || class >= UnitClasses {
			return fmt.Errorf("shaping: default of %v names no charge", class)
		}
	}
	return nil
}

// Validate reports why l cannot be installed: a delay above MaxDelay, a
// local account that is not a constant balance or window, or a requirement
// naming no local account, an unknown class or an account another
// requirement already names for one of its classes.
func (l Limits) Validate() error {
	if l.MaxAddedDelay > MaxDelay {
		return errors.New("shaping: limits out of range")
	}
	if err := validAccounts(l.Accounts, true); err != nil {
		return err
	}
	for i, r := range l.Require {
		if _, ok := l.Accounts[r.Account]; !ok {
			return fmt.Errorf("shaping: requirement names no local account %q", r.Account)
		}
		for _, c := range r.Classes {
			if c >= UnitClasses {
				return errors.New("shaping: requirement names an unknown class")
			}
		}
		if err := RequirementConflict(l.Require[:i], r); err != nil {
			return err
		}
	}
	return nil
}

// RequirementConflict reports a requirement r that names an account one of
// prior already names for a class they share: the charges of that class
// would hold the account twice.
func RequirementConflict(prior []Requirement, r Requirement) error {
	for _, o := range prior {
		if o.overlaps(r) {
			return fmt.Errorf("shaping: account %q is required twice for one class", r.Account)
		}
	}
	return nil
}

// DelayLimit returns the added delay a unit may have under l and the budget
// b in force: the smaller of the two.
func (l Limits) DelayLimit(b Budget) time.Duration {
	d := b.Resolved().MaxAddedDelay
	switch {
	case l.MaxAddedDelay < 0:
		return 0
	case l.MaxAddedDelay > 0:
		return min(d, l.MaxAddedDelay)
	}
	return d
}

// Required returns the local accounts a unit of class c must also pay from
// under l, in the order of l.Require.
func (l Limits) Required(c UnitClass) []string {
	var names []string
	for _, r := range l.Require {
		if r.covers(c) {
			names = append(names, r.Account)
		}
	}
	return names
}
