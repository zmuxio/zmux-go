package core

// readerAccount is protected by the budget ledger. The bootstrap reader
// is funded independently so it cannot consume the next Join's workspace.
type readerAccount struct {
	floor, additional, bootstrap int64
}

func (r readerAccount) spare() int64 { return max(0, r.floor-r.additional) }

// Before a locator or lane key is known a bounded classifier can occupy
// idle Join space on this listener. readerBalance is the sum of unused
// session floors less those classifiers. Only a positive balance is still
// unspent workspace. On identification the target pays its own net cost.
//
// The caller holds the ledger lock. Opening a floor transfers the workspace
// already charged by ReserveReceive. Closing it leaves live readers funded.
func (b *Budget) changeReaders(live, balance, floor int64) bool {
	next := b.readerBalance + balance
	workspace := max(0, next) - max(0, b.readerBalance)
	prepaid := max(0, floor)
	delta := live + workspace - prepaid
	if delta > 0 && uint64(delta) > b.room() {
		return false
	}
	b.readerBalance = next
	b.reserves.workspace += uint64(workspace - prepaid)
	b.reserves.workspaceUse += uint64(floor - workspace)
	b.reserves.carrier += uint64(live)
	switch {
	case delta > 0:
		b.chargeLocked(uint64(delta))
	case delta < 0:
		b.releaseLocked(uint64(-delta))
	default:
		b.generation++
	}
	return true
}

func (s *Session) closeReaders() {
	b := s.cfg.Budget
	if b == nil {
		return
	}
	b.mu.Lock()
	b.changeReaders(0, -s.readers.spare(), -s.readers.floor)
	s.readers.floor = 0
	b.unlock()
}

type readerKind uint8

const (
	classifier readerKind = iota
	bootstrapReader
	additionalReader
)

// ReaderFlight follows a single carrier from classification through the
// reader's last access. Transfers within a budget are atomic, including a
// change in size when a transform changes the reader's capabilities.
type ReaderFlight struct {
	b     *Budget
	owner *readerAccount
	bytes int64
	kind  readerKind
}

func (f *ReaderFlight) Classify(b *Budget, n int64) bool {
	return f.move(ReaderFlight{b: b, bytes: n, kind: classifier})
}

func (f *ReaderFlight) Bootstrap(b *Budget, n int64) bool {
	return f.move(ReaderFlight{b: b, bytes: n, kind: bootstrapReader})
}

// BindBootstrap attributes an already paid reader to its new session.
func (f *ReaderFlight) BindBootstrap(s *Session) {
	next := *f
	next.owner = &s.readers
	f.move(next) // attribution alone has zero cost
}

func (f *ReaderFlight) Attach(s *Session, n int64) bool {
	return f.move(ReaderFlight{b: s.cfg.Budget, owner: &s.readers, bytes: n, kind: additionalReader})
}

func (f *ReaderFlight) Take() ReaderFlight {
	taken := *f
	*f = ReaderFlight{}
	return taken
}

func (f *ReaderFlight) Release() {
	if f.b != nil {
		f.move(ReaderFlight{})
	}
}

// apply updates the target account and returns the change to the shared
// balance. A classifier never acquires a particular session's floor.
func (f *ReaderFlight) apply(r *readerAccount, sign int64) int64 {
	n := sign * f.bytes
	switch f.kind {
	case classifier:
		return -n
	case bootstrapReader:
		if f.owner != nil {
			r.bootstrap += n
		}
	case additionalReader:
		free := r.spare()
		r.additional += n
		return r.spare() - free
	}
	return 0
}

func (f *ReaderFlight) move(next ReaderFlight) bool {
	if *f == next {
		return true
	}
	// Reader accounts and the classifier share one listener budget view.
	// An attributed reader stays with its session until release.
	if f.b != nil && next.b != nil && (f.b != next.b || f.owner != nil) {
		return false
	}
	b := f.b
	if b == nil {
		b = next.b
	}
	if b == nil {
		return true
	}
	owner := f.owner
	if owner == nil {
		owner = next.owner
	}
	b.mu.Lock()
	defer b.unlock()
	var account readerAccount
	if owner != nil {
		account = *owner
	}
	balance := f.apply(&account, -1) + next.apply(&account, 1)
	if !b.changeReaders(next.bytes-f.bytes, balance, 0) {
		return false
	}
	if owner != nil {
		*owner = account
	}
	*f = next
	return true
}
