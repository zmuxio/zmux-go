package core

import (
	"time"

	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// The session's use of its accounts (internal/shapeacct): every increment,
// whatever unit it belongs to, is reserved, committed and settled through
// the direction's Book.

func (s *Session) shapeSecond() int64 { return s.now.Sub(s.start) / Second }

// usOf is t in microseconds of the session clock.
func usOf(t Time) uint64 { return uint64(max(int64(t), 0)) / 1000 }

// book is the direction's accounts at the session clock.
func (s *Session) book() *shapeacct.Book {
	s.acct.At(usOf(s.now), s.shapeSecond())
	return &s.acct
}

// scopeOf is the account scope of p's outbound attachment, or of the last
// one it had.
func scopeOf(p *Pipe) *shapeacct.Scope {
	if p == nil {
		return nil
	}
	return p.acct
}

// installAccounts puts the configured budget (nil: shaping is disabled) and
// limits in force on the direction and on every outbound attachment.
func (s *Session) installAccounts() {
	s.book().Install(s.cfg.ShapeBudget, &s.cfg.ShapeLimits)
}

// newOut starts an outbound attachment of p on a carrier; its pipe
// accounts start with it, unless its handshake already started them in sc.
func (s *Session) newOut(p *Pipe, sc *shapeacct.Scope, info CarrierInfo, sig *WriteSignal) *outDir {
	s.endOut(p)
	if sc == nil {
		sc = shapeacct.NewScope()
		s.book().Attach(sc)
	}
	p.acct = sc
	return &outDir{lanes: []*outLane{{info: info, confirmed: true}}, sig: sig}
}

// endJoinAccounts ends the accounts a peer join's Reply started for an
// attachment that will not exist.
func (s *Session) endJoinAccounts(pj *PeerJoin) {
	if pj.acct != nil {
		s.book().End(pj.acct)
		pj.acct = nil
	}
}

// endOut ends the pipe accounts of p's outbound attachment, which failed
// or was retired: their balances are void.
func (s *Session) endOut(p *Pipe) {
	if p.acct != nil {
		s.book().End(p.acct)
	}
}

// earnOwn counts n own bytes the carrier of p's outbound attachment proved,
// for the direction and for that attachment.
func (s *Session) earnOwn(p *Pipe, n uint64) {
	if n != 0 {
		s.book().Earn(scopeOf(p), n)
	}
}

// ConfirmJoinOwnBytes earns the confirmed original bytes in an accepted
// Hello of pipe.
func (s *Session) ConfirmJoinOwnBytes(pipe, n uint64, now Time) {
	if n != 0 {
		s.SetNow(now)
		s.earnOwn(s.pipe(pipe), n)
	}
}

// finishEarlyShape applies a carrier verdict on early data to the ordinary
// bytes proved provisionally.
func (s *Session) finishEarlyShape(accepted bool) {
	s.book().Early(scopeOf(s.pipe(0)), accepted)
}

// shapePrecision is unavailable while a window account holds an unresolved
// estimate inside its window. It is a reading: nothing is admitted by it.
func (s *Session) shapePrecision() shaping.Precision {
	if s.book().Unresolved() {
		return shaping.CostUnavailable
	}
	return shaping.CostExact
}

// ShapeReadings returns the readings of the session's accounts.
func (s *Session) ShapeReadings() shaping.Readings { return s.book().Readings(nil) }

// ShapeNames returns the names of the installed budget; nil while shaping
// is not enabled.
func (s *Session) ShapeNames() *shaping.Installed { return s.acct.Names() }

// charge is the charge a unit of class pays under: h, or with h zero the
// class default. Nil is none.
func (s *Session) payCharge(class shaping.UnitClass, h shaping.Charge) *shapeacct.Charge {
	return s.acct.Charge(class, h)
}

// payRoom is what charge c admits for an increment of p's output.
func (s *Session) payRoom(p *Pipe, c *shapeacct.Charge) uint64 {
	return s.book().Room(scopeOf(p), c)
}

// increment is the increment of one unit in a batch: its payment and how
// much of it the carrier cannot prove from the batch's prefix (envelopes of
// writes outside the batch's encoding, by record). Its encoded ranges are
// the batch's spans that name it.
type increment struct {
	pay     shapeacct.Payment
	hidden  []envelopeCost
	clipped uint64 // accompanying padding its charge could not pay
	proved  uint64 // scratch of a progress report
}

// incSpan is an encoded range of the batch that belongs to increment inc.
type incSpan struct{ lo, hi, inc int }

// opaque is the bytes of the increment no prefix of the batch proves.
func (c *increment) opaque() uint64 {
	var n uint64
	for _, h := range c.hidden {
		n += uint64(h.bytes)
	}
	return n
}

// addIncrement appends an increment to the batch and returns its index; the
// payment moves into it.
func (b *Batch) addIncrement(pm *shapeacct.Payment, clipped uint64) int {
	n := len(b.incs)
	if n < cap(b.incs) {
		b.incs = b.incs[:n+1]
		hidden := b.incs[n].hidden[:0]
		b.incs[n] = increment{hidden: hidden}
	} else {
		b.incs = append(b.incs, increment{})
	}
	c := &b.incs[n]
	c.pay, c.clipped = *pm, clipped
	*pm = shapeacct.Payment{}
	return n
}

// addSpan records n encoded bytes from offset at as optional bytes of increment inc.
func (b *Batch) addSpan(inc, at, n int) {
	if n > 0 && inc >= 0 {
		b.spans = append(b.spans, incSpan{at, at + n, inc})
	}
}

// recordLen is the encoded length of record r of the batch.
func (b *Batch) recordLen(r *recMark) int {
	n := r.size + b.EnvelopeSize()
	if b.owner.info.Framing == FramingBytes {
		n += varint.SizeVarint(uint64(r.size))
	}
	return n
}

// recordStart is the encoded offset of record i of the batch.
func (b *Batch) recordStart(i int) int {
	at := 0
	for j := range b.recs[:min(i, len(b.recs))] {
		at += b.recordLen(&b.recs[j])
	}
	if i >= len(b.recs) {
		return b.EncodedLen()
	}
	return at
}

// attribute sets the proved scratch of every increment to what of it the
// encoded bytes [from, to) of the batch hold: its encoded ranges there.
func (b *Batch) attribute(from, to int) {
	for i := range b.incs {
		b.incs[i].proved = 0
	}
	for _, sp := range b.spans {
		if n := min(to, sp.hi) - max(from, sp.lo); n > 0 {
			b.incs[sp.inc].proved += uint64(n)
		}
	}
}

// opaqueBefore is the hidden envelopes of increment c whose write starts
// before encoded offset end: what the carrier may have sent of them.
func (b *Batch) opaqueBefore(c *increment, end int) uint64 {
	var n uint64
	for _, h := range c.hidden {
		if b.recordStart(h.record) < end {
			n += uint64(h.bytes)
		}
	}
	return n
}

// settleIncrements ends every increment of the batch on a terminal
// result. With unknown the carrier may have taken the encoded bytes up to
// end: what of each increment lies there, and the hidden envelopes of the
// writes that start there, stay unresolved. The rest returns.
func (s *Session) settleIncrements(b *Batch, unknown bool, end int) {
	bk := s.book()
	if unknown {
		b.attribute(b.shapePrefix, end)
	}
	for i := range b.incs {
		c := &b.incs[i]
		if unknown {
			n := c.proved + b.opaqueBefore(c, end)
			if end == b.EncodedLen() {
				n = c.pay.Left()
			}
			bk.Unknown(&c.pay, n)
		}
		bk.Settle(&c.pay)
	}
	b.incs = b.incs[:0]
	b.spans = recycleScratch(b.spans, &b.smallSpans)
}

// JoinWrite carries the plan and the resulting payment through a
// single Join message. The session owner calls Complete with its terminal
// prefix.
type JoinWrite struct {
	shaping.UnitPlan
	Changed  <-chan struct{}
	s        *Session
	reply    *PeerJoin
	sc       *shapeacct.Scope // the accounts of the attachment it is written for
	pay      shapeacct.Payment
	pipe     uint64
	reserved uint64
	second   int64
	offset   int
}

// recheck drops the optional layout if its policy changed during the callback or wait.
func (w *JoinWrite) recheck() {
	if w != nil {
		select {
		case <-w.Changed:
			w.UnitPlan = shaping.UnitPlan{}
		default:
		}
	}
}

// room is the optional bytes of a message of base bytes with physical room
// under the plan, cut to what its charge admits on attachment sc.
func (w *JoinWrite) room(s *Session, sc *shapeacct.Scope, base, physical int) int {
	if w == nil || w.UnitPlan == (shaping.UnitPlan{}) {
		return 0
	}
	admitted := s.book().Room(sc, s.payCharge(shaping.ClassHandshake, w.Charge))
	return shaping.HandshakeRoom(base, int(min(uint64(max(physical, 0)), admitted)), &w.UnitPlan)
}

// prepare reserves and commits the extra optional bytes of the message,
// which start offset bytes into it.
func (w *JoinWrite) prepare(s *Session, pipe uint64, sc *shapeacct.Scope, extra, offset int) {
	if w == nil {
		return
	}
	b := s.book()
	w.s, w.pipe, w.sc, w.offset, w.second = s, pipe, sc, offset, s.shapeSecond()
	w.reserved, w.reply = 0, nil
	if extra > 0 {
		w.reserved = b.Pay(&w.pay, sc, s.payCharge(shaping.ClassHandshake, w.Charge), uint64(extra))
	}
	b.Commit(&w.pay)
}

// Complete settles this message once, using only its proved carrier prefix.
func (w *JoinWrite) Complete(prefix int, unknown bool) {
	if w == nil || w.s == nil {
		return
	}
	s := w.s
	w.s = nil
	b := s.book()
	proved := uint64(max(prefix, 0))
	extra := min(w.reserved, uint64(max(prefix-w.offset, 0)))
	b.Prove(&w.pay, extra)
	// Only the unpadded prefix is baseline; the padding still counts as
	// wire bytes.
	b.Ordinary(w.sc, w.second, proved-extra, false)
	if w.reply != nil {
		w.reply.replyOut = proved
	} else {
		s.observeHandshake(w.pipe, proved)
	}
	if unknown {
		b.Unknown(&w.pay, w.pay.Left())
	}
	b.Settle(&w.pay)
}

func validCost(extra uint64, delay time.Duration, b *shaping.Budget, l shaping.Limits) bool {
	if b == nil {
		return extra == 0 && delay == 0
	}
	return (extra == 0 || !l.NoPadding) && (delay == 0 || !l.NoPause && delay > 0 && delay <= l.DelayLimit(*b))
}

// The encoder knows the original message and its framing. Here we can
// check receipt consistency and policy, including the declared allowance.
func validHandshake(h shaping.HandshakeWrites, b *shaping.Budget, l shaping.Limits) bool {
	for i, u := range h {
		if u == (shaping.HandshakeWrite{}) {
			continue
		}
		if u.At.IsZero() || i > 0 && (h[0].At.IsZero() || u.At.Before(h[0].At)) || u.Allowance > join.HandshakeFloor ||
			u.Extra > u.Allowance || u.Extra != 0 && u.Charge == (shaping.HandshakeCharge{}) || !validCost(u.Extra, u.Delay, b, l) {
			return false
		}
	}
	return true
}

// ParameterResult reports complete record bytes or a proved partial
// prefix. A carrier can report a full record alongside a terminal error.
type ParameterResult struct {
	Bytes, PartialBytes uint64
	Err                 error
}

// CompleteParameters consumes the sole result for a reserved position.
func (s *Session) CompleteParameters(result ParameterResult) {
	res := s.pendingParams
	if res == nil {
		return
	}
	s.pendingParams = nil
	if r := res.offer; r != nil && r.scope != nil {
		s.settleOffer(s.pipe(0), r)
	}
	complete := result.Bytes == res.size && result.PartialBytes == 0
	s.accountParameters(result.Bytes+result.PartialBytes, complete)
	if result.Err == nil && complete {
		s.parametersWritten()
	}
}

func dispatchSecond(offset time.Duration) int64 {
	second := int64(offset / time.Second)
	if offset%time.Second < 0 {
		second--
	}
	return second
}

// AdmitHandshake transfers a proved Establish once, when its carrier
// attaches, as one unit: its ordinary bytes to their dispatch bins and its
// optional bytes to the accounts of the charge that admitted them, where
// the instances of the new attachment start. If it only adds an inbound
// direction, its messages cannot charge or discard a surviving outbound
// attachment's pipe accounts. An unsuccessful transfer leaves no readings
// of the new outbound attachment.
func (s *Session) AdmitHandshake(pipe uint64, outbound bool, writes shaping.HandshakeWrites, wallNow time.Time) bool {
	var p *Pipe
	if outbound {
		p = s.pipe(pipe)
	}
	return s.admitHandshake(p, scopeOf(p), HandshakePayment{Writes: writes, WallNow: wallNow})
}

// AdmitBootstrap reserves the offer together with any Establish receipts.
// Its terminal write observation is joined by CompleteParameters.
func (s *Session) AdmitBootstrap(writes shaping.HandshakeWrites, wallNow time.Time) bool {
	payment := HandshakePayment{Writes: writes, WallNow: wallNow}
	if res := s.pendingParams; res != nil {
		payment.Offer = res.offer
	}
	p := s.pipe(0)
	return s.admitHandshake(p, scopeOf(p), payment)
}

// An inbound Join pays against the scope opened by its Reply, before p
// is published or the session displaces any other attachment.
func (s *Session) admitHandshake(p *Pipe, sc *shapeacct.Scope, payment HandshakePayment) bool {
	writes, wallNow, offer := payment.Writes, payment.WallNow, payment.Offer
	if writes == (shaping.HandshakeWrites{}) && offer == nil {
		return true
	}
	book := s.book()
	if !validHandshake(writes, s.cfg.ShapeBudget, s.cfg.ShapeLimits) {
		book.Discard(sc)
		return false
	}
	second := func(u *shaping.HandshakeWrite) int64 {
		// External Establish receipts use host time.
		return dispatchSecond(time.Duration(s.now.Sub(s.start)) - max(wallNow.Sub(u.At), 0))
	}
	var record *shapeacct.RecordPayment
	if offer != nil {
		if !validCost(offer.cost.Extra, offer.Delay, s.cfg.ShapeBudget, s.cfg.ShapeLimits) {
			book.Discard(sc)
			return false
		}
		record = &offer.cost
	}
	if !book.TransferHandshake(sc, writes[:], second, record) {
		return false
	}
	if offer != nil {
		offer.scope = sc
	}
	for _, u := range writes {
		if u.At.IsZero() {
			continue
		}
		s.observeHandshakeOn(p, satAdd(u.Baseline, u.Extra))
		if book.Enabled() && u.Delay > 0 {
			sh := s.shapeSess()
			sh.noteDelay(u.Delay)
			sh.addStall(u.Delay)
		}
	}
	return true
}
