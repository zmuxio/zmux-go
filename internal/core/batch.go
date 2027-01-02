package core

import (
	"math/bits"
	"sync"

	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// Batch is the output of one PollTransmit: records for one outbound lane, as
// header bytes in an arena and referenced payloads.
// The driver writes Bufs and then reports the write with WriteDone, which
// releases the referenced blocks. A Batch is reused across polls.
type Batch struct {
	poolClass      int
	layout         ordinaryLayout
	group          ordinaryGroup
	payload        []bseg
	tail           []bseg
	headers        [][2]int
	layoutHandoffs []batchHandoff

	incs                         []increment // the increments of its units
	spans                        []incSpan   // encoded byte ranges of the increments
	priced                       [][2]int    // scratch of a layout's added framing ranges
	hidden                       []envelopeCost
	selecting                    *ordinaryGroup
	writes                       []carrierWrite
	shapePrefix, coverOffset     int
	shapeRecords, shapeRecordEnd int
	owner                        *outLane
	shape                        *pipeShape
	arena                        []byte
	segs                         []bseg
	recs                         []recMark
	handoffs                     []batchHandoff
	pins                         []pin
	touched                      []*Stream            // scratch for lane position accounting during assembly, each once
	touchedSet                   map[*Stream]struct{} // the directions in touched
	touchedUnbound               int                  // those of touched not bound to a lane when touched
	pieces                       []pendPiece          // scratch for the frame currently being assembled

	bufs          [][]byte
	msgs          [][]byte             // Messages' result, reused
	mbuf          carrierio.FlatBuffer // message and flat-write storage, reused
	cover         coverResult
	deferredCover *deferredCover
	obs           obsDispatch      // the pipe instance's observation of this submission
	second        int64            // the dispatch bin of its ordinary bytes
	scope         *shapeacct.Scope // the accounts of the attachment it is written on
	n             int
	pos           uint64 // the lane position bytes of the batch, owed to WriteDone
	// Pipe and Lane the batch was produced for.
	Pipe                                uint64
	Lane                                uint64
	smallArena, smallFlat               uint8
	smallSegs, smallRecs, smallPins     uint8
	smallLayout, smallParts, smallSpans uint8
	discardOnPut                        bool
	sharedArena                         bool
	provisional                         bool
	trackProgress                       bool
	shapeProgress                       bool
	// Shutdown asks the driver to end the write side gracefully after
	// writing the batch (after CONNECTION_CLOSE, a drained pipe).
	Shutdown bool
}

type bseg struct {
	pin    pin // what keeps ext alive (none: owned bytes)
	ext    []byte
	a0, a1 int
}

type recMark struct {
	firstSeg             int // the Size segment (byte framing) or the first frame segment
	endSeg               int
	size                 int    // frames bytes
	paced                uint32 // encoded DATAGRAM and nonempty STREAM frames, including copies
	own                  uint32 // confirmed own bytes earned by this complete record
	coverStart, coverLen uint16 // frame-relative padding range
	flags                recordFlags
	data, control        bool
	eliciting            bool
}

// A short tail or ACK following a bulk write should not repeatedly shrink
// the bulk workspace. Group idle batches by the amount of pending payload,
// from inline writes up to one default batch. Each class shrinks against
// its actual use. The class is a cache hint and never limits a write.
var batchPools = make([]sync.Pool, 1+bits.Len64(DefaultBatch/inlineSendLimit))

func takeBatch(class int) *Batch {
	if b, ok := batchPools[class].Get().(*Batch); ok {
		return b
	}
	return &Batch{poolClass: class}
}

// TakeBatch selects the workspace before a new poll, after WriteDone.
func (s *Session) TakeBatch(b *Batch) *Batch {
	class := bits.Len64(min(s.unsent, DefaultBatch) / inlineSendLimit)
	if b != nil {
		// A changing backlog need not move a busy writer between pools.
		// Keep its scratch until it parks or switches to/from inline work.
		if (b.poolClass == 0) == (class == 0) {
			b.poolClass = class
			return b
		}
		PutBatch(b)
	}
	return takeBatch(class)
}

// GetBatch returns an empty batch.
func GetBatch() *Batch { return takeBatch(0) }

// carriesData reports whether a record holds what the limiter paces.
func (b *Batch) carriesData() bool {
	for i := range b.recs {
		if b.recs[i].paced != 0 {
			return true
		}
	}
	return false
}

// PutBatch gives back a batch whose write was reported (WriteDone).
func PutBatch(b *Batch) {
	b.release() // a batch never reported (its writer failed) still pins blocks
	b.reset()
	b.Pipe, b.Lane = 0, 0
	b.bufs = recycle(b.bufs)
	b.msgs = recycle(b.msgs)
	if !b.discardOnPut {
		batchPools[b.poolClass].Put(b)
	}
}

// Len returns the number of bytes in the batch.
func (b *Batch) Len() int { return b.n }

// Tally counts complete records in the bytes the carrier accepted. For
// message framing the transport reports message sizes; protocol accounting
// uses the canonical Size width in both framing modes.
func (b *Batch) Tally(written int, framed bool, sealedOverhead int) (bytes, records, partial uint64) {
	for _, rec := range b.recs {
		size := rec.size + varint.SizeVarint(uint64(rec.size))
		onCarrier := size
		if framed {
			onCarrier = rec.size
		}
		if written < onCarrier {
			return bytes, records, uint64(max(written, 0))
		}
		written -= onCarrier
		if sealedOverhead != 0 {
			size = rec.size + sealedOverhead
		}
		bytes += uint64(size)
		records++
	}
	return bytes, records, 0
}

// RequireProgress asks message carriers to preserve the completed record prefix.
func (b *Batch) RequireProgress() { b.trackProgress = true }

// Only completed nonempty samples count. One quarter of the capacity
// or less for four consecutive uses retires the current backing.
func shrinkScratch(low *uint8, capacity, used, floor int) bool {
	if used == 0 {
		return false
	}
	if capacity <= floor || used > capacity/4 {
		*low = 0
		return false
	}
	*low++
	if *low < 4 {
		return false
	}
	*low = 0
	return true
}

// Give descriptor arrays the same cooldown as byte scratch. An isolated
// short batch must release references, but need not resize the arrays.
func recycleScratch[T any](s []T, low *uint8) []T {
	if shrinkScratch(low, cap(s), len(s), 8) {
		return recycle(s)
	}
	clear(s)
	return s[:0]
}

// reset empties the batch for reuse. Only the session owner can settle its
// payments (WriteDone or DiscardBatch); pooling may run outside the lock.
func (b *Batch) reset() {
	if len(b.incs) != 0 {
		panic("zmux: reusing a batch with unsettled increments")
	}
	if b.sharedArena {
		b.arena = nil
		b.sharedArena = false
	}
	b.spans = b.spans[:0]
	l := &b.layout
	if l.peakRecords != 0 {
		l.records = recycleScratch(l.records[:l.peakRecords], &b.smallLayout)
		l.parts = recycleScratch(l.parts[:l.peakParts], &b.smallParts)
		l.peakRecords, l.peakParts = 0, 0
	}
	// Repeated short tails and ACKs share the current bulk poll's
	// class. Keep its byte scratch across isolated small samples. Once
	// demand stays low let the next actual payload size its replacement.
	if shrinkScratch(&b.smallArena, cap(b.arena), len(b.arena), inlineSendLimit) {
		b.arena = nil
	}
	b.arena = b.arena[:0]
	if shrinkScratch(&b.smallFlat, cap(b.mbuf), b.n, blockSize) {
		b.mbuf = nil
	}
	b.clearTouched()
	b.pieces = recycle(b.pieces)

	b.segs = recycleScratch(b.segs, &b.smallSegs)
	b.selecting = nil
	b.writes = recycle(b.writes)
	b.shapePrefix, b.coverOffset = 0, 0
	b.shapeRecords, b.shapeRecordEnd, b.shapeProgress = 0, 0, false
	b.recs = recycleScratch(b.recs, &b.smallRecs)
	b.n = 0
	b.pos = 0
	b.owner, b.shape, b.cover, b.provisional, b.obs = nil, nil, coverResult{}, false, obsDispatch{}
	b.deferredCover = nil
	b.second, b.scope = 0, nil
	b.trackProgress = false
	b.Shutdown = false
}

func (b *Batch) clearTouched() {
	old := cap(b.touched)
	b.touched = recycle(b.touched)
	if cap(b.touched) < old {
		b.touchedSet = nil
	} else {
		clear(b.touchedSet)
	}
	b.touchedUnbound = 0
}

// touch lists st among the directions the batch carries, once. Bindings
// change only when a batch is produced (bindBatch), on acknowledgement or
// when a direction ends, never while a batch is assembled, so whether st
// was bound when touched stays true until the batch is produced.
func (b *Batch) touch(st *Stream, bound bool) {
	if _, ok := b.touchedSet[st]; ok {
		return
	}
	if b.touchedSet == nil {
		b.touchedSet = make(map[*Stream]struct{})
	}
	b.touchedSet[st] = struct{}{}
	b.touched = append(b.touched, st)
	if !bound {
		b.touchedUnbound++
	}
}

// Bufs returns the batch as iovecs (byte framing).
func (b *Batch) Bufs() [][]byte {
	b.bufs = recycle(b.bufs)
	for _, sg := range b.segs {
		b.bufs = append(b.bufs, b.seg(sg))
	}
	return b.bufs
}

func (b *Batch) seg(sg bseg) []byte {
	if sg.ext != nil {
		return sg.ext
	}
	return b.arena[sg.a0:sg.a1]
}

// RecordCount and RecordSize describe a message-framed batch before
// allocating the carrier's output or consuming any sealing nonces.
func (b *Batch) RecordCount() int     { return len(b.recs) }
func (b *Batch) RecordSize(i int) int { return b.recs[i].size }

// AppendMessage gathers record i directly into the caller's output.
func (b *Batch) AppendMessage(dst []byte, i int) []byte {
	r := &b.recs[i]
	for _, sg := range b.segs[r.firstSeg:r.endSeg] {
		dst = append(dst, b.seg(sg)...)
	}
	return dst
}

// Messages returns one flat message per record (message framing). The messages share storage that the batch reuses: they are valid
// until the next call or PutBatch, and a carrier must not retain them.
func (b *Batch) Messages() [][]byte {
	buf := b.mbuf.Reserve(b.n)
	b.msgs = recycle(b.msgs)
	for i := range b.recs {
		start := len(buf)
		buf = b.AppendMessage(buf, i)
		b.msgs = append(b.msgs, buf[start:len(buf):len(buf)])
	}
	return b.msgs
}

// Flat returns an owned copy of the complete encoded batch.
func (b *Batch) Flat() []byte {
	return b.appendFlat(make([]byte, 0, b.n))
}

// FlatView returns the encoded byte-stream batch for one synchronous write.
// The writer must stop using it before the driver polls again or pools the
// Batch. Parking a lane returns this storage with the batch.
func (b *Batch) FlatView() []byte {
	if len(b.segs) == 1 {
		return b.seg(b.segs[0])
	}
	return b.appendFlat(b.mbuf.Reserve(b.n))
}

func (b *Batch) appendFlat(out []byte) []byte {
	for _, sg := range b.segs {
		out = append(out, b.seg(sg)...)
	}
	return out
}

// DiscardBatch drops a batch whose write is never reported. Its caller
// reports any uncertain carrier progress first, with ShapeWriteUnknown.
func (s *Session) DiscardBatch(b *Batch) {
	if len(b.incs) != 0 {
		s.settleIncrements(b, false, 0)
	}
	b.Discard()
	b.owner = nil
}

// Discard releases the references of a batch without settling its accounts.
// Use DiscardBatch for a batch the session's writer built or handed off.
func (b *Batch) Discard() {
	b.settleHandoffs(0)
	b.release()
}

// release drops the block references of a written batch.
func (b *Batch) release() {
	var returned blockReturns
	defer returned.settle()
	for _, p := range b.pins {
		returned.release(p)
	}
	b.pins = recycleScratch(b.pins, &b.smallPins)
}

// writeCtx is the part of a recWriter that outlives building: handOff,
// afterBatch, acknowledgement send-order bookkeeping (ackState.onSent) and
// multipath retention (mpAfterBatch, retainBatch) read it once the batch is
// written. The rest of recWriter is build-time scratch. A frozen layout part
// takes the frozen writer's writeCtx whole and adjusts only what a part
// genuinely changes (writeCtx.part), so a new field here reaches both paths.
type writeCtx struct {
	pipe               *Pipe // the pipe of the batch (multipath retention)
	abandonsSent       []*Pipe
	descs              []recDesc
	recs               int
	elicEnd            int    // batch bytes up to the end of the last ack-eliciting record
	epochAnswer        uint64 // the epoch of a SESSION_EPOCH answer written, 0: none
	relief             bool   // the PIPE_ACK of the running relief was written
	framing            Framing
	delayed            bool // the next record waits for its shaping delay
	anyElic            bool // the batch has an ack-eliciting byte
	activity           bool // an activity frame was written
	traffic            bool // a traffic frame: an activity frame but QX_PING
	onlyPing           bool // records so far carry only QX_PING requests and PADDING
	closed             bool // nothing else: CONNECTION_CLOSE written, or laneOnly
	laneOnly           bool // only the lane's first record (TP or PIPE_LANE), without shutdown
	revalPing          bool // the PIPE_PING of a revalidation was written
	pingWritten        bool // a PIPE_PING was written
	suspPing           bool // it is the PIPE_PING of a suspicion
	controlFull        bool // a queued control frame needs another batch
	capped             bool // the batch's or the carrier's bound stopped it while data may wait
	newData            bool // stream data other than redundant copies was written
	deliveryRestricted bool
	streamWrite        bool
}

// recWriter builds records into a batch.
type recWriter struct {
	writeCtx
	// Only the next ordinary frame accepted by this poll can turn the
	// previous ordinary group's terminal Flush into a carrier boundary.
	pendingFlush  *pipeShape
	pendingHeader frameRange
	headerSpans   [][2]int
	// The shaped writer fixes optional boundaries after ordinary selection.
	group *ordinaryGroup
	// An already pinned, selected tail uses these segments instead of repinning.
	tailSegs  []bseg
	b         *Batch
	stopShape *pipeShape
	quality   *ackState // PIPE_QUALITY source for the records of qualityOn
	qualityOn *Pipe
	// Bytes stream data leaves in the next record for a report that is due.
	reportRoom int
	sh         *pipeShape
	// The shaping gate of the batch's pipe, read live: a gate that a
	// record's plan sets in the middle of the batch applies to the data
	// written after it.
	gate     *pipeShape
	pend     pendStream
	recMax   int // largest Size (frames bytes) of a record
	budget   int // bytes left in the batch
	sizeSeg  int
	recBytes int
	// The batch pins from pendPins on are the pending frame's, in piece
	// order: pieces are pinned when added (their stream may release its
	// bytes before the frame is encoded) and flushPend releases the pins
	// of those it copies.
	pendPins int
	// Stream data opens no further record once the batch holds this many
	// bytes (nextRecord); 0: one record.
	recBound, streamBound                                int
	dataSpent                                            uint64 // stream data bytes charged to the room
	copied                                               uint64 // the part of dataSpent that redundant copies of data on another pipe took
	baseFrames, padStart, padLen, lengthStart, lengthLen int
	// The open record's increment laid out and not paid yet, and the
	// batch's increments of the open record and of its cover (-1: none).
	recAdded                             uint64
	recInc, coverInc                     int
	qualityStart, qualityLen             int
	qualityLengthStart, qualityLengthLen int
	coverStart, coverLen                 int
	dataRoom                             int64  // stream data the limiter lets through; <0: no limit
	gateGen                              uint64 // gate generation the batch follows
	gateBase                             uint64 // dataSpent when that gate took effect in the batch
	recordOwn, recordPaced               uint32
	open                                 bool
	datagramPlanning                     bool // a DATAGRAM is opening the next record
	elicit                               bool // the open record has an ack-eliciting frame
	retain                               bool
	history                              *historyLog
	funding                              *historyFunding
	// The charge of the plan that asked for pendingFlush.
	pendingFlushCharge           shaping.Charge
	flags                        recordFlags
	exact, rendering, writeStart bool
	newData                      bool // new stream data was written (idle copy)
	dataOut, controlOut, setup   bool
	mergeCover                   bool
	gateShut                     bool // that gate holds stream data for the rest of the batch
	gateOn                       bool // gateGen and gateBase are set
	gateWaiting                  bool // data encountered a shaping gate during this batch
	oversize                     bool // an unsplittable frame was longer than recMax: it could never be written
}

// batchRecBound is the bytes after which stream data opens no further
// record in a batch: the ceiling of the write-call bound, so that a batch of many small records
// does not hold a call longer than one full record does.
const batchRecBound = 64 << 10

// nextRecord closes the open record when it can take no further stream
// data and reports whether a following record may carry more: the batch
// stays within its record bound with the next record at its planned size
// (a full-size record goes alone) and the limiter and the shaping gate let data
// through. The following record is planned (shaping) when room is next
// asked; a delayed plan ends the batch there.
func (w *recWriter) nextRecord() bool {
	if !w.open || w.recBytes+w.pendLen(false) == 0 || w.closed || w.dataHeld() {
		return false
	}
	if w.b.n+w.pendLen(true) >= w.recBound {
		w.capped = true
		return false
	}
	w.end()
	r := w.room()
	if r > 0 && w.b.n+w.sizeCost()+r > w.recBound {
		// The next record, at its planned size, would pass the bound.
		w.capped = true
		return false
	}
	return r > 0
}

// pendPiece is one buffer segment of a pending STREAM frame.
type pendPiece struct {
	pin  pin
	data []byte
}

type pendStream struct {
	pin     pin
	data    []byte
	id      uint64
	off     uint64
	n       int // total data bytes across all pieces
	on      bool
	fin     bool
	dg      bool // a DATAGRAM instead of STREAM
	dgNoLen bool
	finOnly bool
}

// blocked reports a batch that can take no record now: the record it
// would open is delayed by its shaping plan.
func (w *recWriter) blocked() bool {
	if w.sh != nil && !w.open && !w.delayed {
		w.sh.prep(w)
	}
	return w.delayed
}

func (w *recWriter) init(b *Batch, framing Framing, recMax, budget int) {
	w.start(b, writeCtx{framing: framing, onlyPing: true})
	w.recMax, w.budget = recMax, budget
}

// start is the one construction of a writer: the batch, its completion
// context and the build-time defaults (no limiter bound, the record bound).
func (w *recWriter) start(b *Batch, ctx writeCtx) {
	*w = recWriter{writeCtx: ctx, b: b, dataRoom: -1, recBound: batchRecBound, recInc: -1, coverInc: -1}
}

// sizeCost returns the bytes a new record's Size field costs.
func (w *recWriter) sizeCost() int {
	if w.framing == FramingRecords {
		return 0
	}
	return varint.SizeVarint(uint64(w.recMax))
}

// room returns the frame bytes that still fit in the open record (or a new
// one) within the batch budget.
func (w *recWriter) room() int {
	if w.closed || w.blocked() {
		return 0
	}
	if w.open {
		r := w.max() - w.recBytes - w.pendLen(true)
		if b := w.budget - w.pendLen(true); b < r {
			r = b
		}
		return r
	}
	r := w.max()
	if b := w.budget - w.sizeCost(); b < r {
		r = b
	}
	return r
}

func (w *recWriter) pendLen(withLen bool) int {
	if !w.pend.on {
		return 0
	}
	if w.pend.dg {
		l := 1 + w.pend.n
		if withLen && !w.pend.dgNoLen {
			l += varint.SizeVarint(uint64(w.pend.n))
		}
		return l
	}
	return wire.StreamHeaderLen(w.pend.id, w.pend.off, w.pend.n, withLen) + w.pend.n
}

// begin opens a record when none is open.
func (w *recWriter) begin() {
	if w.open {
		return
	}
	if w.sh != nil && !w.rendering {
		w.sh.prep(w)
		if w.pendingFlush != nil && w.sh != nil {
			w.acceptTerminalFlush()
		}
		if w.exact && (w.sh != nil && (w.sh.plan.MaxLen > 0 || w.sh.plan.Flush)) {
			g := &w.b.group
			*g = ordinaryGroup{frames: g.frames, earned: g.earned, receipts: g.receipts, startBytes: w.b.n, budget: w.budget, descStart: len(w.descs), receiptStart: len(w.b.handoffs)}
			w.group = g
			w.b.selecting = w.group
		}
	}
	w.open = true
	w.recBytes = 0
	w.elicit = false
	w.sizeSeg = len(w.b.segs)
	if w.framing == FramingBytes {
		w.b.segs = append(w.b.segs, bseg{}) // filled at end()
	}
}

// fits reports whether a frame of n bytes fits, opening a record if needed.
// A frame that does not fit, header included, waits.
func (w *recWriter) fits(n int) bool {
	if w.closed || w.blocked() {
		return false
	}
	if w.open {
		m := w.max()
		if w.recBytes+w.pendLen(true) == 0 {
			m = w.recMax // a record takes its first frame
		}
		return w.recBytes+w.pendLen(true)+n <= m && w.pendLen(true)+n <= w.budget
	}
	return n <= w.recMax && w.sizeCost()+n <= w.budget
}

// newRecordFits is fits for a fresh record.
func (w *recWriter) newRecordFits(n int) bool {
	return !w.closed && !w.delayed && n <= w.recMax && w.sizeCost()+n <= w.budget-w.openCost()
}

func (w *recWriter) openCost() int {
	if !w.open {
		return 0
	}
	return w.pendLen(false)
}

// frame appends frame bytes built by f to the open record.
func (w *recWriter) frame(n int, elicit bool, f func([]byte) []byte) bool {
	return w.controlFrame(n, elicit, false, f)
}

// controlFrame appends a control frame, with repeated protocol information
// excluded from original-byte and outbound-activity attribution.
func (w *recWriter) controlFrame(n int, elicit, repeated bool, f func([]byte) []byte) bool {
	if n > w.recMax {
		// No record holds it (the carrier record floor keeps
		// every such frame within recMax): not a wait the
		// caller may retry, so PollTransmit fails the session.
		w.oversize = true
		return false
	}
	if !w.fits(n) {
		if !w.open || !w.newRecordFits(n) {
			w.controlFull = !w.delayed && !w.closed
			return false
		}
		w.end()
		if !w.fits(n) {
			w.controlFull = !w.delayed && !w.closed
			return false
		}
	}
	w.begin()
	w.flushPend(true)
	a0 := len(w.b.arena)
	w.b.arena = f(w.b.arena)
	l := len(w.b.arena) - a0
	w.b.segs = append(w.b.segs, bseg{a0: a0, a1: len(w.b.arena)})
	w.recBytes += l
	w.budget -= l
	w.b.n += l
	if elicit {
		w.elicit = true
	}
	var own int
	var setup bool
	var flags recordFlags
	if w.exact {
		t, _ := varint.ConsumeVarint(w.b.arena[a0:])
		flags = controlRecordFlags(t)
		w.flags |= flags
	}
	if !repeated {
		t, _ := varint.ConsumeVarint(w.b.arena[a0:])
		switch t {
		case wire.TypeTransportParams, wire.TypePipeLane, wire.TypeCloseTransport, wire.TypeCloseApp:
			w.setup, setup = true, true
		case wire.TypePadding:
		default:
			w.recordOwn += uint32(l)
			w.controlOut = true
			own = l
		}
	}
	if g := w.group; g != nil {
		g.frames = append(g.frames, ordinaryFrame{control: w.b.segs[len(w.b.segs)-1], size: l, own: own, setup: setup, elicit: elicit, flags: flags})
	}
	return true
}

// stream adds a STREAM frame; its header is decided when the record ends
// or the next frame follows (LEN elided on the last frame).
func (w *recWriter) stream(id, off uint64, data []byte, pn pin, fin bool, own int) bool {
	if !w.historyRoom(len(w.descs) + 1) {
		return false
	}
	if pd := &w.pend; w.open && pd.on && !pd.dg && !pd.fin && pd.id == id && pd.off+uint64(pd.n) == off && len(data) > 0 {
		// A contiguous continuation joins the pending frame.
		grow := wire.StreamHeaderLen(id, pd.off, pd.n+len(data), true) + len(data) -
			wire.StreamHeaderLen(id, pd.off, pd.n, true)
		if w.recBytes+w.pendLen(true)+grow <= w.max() && w.pendLen(true)+grow <= w.budget {
			w.b.pieces = append(w.b.pieces, pendPiece{data: data, pin: pn})
			pd.n += len(data)
			pd.fin = fin
			if !pn.none() {
				pn.ref()
				w.b.pins = append(w.b.pins, pn)
			}
			w.streamActivity(own, fin)
			return true
		}
	}
	n := wire.StreamHeaderLen(id, off, len(data), true) + len(data)
	if !w.fits(n) {
		if !w.open || !w.newRecordFits(n) {
			return false
		}
		w.end()
		if w.blocked() || !w.fits(n) { // the next record's plan may hold less (as frame)
			return false
		}
	}
	w.begin()
	w.flushPend(true)
	if off == 0 {
		w.streamFirstFrame(id)
	}
	w.pend = pendStream{on: true, id: id, off: off, data: data, pin: pn, fin: fin, n: len(data)}
	w.pendPins = len(w.b.pins)
	if !pn.none() {
		// Pinned now: the stream may release its bytes before the frame is
		// encoded; a referenced piece keeps the block alive until
		// WriteDone, a copied one until flushPend.
		pn.ref()
		w.b.pins = append(w.b.pins, pn)
	}
	w.elicit = true
	w.activity, w.traffic = true, true
	w.onlyPing = false
	w.streamActivity(own, fin)
	return true
}

func (w *recWriter) streamActivity(own int, fin bool) {
	if g := w.group; g != nil {
		g.pendingOff = w.pend.off
		if own > 0 {
			g.earned = append(g.earned, frameRange{frame: len(g.frames), start: w.pend.n - own, end: w.pend.n})
		}
	}
	if own > 0 {
		w.recordOwn += uint32(own)
		w.dataOut = true
	} else if own == 0 && fin {
		w.controlOut = true
		w.pend.finOnly = true
	}
}

// datagram adds a DATAGRAM frame (LEN elided when last).
func (w *recWriter) datagram(data dgramView, handoff *Handoff, frameMax uint64, own int) (ok, never bool) {
	w.datagramPlanning = true
	defer func() { w.datagramPlanning = false }()
	capy := min(uint64(w.recMax), frameMax)
	n := datagramFrameLen(data.len(), true)
	if uint64(n) > capy {
		// Only without its Length field, as the last frame of a record,
		// with optional padding preceding it.
		last := datagramFrameLen(data.len(), false)
		if uint64(last) > capy {
			return false, true
		}
		if w.open {
			w.end()
			if w.blocked() {
				return false, false
			}
		}
		if !w.newRecordFits(last) {
			return false, false
		}
		w.addDatagram(data, handoff, own)
		w.pend.dgNoLen = true
		w.end()
		return true, false
	}
	if !w.fits(n) {
		if !w.open || !w.newRecordFits(n) {
			return false, false
		}
		w.end()
		if w.blocked() || !w.fits(n) {
			return false, false
		}
	}
	w.addDatagram(data, handoff, own)
	return true, false
}

// addDatagram makes data the pending DATAGRAM frame of the open record.
func (w *recWriter) addDatagram(data dgramView, handoff *Handoff, own int) {
	w.begin()
	w.flushPend(true)
	w.pend = pendStream{on: true, data: data.head, dg: true, n: data.len()}
	if g := w.group; g != nil {
		g.datagramOwn = own
		g.pendingOff = 0
	}
	w.pendPins = len(w.b.pins)
	if data.storage != nil {
		pn := pin{rb: data.storage, raw: true}
		pn.ref()
		w.b.pins = append(w.b.pins, pn)
		w.pend.pin = pn
	}
	if len(data.payload) != 0 {
		pn := w.pend.pin
		if data.buf != nil {
			pn = pin{rb: data.buf, raw: true}
		}
		if !pn.none() {
			pn.ref()
			w.b.pins = append(w.b.pins, pn)
		}
		w.b.pieces = append(w.b.pieces, pendPiece{data: data.payload, pin: pn})
	}
	if handoff != nil {
		w.b.addHandoff(handoff, 0, handoff.size)
	}
	w.elicit = true
	w.activity, w.traffic = true, true
	w.onlyPing = false
	if own >= 0 {
		w.recordOwn += uint32(own)
		w.dataOut = true
	}
}

// datagramFrameLen returns the bytes of a DATAGRAM frame with n bytes of
// data (Flow and Context ID included): its type, its Length field when
// withLen, the data.
func datagramFrameLen(n int, withLen bool) int {
	if withLen {
		return 1 + varint.SizeVarint(uint64(n)) + n
	}
	return 1 + n
}

// datagramDataMax returns the most data whose DATAGRAM frame fits capy
// bytes, with or without its Length field; 0 when none fits.
func datagramDataMax(capy uint64, withLen bool) int {
	if !withLen {
		return int(max(capy, 1) - 1)
	}
	best := uint64(0)
	for k, top := range [...]uint64{1: 1<<6 - 1, 2: 1<<14 - 1, 4: 1<<30 - 1, 8: varint.MaxVarint} {
		if top != 0 && capy >= 1+uint64(k) {
			best = max(best, min(capy-1-uint64(k), top))
		}
	}
	return int(best)
}

// Coalesce ordinary small send blocks into the encoded header. A borrowed
// receive view already has an independent lifetime and stays a view.
// Use the entire frame size: a short block boundary inside a bulk
// frame can share the same write lifetime as the rest of the frame.
func inlinePayload(size int, pn pin) bool {
	return pn.none() || pn.blk != nil && size < inlineSendLimit
}

const inlineSendLimit = 4096

func (w *recWriter) flushPend(withLen bool) {
	if !w.pend.on {
		return
	}
	p := w.pend
	firstSeg := len(w.b.segs)
	if w.exact {
		w.flags |= flagTraffic
	}
	if w.rendering && w.pendingHeader.end > w.pendingHeader.start {
		w.headerSpans = append(w.headerSpans, [2]int{w.recBytes + w.pendingHeader.start, w.recBytes + w.pendingHeader.end})
	}
	w.pendingHeader = frameRange{}
	w.pend = pendStream{}
	pieces := w.b.pieces
	a0 := len(w.b.arena)
	if p.dg {
		w.b.arena = wire.AppendDatagramHeader(w.b.arena, p.n, withLen && !p.dgNoLen)
	} else {
		w.flags |= flagStream
		w.streamWrite = true
		w.b.arena = wire.AppendStreamHeader(w.b.arena, p.id, p.off, p.n, p.fin, withLen)
	}
	hl := len(w.b.arena) - a0
	if p.dg || p.n > 0 {
		w.recordPaced += uint32(hl + p.n)
	}
	if p.finOnly {
		w.recordOwn += uint32(hl)
	}
	switch {
	case w.rendering:
		w.b.segs = append(w.b.segs, bseg{a0: a0, a1: a0 + hl})
		w.b.segs = append(w.b.segs, w.tailSegs...)
		clear(w.tailSegs)
		w.tailSegs = w.tailSegs[:0]
	case len(pieces) == 0 && inlinePayload(p.n, p.pin):
		w.b.arena = append(w.b.arena, p.data...)
		w.b.segs = append(w.b.segs, bseg{a0: a0, a1: len(w.b.arena)})
		if !p.pin.none() {
			// Its pin is the batch's last.
			p.pin.unref()
			k := len(w.b.pins) - 1
			w.b.pins[k] = pin{}
			w.b.pins = w.b.pins[:k]
		}
	default:
		kept := w.pendPins
		w.b.segs = append(w.b.segs, bseg{a0: a0, a1: a0 + hl})
		for i := -1; i < len(pieces); i++ {
			d, pn := p.data, p.pin
			if i >= 0 {
				d, pn = pieces[i].data, pieces[i].pin
			}
			if inlinePayload(p.n, pn) {
				// Small pieces are copied: they extend the arena segment
				// and need their block no longer.
				b0 := len(w.b.arena)
				w.b.arena = append(w.b.arena, d...)
				if !pn.none() {
					pn.unref()
				}
				if last := &w.b.segs[len(w.b.segs)-1]; last.ext == nil && last.a1 == b0 {
					last.a1 = len(w.b.arena)
				} else {
					w.b.segs = append(w.b.segs, bseg{a0: b0, a1: len(w.b.arena)})
				}
				continue
			}
			w.b.pins[kept] = pn
			kept++
			w.b.segs = append(w.b.segs, bseg{ext: d, pin: pn})
		}
		if kept != len(w.b.pins) {
			clear(w.b.pins[kept:])
			w.b.pins = w.b.pins[:kept]
		}
	}
	if g := w.group; g != nil {
		f := ordinaryFrame{stream: !p.dg, dg: p.dg, size: p.n, id: p.id, off: p.off, fin: p.fin, finOnly: p.finOnly, noLen: p.dgNoLen, elicit: true, own: g.datagramOwn}
		if f.stream && f.off == 0 {
			if st := w.sh.s.streams[f.id]; st != nil {
				f.minimum = int(st.snd.preLen)
			}
		}
		start := len(w.b.payload)
		w.b.payload = sliceSegments(w.b.payload, w.b.segs[firstSeg:], hl, p.n)
		f.payload = w.b.payload[start:]
		g.frames = append(g.frames, f)
	}
	clear(pieces)
	w.b.pieces = pieces[:0]
	l := hl + p.n
	w.recBytes += l
	w.budget -= l
	w.b.n += l
}

// end closes the open record and writes its Size.
func (w *recWriter) end() {
	if !w.open {
		return
	}
	if w.group != nil {
		w.endOrdinaryGroup()
		return
	}
	if a := w.quality; a != nil && a.qualityAdmits(w, w.qualityOn) {
		a.writeQuality(w)
	}
	w.reportRoom = 0
	if w.sh != nil && w.sh.planned && w.recBytes+w.pendLen(false) > 0 {
		w.endShaped()
	} else {
		w.flushPend(false)
	}
	w.endMerge()
	w.open = false
	if w.recBytes == 0 {
		// Nothing was added: drop the reserved Size segment.
		if w.framing == FramingBytes {
			w.b.segs = w.b.segs[:w.sizeSeg]
		}
		return
	}
	first := w.sizeSeg
	if w.framing == FramingBytes {
		a0 := len(w.b.arena)
		w.b.arena = varint.AppendVarint(w.b.arena, uint64(w.recBytes))
		w.b.segs[w.sizeSeg] = bseg{a0: a0, a1: len(w.b.arena)}
		l := len(w.b.arena) - a0
		w.budget -= l
		w.b.n += l
	}
	w.markShapeSpans()
	w.b.recs = append(w.b.recs, recMark{flags: w.flags, firstSeg: first, endSeg: len(w.b.segs), size: w.recBytes, own: w.recordOwn, paced: w.recordPaced,
		data: w.dataOut && !w.setup, control: w.controlOut && !w.setup, eliciting: w.elicit,
		coverStart: uint16(w.coverStart), coverLen: uint16(w.coverLen)})
	w.recordPaced = 0
	w.recordOwn, w.coverStart, w.coverLen = 0, 0, 0
	w.dataOut, w.controlOut, w.setup = false, false, false
	w.flags = 0
	w.writeStart = false
	w.recs++
	if w.elicit {
		w.anyElic = true
		w.elicEnd = w.b.n
	}
}

// max is the largest frames bytes of the open record.
func (w *recWriter) max() int { return w.recMax }

// recordPositionBytes returns the bytes a record counts in positions.
func recordPositionBytes(size int) int {
	return varint.SizeVarint(uint64(size)) + size
}

// spendData charges n bytes of stream data to the limiter's room.
func (w *recWriter) spendData(n uint64) {
	w.dataSpent += n
	if w.dataRoom > 0 {
		w.dataRoom = max(w.dataRoom-int64(n), 0)
	}
}

// dataFit bounds the data bytes of a STREAM frame, room, by the limiter's
// room and the shaping gate.
func (w *recWriter) dataFit(room int) int {
	if w.streamBound != 0 {
		// Reserve the framing overhead as well, including the first record.
		room = min(room, w.streamBound-w.b.n-w.pendLen(true)-(w.room()-room)-w.sizeCost())
	}
	if w.dataRoom >= 0 && int64(room) > w.dataRoom {
		room = int(w.dataRoom)
	}
	if g := w.gateRoom(); g >= 0 && int64(room) > g {
		return int(g)
	}
	return room
}

// dataHeld reports that the limiter or the shaping gate lets no more
// stream data through in this batch.
func (w *recWriter) dataHeld() bool { return w.dataRoom == 0 || w.gateRoom() == 0 }
