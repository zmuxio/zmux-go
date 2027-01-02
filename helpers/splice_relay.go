package helpers

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"reflect"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/limit"
	"github.com/zmuxio/zmux-go/internal/streamref"
	"github.com/zmuxio/zmux-go/varint"
)

type spliceRelay struct {
	progress                          spliceProgress // the one source of result.Bytes and DatagramBytes
	queuedRoots                       map[*core.Buf]int
	onEvent                           func(SpliceEvent)
	batch                             splicePolicy
	batchEnd, sourceBatches           uint64
	reliableSlots, datagramSlots      *spliceSlots
	limit                             zmux.Limiter
	handoffReport                     func(sent, unsent int)
	prefix                            *splicePrefixWatch
	input, target                     *zmux.Stream
	control                           *SpliceControl
	mirror                            *SpliceMirror
	bothFinished                      <-chan struct{}
	reliableDone                      func()
	pause                             *SplicePause
	waitRead, waitWrite, waitDG       <-chan struct{}
	waitBudget                        *core.BudgetWait
	current                           *spliceGroup
	sourceTag, targetTag              string
	hooks                             SpliceHooks
	pendingReliable, pendingDG        []*spliceGroup
	writer                            spliceWriter
	directDGPart                      [1]spliceChunk
	directPart                        [1]spliceChunk
	options                           zmux.DatagramSendOptions
	directDGMember                    [1]spliceMember
	directMember                      [1]spliceMember
	capsule                           spliceCapsule
	result                            SpliceDirection
	directDG                          spliceGroup
	directGroup                       spliceGroup
	limits                            SpliceLimits
	source                            core.SpliceReadState
	flushEnd                          SpliceEnd
	generation, sequence              uint64
	sizes                             spliceUnitSizes
	output, complete                  uint64
	initialOutput                     uint64
	pauseGeneration                   uint64
	queuedItems, queuedBytes          int
	flushAt                           uint64
	preferSource, preferInputDatagram bool
	reverse, packet                   bool
	fin, finished, stopped, dgEnded   bool
	packetPolicy                      zmux.PacketPolicy
	commandOpen                       bool
	currentReady                      bool
	flush                             bool
	streamCapsules                    bool
	tailMark                          uint64
	tailMarked, tailBlocked           bool
}

func (d *spliceRelay) run(ctx context.Context) SpliceDirection {
	streamref.Get(d.input).Peek(func() {
		streamref.Get(d.input).ReadSignal().Watch()
		streamref.Get(d.input).DatagramSignalLocked().Watch()
		d.waitRead, d.waitDG = streamref.Get(d.input).ReadSignal().C, streamref.Get(d.input).DatagramSignal().C
	})
	streamref.Get(d.target).Peek(func() {
		streamref.Get(d.target).WriteSignal().Watch()
		d.waitWrite = streamref.Get(d.target).WriteSignal().C
		d.output = streamref.Get(d.target).Core().SpliceWriteOffset(streamref.Get(d.target).Stream())
		d.streamCapsules = d.packet && streamref.Get(d.target).Core().SpliceResetAt()
	})
	defer streamref.Get(d.input).ReadSignal().Leave()
	defer streamref.Get(d.input).DatagramSignal().Leave()
	defer streamref.Get(d.target).WriteSignal().Leave()
	d.complete = d.output
	d.initialOutput = d.output
	d.commandOpen = d.control != nil
	if d.limit != nil {
		d.reliableSlots = newSpliceSlots(d.limits.ReliableCleanupSlots)
		d.datagramSlots = newSpliceSlots(d.limits.DatagramCleanupSlots)
	}
	tally, lim := new(SpliceHandoffs), limit.Protect(d.limit)
	if d.limit != nil {
		d.limit = limit.Guard{L: spliceReservationLimiter{d.limit, tally}}
	}
	d.result.Handoffs = tally
	d.handoffReport = func(sent, unsent int) {
		if lim != nil {
			lim.Refund(int64(unsent))
		}
		(*streamref.Tally)(tally).Complete(sent, unsent, lim != nil)
	}
	steps := 0
	for !d.stopped {
		select {
		case <-d.bothFinished:
			d.stopped = true
			continue
		default:
		}
		progress := d.observe(ctx)
		if d.stopped {
			break
		}

		progress = d.command(ctx) || progress
		if !d.finished {
			progress = d.reliableStep(ctx) || progress
		}
		if !d.stopped && !d.flush {
			progress = d.datagramStep(ctx) || progress
		}
		if !progress {
			d.wait(ctx)
			steps = 0
		} else if steps++; steps == 64 {
			// A permanently readable source (including a chain of
			// drops) should not monopolize its executor.
			runtime.Gosched()
			steps = 0
		}
	}
	if !d.finished {
		d.end(ctx, SpliceEnd{Kind: SpliceCancelled, Code: spliceCode(context.Cause(ctx))})
	}
	d.closeCommands()
	for _, g := range d.pendingDG {
		d.discard(g, &d.result.End)
	}
	d.pendingDG = nil
	d.progress.finish()
	return d.snapshot()
}

func (d *spliceRelay) snapshot() SpliceDirection {
	r := d.result
	if d.control == nil && d.limit == nil && d.hooks.empty() && d.mirror == nil && !d.packet {
		r.Handoffs = nil
	}
	r.Drops = maps.Clone(r.Drops)
	r.SourceBatches = d.sourceBatches
	if d.datagramSlots != nil {
		r.DatagramCleanupInUse = len(d.datagramSlots.used)
	}
	r.ReservedBytes = uint64(d.writer.grant)
	roots := make(map[*core.Buf]struct{})
	probe := func(g *spliceGroup) {
		if g != nil {
			r.ReservedBytes += uint64(g.reserved)
			for _, m := range g.parts {
				for _, part := range m.parts {
					if part.buf != nil {
						roots[part.buf] = struct{}{}
					}
				}
			}
		}
	}
	probe(d.current)
	for _, g := range d.pendingReliable {
		probe(g)
	}
	for _, g := range d.pendingDG {
		probe(g)
	}
	r.LiveGroupRoots = len(roots)
	if d.current != nil && d.current.downgraded {
		r.FallbackGroups++
	}
	for _, g := range d.pendingReliable {
		if g.downgraded {
			r.FallbackGroups++
		}
	}
	r.QueuedBytes, r.DelayedDatagrams = d.queuedBytes, len(d.pendingDG)
	r.CompleteOutputBytes = d.complete - d.initialOutput
	r.Bytes, r.DatagramBytes = d.progress.load()
	return r
}

func (d *spliceRelay) observe(ctx context.Context) bool {
	if ctx.Err() != nil {
		d.end(ctx, SpliceEnd{Kind: SpliceCancelled, Code: spliceCode(context.Cause(ctx))})
		return true
	}
	if d.finished {
		return false
	}
	var werr, rerr error
	streamref.Get(d.target).Peek(func() {
		werr = streamref.Get(d.target).APIError(streamref.Get(d.target).Core().WriteErrOf(streamref.Get(d.target).Stream()))
	})
	streamref.Get(d.input).Peek(func() {
		s := streamref.Get(d.input).Core()
		d.source = s.SpliceReadState(streamref.Get(d.input).Stream())
		if s.Err() != nil {
			rerr = streamref.Get(d.target).APIError(s.Err())
		}
	})
	switch {
	case werr != nil:
		d.result.Cause = werr
		d.end(ctx, spliceEnd(ctx, werr, true))
	case streamref.Get(d.target).WriteDeadlinePassed():
		d.end(ctx, SpliceEnd{Kind: SpliceDownstreamLost, Code: lostCode(d.target)})
	case rerr != nil:
		d.result.Cause = rerr
		d.end(ctx, spliceEnd(ctx, rerr, false))
	case streamref.Get(d.input).ReadDeadlinePassed():
		d.end(ctx, SpliceEnd{Kind: SpliceUpstreamLost, Code: lostCode(d.input)})
	case d.source.Reset != nil && !d.flush:
		d.sealReliableForReset(ctx)
	case d.source.FIN:
		d.fin = true
		if d.source.End {
			d.markTail()
		}
	}
	return d.stopped
}

// markTail fixes the datagrams that precede the source's FIN: those that
// arrived by the time its reliable data was read. They are forwarded
// first; the later ones only follow the flow.
func (d *spliceRelay) markTail() {
	if d.tailMarked {
		return
	}
	d.tailMarked = true
	streamref.Get(d.input).Peek(func() {
		d.tailMark = streamref.Get(d.input).Core().SpliceDatagramMark()
	})
}

func (d *spliceRelay) tailQueued() (queued bool) {
	streamref.Get(d.input).Peek(func() {
		queued = streamref.Get(d.input).Core().SpliceDatagramBefore(streamref.Get(d.input).Stream(), d.tailMark)
	})
	return queued
}

// holdsFIN reports a datagram from before the source's FIN that can still
// go ahead of the target's. One that a hook delays, a pause stops or the
// queue budget refuses does not hold the FIN.
func (d *spliceRelay) holdsFIN() bool {
	if d.pause != nil {
		return false
	}
	now := streamref.Get(d.input).Now()
	for _, g := range d.pendingDG {
		if !g.late && (g.permit != nil || g.runnable(now)) {
			return true
		}
	}
	return !d.dgEnded && !d.tailBlocked && d.tailQueued()
}

// fallbackSealed reports whether g comes too late to become a capsule.
func (d *spliceRelay) fallbackSealed(g *spliceGroup) bool {
	return d.finished || g.late || d.source.Reset != nil
}

func (d *spliceRelay) sealReliableForReset(ctx context.Context) {
	d.fin = true
	e := SpliceEnd{Kind: SpliceReset, Code: zmux.StreamErrorCode(d.source.Reset.Code)}
	if len(d.pendingReliable) != 0 {
		for _, g := range d.pendingReliable {
			d.discard(g, &e)
		}
		d.pendingReliable = nil
	}
	if g := d.current; g != nil && (g.meta.Origin == SpliceInjected || g.downgraded ||
		g.sourceEnd > d.source.ResetAt && (g.meta.Kind == SpliceStream || d.currentReady || d.capsule.parsed)) {
		d.result.Cause = streamref.Get(d.target).APIError(d.source.Reset)
		d.resetAfterPrefix(ctx, e)
		return
	}
	if d.source.End && d.current == nil {
		r := d.read(ctx, 1, 0, true)
		d.readEnd(ctx, r.end)
	}
}

func (d *spliceRelay) command(ctx context.Context) bool {
	if !d.commandOpen {
		return false
	}
	select {
	case cmd := <-d.control.cmd:
		d.handleCommand(ctx, cmd)
		return true
	default:
		return false
	}
}

func (d *spliceRelay) handleCommand(ctx context.Context, cmd *spliceCommand) {
	if !cmd.claimed.CompareAndSwap(false, true) {
		d.control.finishCommand(cmd, spliceCommandReply{err: cmd.ctx.Err()})
		return
	}
	// A wakeup can race a terminal event with a queued control command.
	// Observe the terminal state again before applying the command.
	if !d.commandOpen || d.observe(ctx) || d.stopped {
		d.control.finishCommand(cmd, spliceCommandReply{err: ErrSpliceClosed})
		return
	}
	reply := spliceCommandReply{}
	switch cmd.kind {
	case spliceAttach:
		if err := cmd.ctx.Err(); err != nil {
			reply.err = err
		} else {
			d.hooks = cmd.hooks
			d.generation++
			d.control.policy.Store(&splicePolicy{d.hooks, d.generation})
			d.event(SpliceEvent{Name: SpliceHooksReplaced, Generation: d.generation})
			reply.generation = d.generation
		}
	case splicePause:
		if err := cmd.ctx.Err(); err != nil {
			reply.err = err
			break
		}
		if d.pause == nil {
			d.pauseGeneration++
			d.pause = &SplicePause{Generation: d.pauseGeneration, done: make(chan struct{})}
			if !d.writer.started || d.current == nil || !d.current.reliableCapsule() {
				if d.current != nil && d.current.downgraded {
					d.current.reserved += d.writer.grant
					d.writer.grant = 0
				}
				d.resetSendingWait()
				d.writer.pause(d.limit)
				d.acknowledgePause()
			}
		}
		reply.pause = d.pause
	case spliceResume:
		if err := cmd.ctx.Err(); err != nil {
			reply.err = err
		} else if d.pause != nil && d.pause == cmd.pause {
			d.pause.finish(ErrSplicePaused)
			d.pause = nil
		}
	case spliceInspect:
		reply.direction = d.snapshot()
	case spliceInject:
		d.inject(ctx, cmd)
		return
	}
	d.control.finishCommand(cmd, reply)
}

func (d *spliceRelay) closeCommands() {
	if !d.commandOpen {
		return
	}
	d.commandOpen = false
	d.control.submitMu.Lock()
	d.control.closed = true
	d.control.final = d.snapshot()
	d.control.submitMu.Unlock()
	defer close(d.control.done)
	d.pause.finish(ErrSpliceClosed)
	for {
		select {
		case cmd := <-d.control.cmd:
			d.control.finishCommand(cmd, spliceCommandReply{err: ErrSpliceClosed})
		default:
			return
		}
	}
}

func (d *spliceRelay) inject(ctx context.Context, cmd *spliceCommand) {
	in := cmd.injection
	var err error
	switch {
	case cmd.ctx.Err() != nil:
		err = cmd.ctx.Err()
	case d.fin || d.finished:
		err = ErrSpliceClosed
	case d.pause != nil:
		err = ErrSplicePaused
	case d.queuedItems == d.limits.QueueItems || len(in.Data) > d.limits.QueueBytes-d.queuedBytes ||
		in.Kind != SpliceDatagram && d.preferSource && d.source.Ready != 0:
		err = ErrSpliceBudget
	}
	if err != nil {
		d.control.finishCommand(cmd, spliceCommandReply{err: err})
		return
	}
	g := d.admit(in.Kind, SpliceInjected, 0, in.Type, in.ContextID)
	d.result.PayloadCopyBytes += uint64(len(in.Data))
	d.result.InputBytes += uint64(len(in.Data))
	if len(in.Data) != 0 {
		data := make([]byte, len(in.Data))
		copy(data, in.Data)
		g.parts = []spliceMember{{parts: []spliceChunk{ownedSpliceChunk(data)}, n: len(data)}}
	} else {
		g.parts = []spliceMember{{}}
	}
	g.receipt = make(chan SpliceDisposition, 1)
	receipt := SpliceReceipt{Status: SpliceAccepted, Sequence: g.meta.Sequence, Generation: g.meta.Generation, Done: g.receipt}
	d.control.finishCommand(cmd, spliceCommandReply{receipt: receipt})
	if d.decide(ctx, g) && !d.stopped {
		if d.enqueue(g) {
			return
		}
		g.disposition.Reason = SpliceDropQueueFull
	}
	var end *SpliceEnd
	if d.finished {
		end = &d.result.End
	}
	d.discard(g, end)
}

func (d *spliceRelay) enqueue(g *spliceGroup) bool {
	items := max(1, len(g.parts))
	if items > d.limits.QueueItems-d.queuedItems {
		return false
	}
	// Retain only after every distinct new root fits. All queued payloads
	// have an identified allocation, including encoded capsule headers.
	room := d.limits.QueueBytes - d.queuedBytes
	added := make(map[*core.Buf]struct{})
	for _, m := range g.parts {
		for _, ch := range m.parts {
			if ch.buf == nil || d.queuedRoots[ch.buf] > 0 {
				continue
			}
			if _, ok := added[ch.buf]; ok {
				continue
			}
			added[ch.buf] = struct{}{}
			if cap(ch.buf.B) > room {
				return false
			}
			room -= cap(ch.buf.B)
		}
	}
	if d.queuedRoots == nil {
		d.queuedRoots = make(map[*core.Buf]int)
	}
	for _, m := range g.parts {
		for _, ch := range m.parts {
			d.chargeRoot(ch.buf)
		}
	}
	if g.meta.Kind == SpliceDatagram && !g.downgraded {
		g.expiry = min(g.expiry, d.limits.deadline(g.accepted))
	}
	g.queued = true
	d.queuedItems += items
	if g.meta.Kind == SpliceDatagram && !g.downgraded {
		d.pendingDG = append(d.pendingDG, g)
	} else {
		d.pendingReliable = append(d.pendingReliable, g)
	}
	return true
}

func (d *spliceRelay) admit(kind SpliceUnitKind, origin SpliceOrigin, off, typ, cx uint64) *spliceGroup {
	g := new(spliceGroup)
	d.initGroup(g, kind, origin, off, typ, cx)
	return g
}

func (d *spliceRelay) initGroup(g *spliceGroup, kind SpliceUnitKind, origin SpliceOrigin, off, typ, cx uint64) {
	d.sequence++
	now := core.Time(0)
	targetAt := core.Time(0)
	hooks, generation := d.hooks, d.generation
	if d.control != nil && origin == SpliceReceived {
		if kind == SpliceDatagram {
			p := d.control.policy.Load()
			hooks, generation = p.hooks, p.generation
			d.sourceBatches++
		} else {
			hooks, generation = d.batch.hooks, d.batch.generation
		}
	}
	chain := hooks.chain(kind)
	if len(chain) != 0 || kind == SpliceCapsule || kind == SpliceDatagram || d.mirror != nil {
		now = streamref.Get(d.input).Now()
	}
	if kind == SpliceDatagram {
		targetAt = streamref.Get(d.target).Now()
	}
	*g = spliceGroup{
		meta: SpliceMeta{Kind: kind, Origin: origin, Reverse: d.reverse, Sequence: d.sequence, Offset: off,
			Generation: generation, Type: typ, ContextID: cx, SourceTag: d.sourceTag, TargetTag: d.targetTag},
		measured: len(chain) != 0 || d.mirror != nil || origin == SpliceInjected,
		chain:    chain, accepted: now, targetAt: targetAt, ready: now, expiry: core.Never,
		disposition: SpliceDisposition{Sequence: d.sequence, Generation: generation},
	}
	if kind == SpliceDatagram {
		h := d.target
		streamref.Get(h).Peek(func() {
			o := streamref.Get(h).Core().DatagramOptions(streamref.Get(h).Stream(), streamref.Get(h).Options(d.options))
			g.hopDeadline, _ = o.ResolveDeadline(targetAt)
		})
		if g.hopDeadline != core.Never {
			g.expiry = now.Add(g.hopDeadline.Sub(targetAt))
		}
	}
	d.result.InputUnits++
}

func (d *spliceRelay) observeMeta(g *spliceGroup) {
	m := &g.meta
	streamref.Get(d.input).Peek(func() {
		st := streamref.Get(d.input).Stream()
		id, ok := st.ID()
		m.SourceID, m.HasSourceID, m.Replayable = zmux.StreamID(id), ok, st.Replayable()
		if p, ok := st.PeerPreamble(); ok {
			m.OpenInfo = p.OpenInfo
			m.TLVs = make([]zmux.TLV, len(p.App))
			for i, t := range p.App {
				m.TLVs[i] = zmux.TLV{Type: t.Type, Value: t.Value}
			}
		}
	})
	streamref.Get(d.target).Peek(func() {
		id, ok := streamref.Get(d.target).Stream().ID()
		m.TargetID, m.HasTargetID = zmux.StreamID(id), ok
	})
}

func (d *spliceRelay) decide(ctx context.Context, g *spliceGroup) bool {
	if len(g.chain) == 0 && d.mirror == nil {
		g.backing = splicePayloadCost(g.parts)
		return true
	}
	d.observeMeta(g)
	for i, m := range g.parts {
		d.publish(g.meta, SpliceMirrorInput, i, m)
	}
	for _, h := range g.chain {
		backing, segments := spliceGroupCost(g.parts)
		d.result.GroupPeakBytes = max(d.result.GroupPeakBytes, backing)
		l := d.limits
		if backing > l.BackingBytes || segments > l.Segments {
			d.result.Cause = ErrSpliceBudget
			d.end(ctx, SpliceEnd{Kind: SpliceHookFailed})
			return false
		}
		sc := &spliceScope{open: true, maxItem: d.sizes.limit(g.meta.Kind, g.meta.Type),
			left: l.BackingBytes - backing, segments: l.Segments - segments}
		for _, m := range g.parts {
			sc.views = append(sc.views, splicePayloadView{parts: m.parts, n: m.n})
		}
		d.result.HookCalls++
		decision, err := callSpliceHook(ctx, h, SpliceUnit{meta: g.meta, scope: sc, count: len(g.parts)})
		if err == nil && decision.Action == SpliceForward && decision.Replacement != nil {
			var parts []spliceMember
			parts, err = sc.capture(decision.Replacement, l)
			if err == nil {
				releaseSpliceMembers(g.parts)
				g.parts, g.raw = parts, nil
				d.result.HookReplaced++
			}
		} else {
			sc.close()
		}
		if sc.failed {
			err = ErrSpliceBudget
		}
		d.result.GroupPeakBytes = max(d.result.GroupPeakBytes, l.BackingBytes-sc.left)
		d.result.PayloadCopyBytes += sc.copied
		if d.observe(ctx) || d.stopped || d.finished && g.meta.Kind != SpliceDatagram || d.flush {
			return false
		}
		if err != nil || !d.mergeWait(g, decision) {
			if err == nil {
				err = zmux.ErrInvalidConfig
			}
			d.result.Cause = err
			d.end(ctx, SpliceEnd{Kind: SpliceHookFailed})
			return false
		}
		switch decision.Action {
		case SpliceDrop:
			g.disposition.Reason = SpliceDropHook
			d.result.HookDropped++
			return false
		case SpliceResetByHook:
			d.end(ctx, SpliceEnd{Kind: SpliceHookReset, Code: decision.Code})
			return false
		case SpliceForward:
			if len(g.parts) == 0 {
				g.disposition.Reason = SpliceDropHook
				d.result.HookDropped++
				return false
			}
		}
	}
	g.chain = nil
	if g.ready != g.accepted || len(g.resumes) != 0 {
		g.waiting, g.waitStarted = true, streamref.Get(d.input).Now()
	}
	g.backing, d.result.OutputDescriptors = spliceGroupCost(g.parts)
	return true
}

func splicePayloadCost(parts []spliceMember) int {
	if len(parts) == 1 && len(parts[0].parts) == 1 {
		ch := parts[0].parts[0]
		if ch.buf != nil {
			return cap(ch.buf.B)
		}
		return cap(ch.Data)
	}
	cost, _ := spliceGroupCost(parts)
	return cost
}

func (d *spliceRelay) mergeWait(g *spliceGroup, decision SpliceDecision) bool {
	w := decision.Wait
	hasWait := w.After != 0 || w.Resume != nil || w.Expiry != 0
	if uint64(decision.Code) > varint.MaxVarint || decision.Action > SpliceResetByHook || decision.Action != SpliceResetByHook && decision.Code != 0 ||
		decision.Action != SpliceForward && (hasWait || decision.Replacement != nil) ||
		w.After < 0 || w.Expiry < 0 {
		return false
	}
	if hasWait {
		g.ready = max(g.ready, g.accepted.Add(core.Duration(w.After)))
		expiry := d.limits.deadline(g.accepted)
		if w.Expiry > 0 {
			expiry = min(expiry, g.accepted.Add(core.Duration(w.Expiry)))
		}
		g.expiry = min(g.expiry, expiry)
		if w.Resume != nil {
			g.resumes = append(g.resumes, w.Resume)
		}
	}
	return true
}

func spliceSignalReady(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func (g *spliceGroup) runnable(now core.Time) bool {
	g.awaitTime = now < g.ready
	if g.awaitTime {
		return false
	}
	g.resumes = slices.DeleteFunc(g.resumes, spliceSignalReady)
	return len(g.resumes) == 0
}

func (d *spliceRelay) wait(ctx context.Context) {
	// Keep the fixed wake set on the stack. Only a variable number of
	// resume or permit subscriptions needs reflect.Select.
	var read, write, budget, dg, slots, permit, timerC <-chan struct{}
	var commands <-chan *spliceCommand
	if !d.finished {
		read, write, budget = d.waitRead, d.waitWrite, d.waitBudget.Done()
	}
	if !d.dgEnded {
		dg = d.waitDG
	}
	if d.commandOpen {
		commands = d.control.cmd
	}
	var extra []<-chan struct{}
	next := core.Never
	// Subscribe to the conditions the owner actually found pending. A
	// timer or resume may become ready between that probe and select.
	pushGroup := func(g *spliceGroup) {
		if g == nil {
			return
		}
		next = min(next, g.expiry)
		if d.pause != nil {
			return
		}
		if g.awaitTime {
			next = min(next, g.ready)
			return
		}
		extra = append(extra, g.resumes...)
		if g.permit != nil {
			extra = append(extra, g.permit.done)
		}
	}
	if !d.flush {
		pushGroup(d.current)
		for _, g := range d.pendingDG {
			pushGroup(g)
		}
		for _, g := range d.pendingReliable {
			next = min(next, g.expiry)
		}
	}
	if d.reliableSlots != nil {
		slots = d.reliableSlots.wake
	}
	if d.writer.permit != nil {
		permit = d.writer.permit.done
	}
	if next != core.Never {
		ch := make(chan struct{})
		d.result.WaitTimers++
		timer := streamref.Get(d.input).AfterFuncAt(next, func() { close(ch) })
		defer timer.Stop()
		// A clock advance can reach next before the timer is armed; the timer
		// is then due but fires only on the next advance.
		if streamref.Get(d.input).Now() >= next {
			return
		}
		timerC = ch
	}
	if len(extra) == 0 {
		select {
		case <-ctx.Done():
		case <-d.bothFinished:
		case <-read:
		case <-write:
		case <-budget:
		case <-dg:
		case <-slots:
		case <-permit:
		case <-timerC:
		case cmd := <-commands:
			d.handleCommand(ctx, cmd)
		}
		return
	}
	cases := make([]reflect.SelectCase, 0, len(extra)+10)
	if commands != nil {
		cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(commands)})
	}
	for _, ch := range append([]<-chan struct{}{ctx.Done(), d.bothFinished, read, write, budget, dg, slots, permit, timerC}, extra...) {
		if ch != nil {
			cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ch)})
		}
	}
	cases, stop := spliceSelectCases(cases)
	defer stop()
	_, val, _ := reflect.Select(cases)
	if val.IsValid() && val.Type() == reflect.TypeFor[*spliceCommand]() {
		d.handleCommand(ctx, val.Interface().(*spliceCommand))
	}
}

// spliceSelectCases fan in overflow notifications to fit reflect.Select's
// channel limit. Only the main select receives commands. All cases in the
// overflow are close-only notifications.
func spliceSelectCases(cases []reflect.SelectCase) ([]reflect.SelectCase, func()) {
	const maxCases = 65536
	if len(cases) <= maxCases {
		return cases, func() {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopCase := reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ctx.Done())}
	var workers sync.WaitGroup
	for rest := cases[maxCases-1:]; len(rest) > 0; {
		n := min(len(rest), maxCases-1)
		shard := make([]reflect.SelectCase, 1, n+1)
		shard[0] = stopCase
		shard = append(shard, rest[:n]...)
		rest = rest[n:]
		workers.Go(func() {
			reflect.Select(shard)
			cancel()
		})
	}
	return append(cases[:maxCases-1], stopCase), func() {
		cancel()
		workers.Wait()
	}
}

func (d *spliceRelay) finishWait(g *spliceGroup) {
	if g.waiting {
		g.waiting = false
		d.result.WaitTime += time.Duration(streamref.Get(d.input).Now().Sub(g.waitStarted))
	}
}

func (d *spliceRelay) release(g *spliceGroup, end *SpliceEnd) {
	d.finishWait(g)
	g.permit.revoke()
	g.permit = nil
	if g.reserved != 0 {
		d.limit.Refund(g.reserved)
		g.reserved = 0
	}
	if g.queued {
		d.queuedItems -= max(1, len(g.parts))
		for _, m := range g.parts {
			for _, ch := range m.parts {
				d.unchargeRoot(ch.buf)
			}
		}
		g.queued = false
	}
	g.finish(end)
}

func (d *spliceRelay) discard(g *spliceGroup, end *SpliceEnd) {
	g.disposition.Status = SpliceDropped
	if g.meta.Kind == SpliceDatagram || g.downgraded {
		if end == nil && g.disposition.Reason != "" {
			d.result.countDrop(g.disposition.Reason)
		}
	}
	d.publish(g.meta, SpliceMirrorDrop, 0, spliceMember{})
	d.release(g, end)
}

func (d *spliceRelay) releaseCurrent(end *SpliceEnd) {
	g := d.current
	if g != nil {
		if end == nil {
			d.release(g, nil)
		} else {
			d.discard(g, end)
		}
	}
	d.capsule.reset()
	d.current, d.currentReady = nil, false
}

func (d *spliceRelay) end(ctx context.Context, e SpliceEnd) {
	d.stopGuardedCapsules()
	if d.finished {
		d.stopped = true
		return
	}
	if e.Kind == SpliceFinished {
		var err error
		h := d.target
		streamref.Get(h).Locked(func() {
			if err = ctx.Err(); err != nil {
				return
			}
			err = streamref.Get(d.target).APIError(streamref.Get(h).Core().Finish(streamref.Get(h).Stream()))
		})
		if err != nil {
			d.result.Cause = err
			e = spliceEnd(ctx, err, true)
		}
	}
	d.result.End = e
	d.finished, d.fin, d.stopped = true, true, e.Kind != SpliceFinished
	switch e.Kind {
	case SpliceFinished:
	case SpliceReset:
		streamref.Get(d.target).ResetSending(e.Code)
	case SpliceHookFailed, SpliceLimiterFailed, SpliceWaitTimeout:
		if e.Kind == SpliceWaitTimeout {
			d.result.Cause = context.DeadlineExceeded
		}
		streamref.Get(d.input).StopReading(zmux.StreamCancelled)
		streamref.Get(d.target).ResetSending(zmux.StreamCancelled)
	case SpliceStopped:
		streamref.Get(d.input).StopReading(e.Code)
	case SpliceCancelled:
		d.result.Cause = context.Cause(ctx)
		stop := e.Code
		if _, ok := errors.AsType[*zmux.StreamError](d.result.Cause); !ok {
			stop = 0
		}
		streamref.Get(d.input).StopReading(stop)
		streamref.Get(d.target).ResetSending(e.Code)
	default: // SplicePacketError, SpliceHookReset, SpliceUpstreamLost, SpliceDownstreamLost
		streamref.Get(d.input).StopReading(e.Code)
		streamref.Get(d.target).ResetSending(e.Code)
	}
	d.clearWriter()
	d.releaseCurrent(&e)
	for _, g := range d.pendingReliable {
		d.discard(g, &e)
	}
	d.pendingReliable = nil
	if d.stopped {
		for _, g := range d.pendingDG {
			d.discard(g, &e)
		}
		d.pendingDG = nil
	}
	d.resetSendingWait()
	if d.stopped {
		// Nothing of this direction can complete any more: the final
		// progress goes before DirectionFinished. After a FIN, datagrams
		// still complete until the splice ends (run).
		d.progress.finish()
	}
	d.event(SpliceEvent{Name: SpliceDirectionFinished, End: e})
	d.closeCommands()
	d.reliableDone()
}

func (d *spliceRelay) readEnd(ctx context.Context, err error) {
	switch {
	case err == nil:
	case errors.Is(err, io.EOF):
		d.fin = true
		d.markTail()
		if d.current == nil && len(d.pendingReliable) == 0 && !d.holdsFIN() {
			d.end(ctx, SpliceEnd{Kind: SpliceFinished})
		}
	default:
		d.result.Cause = err
		e := spliceEnd(ctx, err, false)
		if e.Kind == SpliceReset {
			d.resetAfterPrefix(ctx, e)
		} else {
			d.end(ctx, e)
		}
	}
}

func (d *spliceRelay) resetAfterPrefix(ctx context.Context, e SpliceEnd) {
	d.stopGuardedCapsules()
	streamref.Get(d.target).Locked(func() {
		s := streamref.Get(d.target).Core()
		if s.SpliceResetAt() {
			s.SpliceResetBoundary(streamref.Get(d.target).Stream(), d.complete)
		} else if d.complete > 0 {
			var err error
			d.flushAt, err = s.SpliceFlushPrefix(streamref.Get(d.target).Stream(), d.complete)
			if err == nil {
				d.flush, d.flushEnd = true, e
			}
		}
	})
	if !d.flush {
		d.end(ctx, e)
		return
	}
	d.clearWriter()
	d.releaseCurrent(&e)
	d.fin = true
}

type spliceReadResult struct {
	chunk spliceChunk
	end   error
}

// read returns the bytes consumed and their terminal status. A final
// fragment may carry data together with EOF.
func (d *spliceRelay) read(ctx context.Context, n int, ready uint64, end bool) spliceReadResult {
	if ready == 0 && !end {
		return spliceReadResult{}
	}
	if ctx.Err() != nil {
		return spliceReadResult{end: ctx.Err()}
	}
	if ready > 0 && d.control != nil {
		d.startBatch()
		n = int(min(uint64(n), d.batchEnd-d.source.Offset))
	}
	var out spliceChunk
	var err error
	streamref.Get(d.input).Locked(func() {
		h, c := d.input, streamref.Get(d.input)
		if err = ctx.Err(); err != nil {
			return
		}
		p := &d.capsule
		budget := core.SpliceReadBudget{Remaining: d.limits.BackingBytes}
		collect := d.packet && p.collect && p.parsed
		if collect {
			budget.Remaining -= p.backing
			budget.Existing = p.pins
		}
		var v core.Span
		var lease *core.SpliceLease
		var fin bool
		var e error
		var dst []byte
		switch {
		case d.packet && d.current != nil && !p.parsed:
			dst = p.raw[p.n : p.n+n]
		case collect && (p.compact != nil || len(p.parts) >= d.limits.Segments-1):
			e = core.ErrReceiveLoanLimit
		default:
			v, lease, fin, e = c.Core().SpliceReadChunk(streamref.Get(h).Stream(), n, budget)
			out = spliceChunk{Data: v.Bytes(), buf: v.Buf, lease: lease}
		}
		if errors.Is(e, core.ErrReceiveLoanLimit) {
			size := int(min(uint64(n), ready))
			if collect {
				var moved int
				moved, e = p.compactPayload(d.limits.BackingBytes)
				if e != nil {
					err = e
					return
				}
				d.result.PayloadCopyBytes += uint64(moved)
				dst = p.compact[p.pos : p.pos+size]
			} else {
				dst = make([]byte, size)
			}
		}
		if dst != nil {
			var took int
			took, fin, e = c.Core().Read(streamref.Get(h).Stream(), dst)
			out = spliceChunk{Data: dst[:took]}
			if !d.packet || d.capsule.parsed && !collect {
				out = ownedSpliceChunk(dst[:took])
			}
			if !d.packet || p.parsed {
				d.result.PayloadCopyBytes += uint64(took)
			}
		}
		d.result.InputBytes += uint64(len(out.Data))
		err = streamref.Get(d.target).APIError(e)
		if fin {
			err = io.EOF
		}
	})
	return spliceReadResult{chunk: out, end: err}
}

func (d *spliceRelay) reliableStep(ctx context.Context) bool {
	if d.flush {
		var done bool
		var err error
		streamref.Get(d.target).Peek(func() {
			done, err = streamref.Get(d.target).Core().FlushDone(streamref.Get(d.target).Stream(), d.flushAt)
		})
		if err != nil {
			d.end(ctx, spliceEnd(ctx, streamref.Get(d.target).APIError(err), true))
		} else {
			done = done && d.prefix.finishedBefore(d.complete)
			if done {
				d.end(ctx, d.flushEnd)
			}
		}
		return done || err != nil
	}
	now := streamref.Get(d.input).Now()
	for i, g := range d.pendingReliable {
		if g.expiry <= now {
			if g.downgraded {
				d.pendingReliable = slices.Delete(d.pendingReliable, i, i+1)
				d.dropGroup(g, SpliceDropExpired)
				return true
			}
			d.end(ctx, SpliceEnd{Kind: SpliceWaitTimeout})
			return true
		}
	}
	if d.current != nil {
		if d.current.expiry <= now && d.current.converted == nil {
			if d.current.downgraded {
				d.dropFallback(SpliceDropExpired)
				return true
			}
			d.end(ctx, SpliceEnd{Kind: SpliceWaitTimeout})
			return true
		}
		if !d.currentReady && (d.pause == nil || d.source.End) {
			return d.readCapsule(ctx, d.source.Ready, d.source.End)
		}
		if d.currentReady && (d.pause == nil || d.current.converted != nil || d.writer.started && d.current.reliableCapsule()) {
			if d.current.runnable(now) {
				d.finishWait(d.current)
				if !d.current.downgraded {
					d.current.expiry = core.Never
				}
				return d.writeGroup(ctx)
			}
		}
		return false
	}
	if len(d.pendingReliable) != 0 {
		if d.pause != nil {
			return false
		}
		d.current = d.pendingReliable[0]
		d.pendingReliable = slices.Delete(d.pendingReliable, 0, 1)
		d.currentReady = true
		return true
	}
	if d.source.End {
		if d.tailMarked && d.holdsFIN() {
			return false
		}
		r := d.read(ctx, 1, 0, true)
		d.readEnd(ctx, r.end)
		return r.end != nil
	}
	if d.pause != nil || d.source.Ready == 0 {
		return false
	}
	d.preferSource = false
	d.startBatch()
	if d.packet {
		d.initGroup(&d.directGroup, SpliceCapsule, SpliceReceived, d.source.Offset, 0, 0)
		d.current = &d.directGroup
		d.capsule.collect = !d.streamCapsules || len(d.current.chain) != 0 || d.mirror != nil
		if d.capsule.collect {
			d.current.expiry = d.limits.deadline(d.current.accepted)
		}
		return d.readCapsule(ctx, d.source.Ready, d.source.End)
	}
	return d.streamStep(ctx)
}

func (d *spliceRelay) startBatch() {
	if d.control != nil && d.source.Offset >= d.batchEnd && d.source.Ready > 0 {
		d.batch = *d.control.policy.Load()
		d.batchEnd = d.source.Offset + d.source.Ready
		d.sourceBatches++
	}
}

func (d *spliceRelay) streamStep(ctx context.Context) bool {
	n := min(uint64(d.sizes.chunk), d.source.Ready)
	hooks := d.hooks
	if d.control != nil {
		hooks = d.batch.hooks
	}
	if len(hooks.Stream) == 0 && d.mirror == nil {
		if d.control != nil {
			n = min(n, d.batchEnd-d.source.Offset)
		}
		return d.forward(ctx, n)
	}
	r := d.read(ctx, int(n), d.source.Ready, d.source.End)
	ch := r.chunk
	if len(ch.Data) == 0 {
		ch.Release()
		if r.end != nil {
			d.readEnd(ctx, r.end)
			return true
		}
		return false
	}
	// Only one received stream unit can be current. Hooks borrow its
	// descriptors until return. A replacement owns its captured copies.
	g := &d.directGroup
	d.initGroup(g, SpliceStream, SpliceReceived, d.source.Offset, 0, 0)
	g.sourceEnd = d.source.Offset + uint64(len(ch.Data))
	if ch.buf != nil && cap(ch.buf.B) > d.limits.BackingBytes {
		p := make([]byte, len(ch.Data))
		d.result.PayloadCopyBytes += uint64(copy(p, ch.Data))
		ch.Release()
		ch = ownedSpliceChunk(p)
	}
	d.directPart[0] = ch
	d.directMember[0] = spliceMember{parts: d.directPart[:], n: len(ch.Data)}
	g.parts = d.directMember[:]
	d.current = g
	d.currentReady = d.decide(ctx, g)
	if !d.currentReady && d.current == g {
		d.discard(g, nil)
		d.current = nil
	}
	return true
}

// forward pins input for one attempt. Neither source credit nor the
// read cursor advances until the destination has accepted the prefix.
func (d *spliceRelay) forward(ctx context.Context, size uint64) bool {
	n := min(size, d.credit(ctx))
	if n == 0 || !d.reserve(ctx, int64(n), false) {
		return false
	}
	if d.limit != nil {
		n = min(n, uint64(d.writer.grant))
	}
	h := d.input
	off := d.source.Offset
	var ch spliceChunk
	var copied bool
	streamref.Get(h).Locked(func() {
		var v core.Span
		v, copied = streamref.Get(h).Core().PeekSplice(streamref.Get(h).Stream(), off, int(n), d.limits.BackingBytes)
		ch = spliceChunk{Data: v.Bytes(), buf: v.Buf}
		if copied {
			d.result.PayloadCopyBytes += uint64(v.Len())
		}
	})
	if len(ch.Data) == 0 {
		return true
	}
	if copied {
		defer ch.buf.Unref()
	} else {
		defer ch.buf.ReleaseLoan()
	}
	took, err := d.write(ctx, ch, len(ch.Data))
	if took > 0 {
		var ok bool
		streamref.Get(h).Locked(func() { ok = streamref.Get(h).Core().CommitSplice(streamref.Get(h).Stream(), off, took) })
		d.writer.grant -= min(d.writer.grant, int64(took))
		d.output += uint64(took)
		d.complete = d.output
		d.result.InputBytes += uint64(took)
		d.result.InputUnits++
		d.result.OutputUnits++
		d.sequence++
		d.progress.addBytes(uint64(took))
		if !ok {
			d.end(ctx, SpliceEnd{Kind: SpliceUpstreamLost, Code: lostCode(h)})
			return true
		}
	}
	if err != nil {
		d.result.Cause = err
		d.end(ctx, spliceEnd(ctx, err, true))
	}
	return took > 0 || err != nil
}

func (d *spliceRelay) resetSendingWait() {
	h := d.target
	streamref.Get(h).Locked(func() {
		streamref.Get(h).WriteSignal().Funding = nil
		d.waitBudget.Recycle()
		d.waitBudget = nil
		streamref.Get(h).Core().CancelCapacityWait(streamref.Get(h).WriteSignal())
		streamref.Get(h).Core().EndWaitWrite(streamref.Get(h).Stream())
	})
}

// Credit alone gates source access. The actual write owns the only
// physical admission, including pins that need no copy space.
func (d *spliceRelay) credit(ctx context.Context) uint64 {
	if ctx.Err() != nil {
		return 0
	}
	var n uint64
	h := d.target
	streamref.Get(h).Locked(func() {
		s := streamref.Get(h).Core()
		n = d.creditLocked(s, h)
	})
	return n
}

func (d *spliceRelay) creditLocked(s *core.Session, h *zmux.Stream) uint64 {
	n := s.SendCapacity(streamref.Get(h).Stream())
	if n == 0 {
		s.WatchSendCredit(streamref.Get(h).Stream(), streamref.Get(h).WriteSignal(), 1)
		streamref.Get(h).WriteSignal().Funding = nil
		d.waitBudget.Recycle()
		d.waitBudget = nil
		s.EndWaitWrite(streamref.Get(h).Stream())
	} else {
		s.CancelCapacityWait(streamref.Get(h).WriteSignal())
	}
	return n
}

func (d *spliceRelay) write(ctx context.Context, ch spliceChunk, n int) (int, error) {
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if streamref.Get(d.target).WriteDeadlinePassed() {
		return 0, os.ErrDeadlineExceeded
	}
	var took int
	var err error
	streamref.Get(d.target).Locked(func() {
		h, c := d.target, streamref.Get(d.target)
		now := c.Now()
		if err = ctx.Err(); err != nil {
			return
		}
		c.Core().SetNow(now)
		if err = c.Core().WriteErrOf(streamref.Get(h).Stream()); err != nil {
			return
		}
		n = int(min(uint64(n), d.creditLocked(c.Core(), h)))
		if n == 0 {
			return
		}
		old := d.waitBudget
		d.waitBudget = nil
		streamref.Get(h).WriteSignal().Funding = nil
		old.Claim()
		defer func() {
			old.Recycle()
		}()
		if g := d.current; g != nil && g.downgraded && g.disposition.Bytes == 0 {
			switch {
			case now >= g.hopDeadline || streamref.Get(d.input).Now() >= g.expiry:
				err = errSpliceExpired
				return
			case c.Core().HasPacketEgressPolicy(streamref.Get(h).Stream()):
				err = errSpliceEgressChanged
				return
			}
		}
		var report func(sent, unsent int)
		if d.limit != nil || d.current != nil && d.current.measured {
			report = d.handoffReport
		}
		var part *splicePrefixPart
		if !c.Core().SpliceResetAt() {
			if d.prefix == nil {
				d.prefix = &splicePrefixWatch{wake: streamref.Get(h).WriteSignal().Fire}
			}
			part = &splicePrefixPart{offset: d.output}
			prefix, handoff := d.prefix, report
			report = func(sent, unsent int) {
				prefix.complete(part, sent+unsent)
				if handoff != nil {
					handoff(sent, unsent)
				}
			}
		}
		var wait core.WriteWait
		took, err = wait.Write(c.Core(), streamref.Get(h).Stream(), ch.Data[:n], ch.buf, report)
		if report != nil {
			if d.limit != nil || d.current != nil && d.current.measured {
				(*streamref.Tally)(d.result.Handoffs).Accept(took)
			}
			if part != nil {
				d.prefix.accept(part, took)
			}
		}
		if took == 0 && err == nil {
			d.waitBudget = wait.Register(c.Core(), streamref.Get(h).Stream(), old, false)
			streamref.Get(h).WriteSignal().Funding = d.waitBudget
			old = nil
		}
	})
	return took, streamref.Get(d.target).APIError(err)
}

func (d *spliceRelay) chargeRoot(b *core.Buf) {
	if b == nil {
		return
	}
	if d.queuedRoots[b] == 0 {
		d.queuedBytes += cap(b.B)
	}
	d.queuedRoots[b]++
}

func (d *spliceRelay) unchargeRoot(b *core.Buf) {
	if b == nil {
		return
	}
	d.queuedRoots[b]--
	if d.queuedRoots[b] == 0 {
		delete(d.queuedRoots, b)
		d.queuedBytes -= cap(b.B)
	}
}
