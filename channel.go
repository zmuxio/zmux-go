package zmux

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/labels"
)

// channelOf returns the datagram channel of a carrier, if a half offers
// one.
func channelOf(p PipeIO) adapter.DatagramChannel {
	if ch, ok := p.W.(adapter.DatagramChannel); ok {
		return ch
	}
	if ch, ok := unprefixed(p.R).(adapter.DatagramChannel); ok {
		return ch
	}
	return nil
}

// pendingChannel owns one registration from before the shared offer.
// Until the receiving session is known and has negotiated its parameters,
// keep at most the candidate's receive queue, charged to the listener.
// Once active, a datagram goes to the session without the lock: active
// is published under mu only after the queue was delivered, so that
// queued datagrams precede later ones.
type pendingChannel struct {
	active  atomic.Pointer[pipeDrv]
	mu      sync.Mutex
	budget  *core.Budget
	stop    func()
	queue   [][]byte
	limit   int
	room    uint64
	held    int64
	dropped RecordTotals
}

func (r *pendingChannel) register(ch adapter.DatagramChannel, cc *core.Config) error {
	r.budget, r.limit, r.room = cc.Budget, cc.DgramRecvQ, cc.DgramRecvSize
	return hostCall(nil, "DatagramChannel.ReceiveChannelDatagrams", func() error {
		r.stop = ch.ReceiveChannelDatagrams(r.receive)
		return nil
	})
}

func (r *pendingChannel) receive(b []byte) {
	if pd := r.active.Load(); pd != nil {
		pd.c.receiveChannel(pd, b)
		return
	}
	r.mu.Lock()
	if pd := r.active.Load(); pd != nil {
		r.mu.Unlock()
		pd.c.receiveChannel(pd, b)
		return
	}
	defer r.mu.Unlock()
	n, cost := int64(cap(b)), core.DatagramReceiveCost(cap(b))
	if r.limit > 0 && len(r.queue) >= r.limit || cost > r.room || !r.budget.AdjustCarrier(n) {
		r.dropped.merge(RecordTotals{ChannelBytes: uint64(len(b)), ChannelDatagrams: 1})
		return
	}
	r.room -= cost
	r.held += n
	r.queue = append(r.queue, b)
}

func (r *pendingChannel) clearLocked() {
	r.budget.AdjustCarrier(-r.held)
	r.held, r.queue = 0, nil
}

func (r *pendingChannel) stopReceiving() {
	if r == nil {
		return
	}
	if r.stop != nil {
		safeLog(nil, "DatagramChannel stop", r.stop)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.room = 0
	r.active.Store(nil)
	r.clearLocked()
}

// activate runs under the session lock. No carrier callback takes that lock.
func (r *pendingChannel) activate(pd *pipeDrv) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.dropped.ChannelDatagrams != 0 {
		if pd.accountRead != nil {
			pd.accountRead.add(r.dropped, false)
		}
		pd.c.s.DropReceivedDatagrams(r.dropped.ChannelDatagrams)
	}
	for _, frame := range r.queue {
		pd.c.receiveChannel(pd, frame)
	}
	r.clearLocked()
	r.active.Store(pd)
}

func (bp *bootstrap) transferChannel(pd *pipeDrv) {
	if bp != nil && pd.channel != nil {
		pd.channel.pending, bp.receiver = bp.receiver, nil
	}
}

// Only a carrier with an enabled datagram channel needs this state.
type pipeChannel struct {
	ch               adapter.DatagramChannel
	pending          *pendingChannel
	sig              *core.Signal
	end              chan struct{}
	ready            chan struct{} // the first record waits for receiver registration
	once             sync.Once
	accountingClosed bool // guarded by Conn.chIn.mu
}

// startChannel starts the goroutine of the attachment's datagram channel
// (under the lock): it registers the channel's receiver, outside the lock
// (host code), then runs the sender. The lane-0 writer waits for the
// registration before the attachment's first record, so that no
// datagram the peer sends once it learns the session's parameters arrives
// before the receiver.
func (c *Conn) startChannel(pd *pipeDrv) {
	if pd.channel == nil {
		return
	}
	// Published before the first channel callback and stable for its lifetime.
	if c.chIn == nil {
		c.chIn = new(chIn)
	}
	pd.channel.sig = core.NewSignal()
	pd.channel.end = make(chan struct{})
	pd.channel.ready = make(chan struct{})
	c.s.SetChannelSignal(pd.id, pd.channel.sig)
	if r := pd.channel.pending; r != nil && pd.id != 0 {
		r.activate(pd)
	}
	c.side.add()
	pd.gs.add()
	labels.GoLabeled(pd.c.pipeTaskLabels(pd.id, "channel"), func() {
		defer c.side.done()
		defer pd.gs.done()
		if pd.accountRead != nil {
			defer func() {
				c.chIn.mu.Lock()
				pd.channel.accountingClosed = true
				c.chIn.mu.Unlock()
			}()
		}
		if r := pd.channel.pending; r != nil {
			defer r.stopReceiving()
			close(pd.channel.ready)
			c.channelLoop(pd)
			return
		}
		var stop func()
		err := hostCall(c.cfg.Logger, "DatagramChannel.ReceiveChannelDatagrams", func() error {
			stop = pd.channel.ch.ReceiveChannelDatagrams(func(frame []byte) { c.receiveChannel(pd, frame) })
			return nil
		})
		if err != nil {
			// Fail the pipe before a waiting writer can advertise the
			// channel or setup can adopt a retiring driver.
			c.locked(func() {
				if !pd.retiring && c.pipes.get(pd.id) == pd {
					c.s.PipeWriteFailed(pd.id, 0, err, nil, c.clk.now())
				}
			})
			close(pd.channel.ready)
			pd.closeAll()
			return
		}
		close(pd.channel.ready)
		if stop != nil {
			defer safeLog(c.cfg.Logger, "DatagramChannel stop", stop)
		}
		c.channelLoop(pd)
	})
}

// channelUse reads what the attachment's datagram channel takes now.
func (pd *pipeDrv) channelUse() core.ChannelUse {
	limit, room := pd.channel.ch.ChannelDatagramCapacity()
	u := core.ChannelUse{Limit: limit}
	if limit > 0 || limit == adapter.UnknownDatagramLimit {
		u.Room = max(room, 0)
		if limit > 0 {
			u.Room = min(u.Room, limit)
		}
		u.ID, u.HasID = pd.channel.ch.ChannelStreamID()
	}
	return u
}

// endChannel ends the attachment's channel sender and receiver.
func (pd *pipeDrv) endChannel() {
	if pd.channel != nil && pd.channel.end != nil {
		pd.channel.once.Do(func() { close(pd.channel.end) })
	}
}

// channelLoop sends what the core puts on the pipe's datagram channel
// until the pipe or the session ends; the receiver registered by
// startChannel is stopped when it returns. It owns the channel's sending
// side.
func (c *Conn) channelLoop(pd *pipeDrv) {
	defer func() {
		if p := recover(); p != nil {
			c.fail(p)
		}
	}()
	var out []core.ChannelOut
	for {
		// The channel is host code: read outside the lock.
		changed := carrierio.ChannelCapacityChanged(pd.channel.ch)
		use := pd.channelUse()
		pd.checkPath()
		live := false
		c.locked(func() {
			if !pd.dead {
				now := c.clk.now()
				pd.watchCarrierLocked(now)
				out, live = c.s.PollChannel(pd.id, use, out[:0], now)
			}
		})
		if !live {
			return
		}
		var totals RecordTotals
		for i := range out {
			out[i].Expired = out[i].Deadline != core.Never && c.clk.now() >= out[i].Deadline
			returned := false
			out[i].Failed = out[i].Expired || hostCall(c.cfg.Logger, "DatagramChannel.SendChannelDatagram", func() error {
				var deadline time.Time
				if out[i].Deadline != core.Never {
					deadline = c.clk.wall(out[i].Deadline)
				}
				err := carrierio.SendChannelDatagram(pd.channel.ch, out[i].Frame, deadline)
				returned = true
				return err
			}) != nil
			out[i].Unknown = !out[i].Expired && !returned
			if out[i].Failed && !out[i].Expired && returned {
				now := pd.channelUse()
				out[i].TooLarge = now.Room > 0 && len(out[i].Frame) > now.Room
			}
			if pd.accountWrite != nil && !out[i].Failed {
				totals.ChannelBytes += uint64(len(out[i].Frame))
				totals.ChannelDatagrams++
			}
		}
		if len(out) > 0 {
			c.locked(func() {
				if totals.ChannelDatagrams != 0 {
					pd.accountWrite.add(totals, false)
				}
				c.s.ChannelDone(out, c.clk.now())
			})
			clear(out)
		}
		if len(out) > 0 {
			continue
		}
		select {
		case <-pd.channel.sig.C:
		case <-changed:
		case <-pd.channel.end:
			return
		case <-c.done:
			return
		}
	}
}

// chIn is the hand-off of received channel datagrams to a session: a
// connection's receive loop, which may serve the pipes of several
// sessions, queues a datagram without waiting for the session's lock, and
// one drainer at a time processes the queue under it. The queue takes the
// bounds of the session's own receive queues; beyond them a datagram
// is dropped and counted (DatagramsDroppedRecv).
type chIn struct {
	q        []chInDgram
	spare    []chInDgram
	bytes    uint64 // DatagramReceiveCost of q
	dropped  uint64
	mu       sync.Mutex
	draining bool
}

type chInDgram struct {
	pd    *pipeDrv
	frame []byte
}

// receiveChannel hands a channel datagram received for the pipe to the
// session.
func (c *Conn) receiveChannel(pd *pipeDrv, frame []byte) {
	in := c.chIn
	in.mu.Lock()
	if pd.accountRead != nil && !pd.channel.accountingClosed {
		pd.accountRead.add(RecordTotals{ChannelBytes: uint64(len(frame)), ChannelDatagrams: 1}, false)
	}
	cost := core.DatagramReceiveCost(len(frame))
	if c.chInMax > 0 && len(in.q) >= c.chInMax || in.bytes+cost > c.chInBytes && len(in.q) != 0 {
		in.dropped++
		in.mu.Unlock()
		return
	}
	in.q = append(in.q, chInDgram{pd, frame})
	in.bytes += cost
	start := !in.draining
	in.draining = true
	in.mu.Unlock()
	if start && !c.goSide(c.sessionLabels(), "channel-drain", c.drainChannel) {
		// The session ended: nothing will take the queue.
		in.mu.Lock()
		clear(in.q)
		in.q, in.bytes, in.dropped, in.draining = in.q[:0], 0, 0, false
		in.mu.Unlock()
	}
}

// drainChannel processes the queued channel datagrams until none is left.
func (c *Conn) drainChannel() {
	in := c.chIn
	for {
		in.mu.Lock()
		q, dropped := in.q, in.dropped
		if len(q) == 0 && dropped == 0 {
			in.draining = false
			in.mu.Unlock()
			return
		}
		in.q, in.spare, in.bytes, in.dropped = in.spare[:0], nil, 0, 0
		in.mu.Unlock()
		now := c.clk.now()
		c.locked(func() {
			if dropped > 0 {
				c.s.DropReceivedDatagrams(dropped)
			}
			for _, d := range q {
				if !d.pd.dead {
					c.s.ReceiveChannelDatagram(d.pd.id, d.frame, now)
				}
			}
		})
		clear(q)
		in.mu.Lock()
		in.spare = q[:0]
		in.mu.Unlock()
		c.passDatagrams(nil)
	}
}
