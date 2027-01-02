package zmux

import (
	"runtime"
	"strconv"
	"time"

	"github.com/zmuxio/zmux-go/internal/streamref"

	"github.com/zmuxio/zmux-go/internal/core"
)

// SessionStats is a snapshot of a session. Counts start at 0 and only grow.
// Fields marked "now" are current amounts and go up and down. Less common
// counts are in SessionDiagnostics.
type SessionStats struct {
	// When the snapshot was taken.
	At time.Time
	// When the session ended. Zero before. From then on every snapshot has the
	// final values, and At is the same moment.
	EndedAt time.Time
	// The kind of carrier the session was dialed with, the latest after a
	// switch. 0 if the application supplied the carrier itself.
	Carrier CarrierKind
	// Whether all stream data was handed over locally when the session ended.
	DrainOutcome DrainOutcome
	// Written stream data that the end of the session discarded before any
	// carrier took it. 0 while the session is open.
	UnsentBytes uint64
	// Times the session lost all its pipes and waited for a new one.
	Suspensions uint64
	// The time spent waiting so, a current wait included.
	SuspendedTime time.Duration
	// The sending side.
	Send SessionSend
	// The receiving side.
	Receive SessionReceive
	// Streams.
	Streams SessionStreams
	// Datagrams.
	Datagrams SessionDatagrams
	// Pipes.
	Pipes SessionPipes
}

// SessionSend is the sending side of a session. BytesUnsent splits into parts
// that do not overlap: the three BytesBlocked amounts, which wait for the peer,
// and the rest, which the peer allows and which waits for a pipe.
type SessionSend struct {
	// Stream data the application has written and zmux has not sent yet (now).
	// 0 means that no stream data is waiting.
	BytesUnsent uint64
	// The part of BytesUnsent that waits for the peer to open the window of its
	// own stream (now). A window opens as the peer's application reads that
	// stream. StreamSend.WindowRemaining shows which streams wait.
	BytesBlockedByStreamWindows uint64
	// The part that the window of its stream allows, but the window shared by
	// all streams does not (now).
	BytesBlockedBySessionWindow uint64
	// The part that belongs to streams not open yet because the peer allows no
	// more streams at present (now).
	BytesBlockedByStreamLimit uint64
	// How much more stream data the peer accepts over all streams before it
	// must open the session window again (now).
	WindowRemaining uint64
	// Sent stream data kept until the peer confirms it, so that another pipe
	// can send it again (now). It is 0 in a session without multipath, which
	// keeps none.
	BytesRetained uint64
	// Stream data accepted from the application.
	BytesWritten uint64
	// Everything passed to carriers: data, framing, control and copies.
	BytesSent uint64
}

// SessionReceive is the receiving side of a session.
type SessionReceive struct {
	// Stream data received and not yet read by the application (now).
	BytesUnread uint64
	// How much unread stream data this endpoint is prepared to hold over all
	// streams (now). zmux adjusts it.
	Window uint64
	// Stream data returned to the application.
	BytesRead uint64
	// Everything received from carriers.
	BytesReceived uint64
}

// SessionStreams counts the streams of a session.
type SessionStreams struct {
	// Streams the session holds (now).
	Active uint64
	// Streams opened by this endpoint.
	OpenedLocally uint64
	// Streams opened by the peer.
	OpenedByPeer uint64
	// Opens that had to wait because the peer allowed no more streams.
	OpenWaits uint64
}

// SessionDatagrams counts the datagrams of a session. Bytes are application
// payload. Each datagram counts once, however many copies were sent.
type SessionDatagrams struct {
	// Datagrams handed to a carrier. A loss inside the carrier is not visible
	// here: a QUIC library may discard a DATAGRAM frame it accepted.
	Sent uint64
	// Datagrams received and queued for the application.
	Received uint64
	// Payload handed to a carrier.
	BytesSent uint64
	// Payload returned to the application.
	BytesRead uint64
	// Datagrams dropped before they were sent, those whose sending call
	// returned a [DatagramDroppedError] included.
	DroppedSending uint64
	// Datagrams received and dropped before the application took them.
	DroppedReceiving uint64
}

// SessionPipes counts the pipes of a session.
type SessionPipes struct {
	// Pipes in use for sending (now).
	Active uint64
	// Pipes added by either end, the first one included.
	Added uint64
	// Pipes that failed.
	Failed uint64
}

// StreamStats is a snapshot of one stream. Amounts are application payload. It
// keeps its final values after the stream has ended.
type StreamStats struct {
	// When the snapshot was taken.
	At time.Time
	// The sending direction. All zero on a stream that only receives.
	Send StreamSend
	// The receiving direction. All zero on a stream that only sends.
	Receive StreamReceive
}

// StreamSend is the sending direction of a stream.
type StreamSend struct {
	// Data written and not sent yet (now).
	BytesUnsent uint64
	// How much more the peer accepts on this stream before it must open the
	// stream's window again (now). If it is less than BytesUnsent, the
	// difference waits for the peer's application to read. Before the stream is
	// open it is the window the peer gives new streams.
	WindowRemaining uint64
	// Sent data kept until the peer confirms it (now). It is 0 in a session
	// without multipath.
	BytesRetained uint64
	// Data accepted from the application.
	BytesWritten uint64
	// Data sent, every copy counted.
	BytesSent uint64
	// Data the peer has confirmed, each byte once. Without multipath, data
	// passed to the carrier.
	BytesAcked uint64
	// Datagrams of this stream handed to a carrier.
	DatagramsSent uint64
	// Their payload.
	DatagramBytesSent uint64
	// The pipe the stream keeps to. Not set if the scheduler does not tie the
	// stream to one.
	PipeID PipeID
	// The stream keeps to a pipe, which PipeID names.
	PipeBound bool
}

// StreamReceive is the receiving direction of a stream.
type StreamReceive struct {
	// Data received and not yet read by the application (now).
	BytesUnread uint64
	// How much unread data this endpoint is prepared to hold for the stream
	// (now). zmux adjusts it.
	Window uint64
	// Data returned to the application.
	BytesRead uint64
	// Data received, each byte once, read or not.
	BytesReceived uint64
	// Datagrams of this stream queued for the application.
	DatagramsReceived uint64
	// Datagram payload returned to the application.
	DatagramBytesRead uint64
	// Datagrams of this stream dropped before the application took them.
	DatagramsDropped uint64
}

// Stats returns a snapshot of the session. It only reads: it sends nothing
// and wakes nothing. Once the session has ended it returns the final counts,
// with EndedAt set.
func (c *Conn) Stats() SessionStats {
	var out SessionStats
	if !c.ok() {
		return out
	}
	c.peek(func() { c.statsLocked(&out, c.snapshotTimeLocked()) })
	return out
}

func (c *Conn) statsLocked(out *SessionStats, now core.Time) {
	s, g := c.s.StatsAt(now), c.s.Gauges()
	discarded, _ := c.s.Discarded()
	*out = SessionStats{
		At: c.clk.wall(now), EndedAt: c.clk.since(c.s.EndedAt()), Carrier: c.carrier, DrainOutcome: DrainOutcome(c.s.DrainOutcome()), UnsentBytes: discarded,
		Suspensions: s.Suspensions, SuspendedTime: time.Duration(s.SuspendedTime),
		Send: SessionSend{
			BytesUnsent:                 g.BytesUnsent,
			BytesBlockedByStreamWindows: g.BlockedByStreams,
			BytesBlockedBySessionWindow: g.BlockedBySession,
			BytesBlockedByStreamLimit:   g.BlockedByLimit,
			WindowRemaining:             g.WindowRemaining,
			BytesRetained:               g.BytesRetained,
			BytesWritten:                s.AppBytesWritten,
			BytesSent:                   s.BytesSent,
		},
		Receive: SessionReceive{BytesUnread: g.BytesUnread, Window: g.Window, BytesRead: s.AppBytesRead, BytesReceived: s.BytesReceived},
		Streams: SessionStreams{Active: g.StreamsActive, OpenedLocally: s.StreamsOpenedLocal, OpenedByPeer: s.StreamsOpenedRemote, OpenWaits: s.StreamCreditWaits},
		Datagrams: SessionDatagrams{
			Sent: s.DatagramsSent, Received: s.DatagramsReceived,
			BytesSent: s.DatagramBytesSent, BytesRead: s.DatagramBytesReceived,
			DroppedSending: s.DatagramsDroppedSend, DroppedReceiving: s.DatagramsDroppedRecv,
		},
		Pipes: SessionPipes{Active: g.PipesActive, Added: s.PipesAdded, Failed: s.PipeFailures},
	}
}

// NetworkChanged tells zmux that the network under the session changed, for
// example after a switch from Wi-Fi to cellular or a new default route. Every
// measurement made before is dropped, sending adapts from scratch and the
// pipes are checked again at once. Streams stay open and no data is lost. Call
// it when the system reports a change; calling it without one costs a short
// period of careful sending. It works with one pipe or many, never waits, and
// does nothing on a session that has ended. If a SessionController manages the
// session, it also calls CarrierCache.NetworkChanged, so a lost connection is
// dialed again at once. Otherwise add a new pipe yourself if the local address
// of the old one is gone.
func (c *Conn) NetworkChanged() {
	if c.ok() {
		c.networkChanged(nil)
	}
}

// NetworkChanged is Conn.NetworkChanged for this pipe only, for example when
// one of several networks in use has changed. The other pipes keep their
// measurements. A pipe that had stopped responding is tried again at once. Once
// the pipe has ended, only the controller's retry remains.
func (p *Pipe) NetworkChanged() {
	if p.ok() {
		p.c.networkChanged(p)
	}
}

// networkChanged handles a changed network under one pipe, or under all of them
// if p is nil.
func (c *Conn) networkChanged(p *Pipe) {
	var cache *CarrierCache
	c.locked(func() {
		now := c.clk.now()
		if p == nil {
			for _, pd := range c.pipes.all {
				pd.skipMoves()
			}
			c.s.NetworkChanged(now)
		} else {
			if pd := c.pipes.get(p.id); pd != nil {
				pd.skipMoves()
			}
			c.s.PipeNetworkChanged(p.id, now)
		}
		if c.control != nil {
			cache = c.control.ctl.cache
		}
	})
	// The cache wakes its controllers, which take session locks.
	if cache != nil {
		cache.NetworkChanged()
	}
}

// String formats what is waiting in one line for people to read. The format
// can change.
func (s SessionStats) String() string {
	return "session unsent=" + formatBytes(s.Send.BytesUnsent) +
		" stream-blocked=" + formatBytes(s.Send.BytesBlockedByStreamWindows) +
		" session-blocked=" + formatBytes(s.Send.BytesBlockedBySessionWindow) +
		" limit-blocked=" + formatBytes(s.Send.BytesBlockedByStreamLimit) +
		" window-left=" + formatBytes(s.Send.WindowRemaining) +
		" unread=" + formatBytes(s.Receive.BytesUnread) +
		" pipes=" + strconv.FormatUint(s.Pipes.Active, 10)
}

func (h *handle) stats() (out StreamStats) {
	c := h.c
	c.peek(func() {
		in := c.s.StreamInfo(h.st)
		out = StreamStats{
			At: c.clk.wall(c.clk.now()),
			Send: StreamSend{
				BytesUnsent: in.BytesUnsent, WindowRemaining: in.WindowRemaining, BytesRetained: in.BytesRetained,
				BytesWritten: in.BytesWritten, BytesSent: in.BytesSent, BytesAcked: in.BytesAcked,
				DatagramsSent: in.DatagramsSent, DatagramBytesSent: in.DatagramBytesSent,
				PipeID: PipeID(in.Pipe), PipeBound: in.PipeBound,
			},
			Receive: StreamReceive{
				BytesUnread: in.BytesUnread, Window: in.Window, BytesRead: in.BytesRead, BytesReceived: in.BytesReceived,
				DatagramsReceived: in.DatagramsReceived, DatagramBytesRead: in.DatagramBytesRead, DatagramsDropped: in.DatagramsDropped,
			},
		}
	})
	return out
}

// Stats returns a snapshot of the stream. SendStream and ReceiveStream have
// the same method.
func (s *Stream) Stats() StreamStats {
	if !s.ok() {
		return StreamStats{}
	}
	defer runtime.KeepAlive(s)
	return streamref.Get(s).stats()
}

// Stats returns a snapshot of the stream.
func (s *SendStream) Stats() StreamStats {
	if !s.ok() {
		return StreamStats{}
	}
	defer runtime.KeepAlive(s)
	return s.h.stats()
}

// Stats returns a snapshot of the stream.
func (s *ReceiveStream) Stats() StreamStats {
	if !s.ok() {
		return StreamStats{}
	}
	defer runtime.KeepAlive(s)
	return s.h.stats()
}
