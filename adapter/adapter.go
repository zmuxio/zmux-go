// Package adapter describes optional capabilities of carrier implementations.
package adapter

import (
	"context"
	"crypto/tls"
	"io"
	"net"

	"github.com/zmuxio/zmux-go/internal/carrierio"
)

// DatagramCapacityNotifier optionally signals invalidation of a channel's
// capacity snapshot. The channel returned for a generation closes when that
// generation changes. It must return a new channel after invalidation.
type DatagramCapacityNotifier interface {
	carrierio.DatagramCapacityNotifier
}

// UnknownDatagramLimit marks a channel without a known structural limit.
const UnknownDatagramLimit = carrierio.UnknownDatagramLimit

// DatagramChannel is the datagram channel of a pipe's carrier, an optional
// capability of a PipeIO half: an unreliable datagram
// service of the carrier besides the reliable stream that is the pipe, such
// as QUIC DATAGRAM frames on a QUIC connection or the datagrams of a
// WebTransport session. When both endpoints negotiate it, a session sends
// a DATAGRAM frame that fits the channel on it instead of in a record, so
// that a lost carrier packet loses that datagram instead of delaying every
// later one; nothing changes for the application. A session uses the
// channel only when it enables datagrams.
type DatagramChannel interface {
	// ChannelStreamID returns the Pipe Stream ID that starts the pipe's
	// channel datagrams: the carrier stream ID of the pipe on channels
	// shared by the streams of a connection (QUIC, WebTransport); ok is
	// false on a channel of the pipe's own stream.
	ChannelStreamID() (id uint64, ok bool)
	// ChannelDatagramCapacity returns the structural payload limit and
	// the room available now, both including any Pipe Stream ID. A limit
	// of zero disables the channel and -1 means setup is pending.
	// Use UnknownDatagramLimit when only room is known. Positive limits
	// must be hard bounds. Path MTU affects only room: a datagram above a
	// room that is not zero does not use the channel until the room grows.
	// Zero means that the channel takes none for the moment.
	// The driver reads this snapshot outside the session lock.
	ChannelDatagramCapacity() (limit, room int)
	// SendChannelDatagram sends one channel datagram. It may block while
	// the carrier's own queue is full: a goroutine of the pipe calls it,
	// and the session's datagram queue drops its oldest datagrams
	// meanwhile. It retains nothing of b once it returns.
	SendChannelDatagram(b []byte) error
	// ReceiveChannelDatagrams starts handing the channel datagrams received
	// for the pipe, Pipe Stream ID removed, to deliver, one call at a time,
	// until stop is called. deliver takes the argument over: the channel
	// does not reuse its bytes. It does not wait for the session's lock.
	// Registration runs outside the session lock, before the first record
	// can advertise this channel. A shared carrier can register during
	// classification. It must return promptly. A panic fails the pipe.
	ReceiveChannelDatagrams(deliver func(frame []byte)) (stop func())
}

// DatagramDeadlineSender lets a channel apply a deadline while waiting for
// space to accept a datagram. The deadline uses the session's clock.
type DatagramDeadlineSender interface {
	carrierio.DatagramDeadlineSender
}

// EarlyServerCarrier is the optional capability of a server carrier that
// accepted early data, on the W half: with EarlyData.Replayable, streams
// that arrived in the carrier's early data report Stream.Replayable.
//
// zmux reads nothing of a carrier whose half has HandshakeComplete before
// that channel is closed (the carrier-handshake completion rule): the carrier holds its early bytes within its own early-data
// limit until then. A carrier may add HandshakeFailed() <-chan struct{},
// closed when the handshake can no longer complete, so that the wait ends
// at once rather than at the listener's HandshakeTimeout, and ReadEarly() bool,
// which reports whether what the last Read returned arrived before
// completion; without it only what the first Read returns counts as early
// data.
type EarlyServerCarrier interface {
	UsedEarlyData() bool
	HandshakeComplete() <-chan struct{}
}

// CarrierPeer is implemented by the halves of a carrier transform that authenticated the
// peer: its value is the session's host value in place of Decision.Value (AdmittedAs).
type CarrierPeer interface{ CarrierPeer() any }

// CarrierRecordLimit is implemented by a carrier half that bounds a record's
// plaintext. It is local and applied beside the peer's max_record_size.
type CarrierRecordLimit interface{ MaxRecord() int }

// CarrierSecure is implemented by a carrier half whose carrier meets the Bound
// contract (the carrier protects the records end to end: confidentiality and
// integrity). An exporter alone is no such declaration.
type CarrierSecure interface{ CarrierSecure() bool }

// RecordOpener opens the records one direction of a carrier receives, as a
// RecordSealer of the peer sealed them.
type RecordOpener interface {
	// OpenInPlace authenticates a ciphertext and leaves its plaintext in
	// the first len(ciphertext)-16 bytes. An error invalidates the carrier.
	OpenInPlace(ciphertext []byte) error
}

// RecordSealer seals the records one direction of a carrier sends, one AEAD
// message per record, with nonces of its own.
type RecordSealer interface {
	// Overhead is the bytes Seal adds to a plaintext.
	Overhead() int
	// Seal appends the sealed plaintext to dst.
	Seal(dst, plaintext []byte) ([]byte, error)
}

// CarrierTaker is a carrier's receiving half that records what the
// listener reads until the listener takes the carrier, so that a carrier
// it does not take can be handed on with those bytes replayed (at most
// MaxUntakenRead of them). The listener calls CarrierTaken once a
// session, a join or a lane attaches the carrier.
type CarrierTaker interface{ CarrierTaken() }

// BuffersWriter is an optional capability of a byte-stream sending half
// that takes a batch of buffers in one call, as net.Buffers does for a
// net.Conn: one flush or one locked copy per batch instead of one per
// buffer. carrier.WriteFlat implements WriteBuffers over a single Write.
type BuffersWriter interface {
	// WriteBuffers writes bufs in order, as one Write of their
	// concatenation would. It may consume bufs (advance or empty its
	// elements) but retains neither bufs nor their contents once it
	// returns.
	WriteBuffers(bufs [][]byte) (int, error)
}

// CarrierConner is a half that names the carrier connection it runs on
// (comparable), so that the pipes of one connection share lane keys and
// fate.
type CarrierConner interface{ CarrierConn() any }

// CloseWriter is a sending half with a graceful end of its write side,
// used instead of Close when the session ends its sending.
type CloseWriter interface{ CloseWrite() error }

// ConnectionStater is a half whose TLS (or QUIC) handshake this process
// runs: the state behind TerminatedTLS and CarrierInfo.TLS. A state
// without HandshakeComplete counts as no TLS.
type ConnectionStater interface {
	ConnectionState() tls.ConnectionState
}

// FailureReporter is a half whose carrier reports its own failure:
// ReportsFailure true means that when the path under the carrier fails,
// its reads or writes fail (an error, a reset, an unexpected end), as a
// stream of an outer zmux session does when that session's liveness ends
// it (StreamPipe, Conn.OpenPipeStream). The carrier reports it only when
// every half does: a split carrier with one plain half (a raw
// connection, which can stall silently) keeps stall detection. Stall
// detection then never fails the pipe: a carrier queued behind a rate
// limit stalls without being dead, and its own end is the failure signal.
// The pipe still turns suspect and is avoided and probed while it
// stalls. An explicit PipeLiveness.DeadTimeout of the pipe overrides it.
type FailureReporter interface{ ReportsFailure() bool }

// Handshaker is a half whose own handshake may not have run yet: the
// listener calls HandshakeContext within its HandshakeTimeout before
// admission. It returns nil at once when the handshake has completed. A
// *tls.Conn is one (called only while its handshake is incomplete).
type Handshaker interface {
	HandshakeContext(ctx context.Context) error
}

// KeyingMaterialExporter is a half that terminates an end-to-end
// handshake and exports keying material from it (RFC 5705, RFC 8446
// exporter semantics). It returns an error until that handshake has
// completed. A transform that runs its own handshake implements it on its
// halves so that PipeAuth.Exporter and the Bound record mode bind to
// the innermost handshake.
type KeyingMaterialExporter interface {
	ExportKeyingMaterial(label string, context []byte, length int) ([]byte, error)
}

// LaneOpener is a half whose carrier opens further write lanes
// (lanes): each a writer of whole records.
type LaneOpener interface {
	OpenLane(ctx context.Context) (io.WriteCloser, error)
}

// MessageBatchWriter is an optional capability of a message-framed
// sending half: WriteMessages writes msgs in order, as len(msgs)
// WriteMessage calls would, in one call (one flush, one locked hand-over).
// zmux calls it once per output batch, the batch a byte stream gets in one
// Write or WriteBuffers. It retains neither msgs nor their contents once
// it returns. An error means none or some were written; the pipe fails.
type MessageBatchWriter interface {
	WriteMessages(msgs [][]byte) error
}

// MessageWriter is the sending half of a message-framed carrier.
type MessageWriter interface {
	// WriteMessage writes one whole message. An error leaves progress
	// unknown. Shaping keeps the unproved increment as an upper bound.
	WriteMessage(p []byte) error
}

// NetConner is a half over a connection that it names: the connection
// below it, as a TLS connection's NetConn. The listener measures the TCP
// socket under a half through it (Unsent).
type NetConner interface{ NetConn() net.Conn }

// UnsentReporter counts accepted bytes still awaiting transmission.
// A failed query withdraws the lane's count. A successful zero reports
// an empty queue. The driver queries outside the lock before each write.
// Without a carrier bound, incomplete coverage requires ACK pacing where
// available. A new count restores coverage for that lane.
type UnsentReporter interface{ Unsent() (n uint64, ok bool) }

// BoundedSender reports whether the writer bounds its own unsent queue.
// A bounded writer applies backpressure when the carrier cannot take
// another unit and dispatches a full unit without waiting for more input.
type BoundedSender interface{ BoundsUnsent() bool }

// Aborter is a sending half that fails abruptly: Abort is used before
// Close when a pipe fails, and after a graceful Close whose work (a
// final flush, a TLS close_notify) has not ended within the close bound,
// to end what that Close left running.
type Aborter interface{ Abort(cause error) }
