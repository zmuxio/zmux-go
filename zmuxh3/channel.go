package zmuxh3

import "github.com/zmuxio/zmux-go/zmuxquic/streamio"

// ---- WebTransport ----

// Session.SendDatagram reports capacity after HTTP/3 framing overhead.
var wtChannels = streamio.NewDatagramRegistry(0, "wt-channel", func(sess *Session) bool {
	return sess.Context().Err() == nil && streamio.SupportsDatagrams(sess.state)
})

// ChannelStreamID is the stream's ID within its QUIC connection.
func (w *wtStream) ChannelStreamID() (uint64, bool) { return uint64(w.s.StreamID()), true }

// ChannelDatagramCapacity returns the session's limit and current room.
func (w *wtStream) ChannelDatagramCapacity() (limit, room int) {
	return wtChannels.Channel(w.sess).Capacity()
}

// ChannelCapacityChanged wakes writers sharing a WebTransport MTU.
func (w *wtStream) ChannelCapacityChanged() <-chan struct{} {
	return wtChannels.Channel(w.sess).Changed()
}

// SendChannelDatagram sends a datagram of the session.
func (w *wtStream) SendChannelDatagram(b []byte) error { return wtChannels.Channel(w.sess).Send(b) }

// ReceiveChannelDatagrams receives the session's datagrams for the pipe.
func (w *wtStream) ReceiveChannelDatagrams(deliver func([]byte)) func() {
	return wtChannels.Channel(w.sess).Register(uint64(w.s.StreamID()), deliver)
}

// ChannelDropped returns the datagrams received on sess that
// named no pipe attached to a session.
func ChannelDropped(sess *Session) uint64 {
	return wtChannels.Dropped(sess)
}
