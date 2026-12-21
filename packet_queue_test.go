package zmux

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
	"github.com/zmuxio/zmux-go/internal/wire"
)

func seqPacket(i, n int) []byte {
	b := make([]byte, n)
	binary.BigEndian.PutUint32(b, uint32(i))
	return b
}

// Z3-T1, Z3-T2, Z3-T6: against a peer that does not read, try writes never
// wait, the queue stays within DatagramStreamBytes and at most one capsule
// is unsent in the stream; once the peer reads, the survivors arrive in
// order, once each, with or without datagrams on the session.
func TestPacketStreamTryWriteBounded(t *testing.T) {
	for _, name := range []string{"stream-only", "no-datagrams"} {
		t.Run(name, func(t *testing.T) {
			leakcheck.Check(t)
			synctest.Test(t, func(t *testing.T) { testPacketTryBounded(t, name) })
		})
	}
}

func testPacketTryBounded(t *testing.T, name string) {
	t.Helper()
	a, b := net.Pipe()
	cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, EnableDatagrams: name != "no-datagrams"}
	client, server := pair(t, a, b, cfg, cfg)
	ctx := t.Context()
	cs, ss := openPackets(t, ctx, client, server)
	policy := PacketStreamOnly
	if name == "no-datagrams" {
		policy = PacketPreferDatagram
	}
	w := mustPackets(t, cs, &PacketOptions{Policy: policy, MaxPacket: 1000})
	r := mustPackets(t, ss, &PacketOptions{MaxPacket: 1000})
	const n = 1500
	for i := range n {
		f, err := w.TrySendPacket(0, seqPacket(i, 1000), DatagramSendOptions{})
		if err != nil || f != PacketFormCapsule && f != PacketFormCapsuleQueued {
			t.Fatalf("packet %d: %v, %v", i, f, err)
		}
	}
	synctest.Wait()
	st := w.Stats()
	if st.DroppedOverflow == 0 || st.PendingCapsuleBytes > DefaultDatagramStreamBytes+1000 {
		t.Fatalf("zero window: %+v", st)
	}
	if u := client.Stats().SendBuffered; u > uint64(wire.MaxCapsuleLen(1000)) {
		t.Fatalf("%d bytes unsent in the stream", u)
	}
	last, got := -1, 0
	for last != n-1 {
		pk, err := r.ReceivePacket(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		seq := int(binary.BigEndian.Uint32(pk.Data))
		if seq <= last || pk.Datagram {
			t.Fatalf("packet %d after %d (datagram %v)", seq, last, pk.Datagram)
		}
		last = seq
		got++
	}
	synctest.Wait()
	st = w.Stats()
	if uint64(got) != st.SentCapsules || uint64(got)+st.DroppedOverflow != n || st.PendingCapsuleBytes != 0 {
		t.Fatalf("received %d, %+v", got, st)
	}
	cst := client.Stats()
	if cst.CapsulesSent != uint64(got) || cst.CapsuleBytesSent != uint64(got)*1000 ||
		cst.CapsulesDroppedSend.QueueOverflow != st.DroppedOverflow || cst.DatagramsDroppedSend != 0 {
		t.Fatalf("session stats %+v", cst)
	}
}

// fillWindow writes until the peer's stream window is used up and the
// queue holds packets, returning the next sequence number.
// fillQueue sets both the session and stream queue bounds above everything fillWindow and the
// tests after it queue, so none of their packets is evicted.
const fillQueue = 1024

func fillWindow(t *testing.T, w *PacketStream) int {
	t.Helper()
	for i := 0; ; i++ {
		f, err := w.TrySendPacket(0, seqPacket(i, 1000), DatagramSendOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if f == PacketFormCapsuleQueued && i > 300 {
			synctest.Wait()
			return i + 1
		}
		if f == PacketFormCapsule {
			synctest.Wait() // let it go out before the next
		}
	}
}

// Z3-T9, Z3-T10: a blocking write keeps its place among try writes and
// returns once committed; one cancelled before its commit is never sent
// and leaves the stream usable.
func TestPacketStreamBlockingWriteInQueue(t *testing.T) {
	for _, cancel := range []bool{false, true} {
		name := "commit"
		if cancel {
			name = "cancel"
		}
		t.Run(name, func(t *testing.T) {
			leakcheck.Check(t)
			synctest.Test(t, func(t *testing.T) { testPacketBlocking(t, cancel) })
		})
	}
}

func testPacketBlocking(t *testing.T, cancel bool) {
	t.Helper()
	a, b := net.Pipe()
	cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, EnableDatagrams: true, Datagram: DatagramConfig{SendQueue: fillQueue, StreamQueue: fillQueue}}
	client, server := pair(t, a, b, cfg, cfg)
	ctx := t.Context()
	cs, ss := openPackets(t, ctx, client, server)
	w := mustPackets(t, cs, &PacketOptions{Policy: PacketStreamOnly, MaxPacket: 1000})
	r := mustPackets(t, ss, &PacketOptions{MaxPacket: 1000})
	next := fillWindow(t, w)
	marker := next
	wctx, stop := context.WithCancel(ctx)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- w.SendPacket(wctx, 0, seqPacket(marker, 1000), DatagramSendOptions{}) }()
	synctest.Wait() // queued and waiting
	select {
	case err := <-done:
		t.Fatalf("blocking write returned early: %v", err)
	default:
	}
	if cancel {
		stop()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled: %v", err)
		}
	}
	const after = 20
	for i := range after {
		if _, err := w.TrySendPacket(0, seqPacket(marker+1+i, 1000), DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	end := marker + after
	for want := 0; want <= end; want++ {
		if want == marker && cancel {
			continue
		}
		pk, err := r.ReceivePacket(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if seq := int(binary.BigEndian.Uint32(pk.Data)); seq != want {
			t.Fatalf("packet %d, want %d", seq, want)
		}
	}
	if !cancel {
		if err := <-done; err != nil {
			t.Fatalf("blocking write: %v", err)
		}
	}
	if st := w.Stats(); st.DroppedOverflow != 0 || st.DroppedClosed != 0 {
		t.Fatalf("stats %+v", st)
	}
	_ = w.Close()
	if _, err := r.ReceivePacket(ctx, nil); !errors.Is(err, io.EOF) {
		t.Fatalf("after Close: %v", err)
	}
}

// Z3-T5: with a send buffer smaller than a capsule, the largest capsule is
// committed whole once the stream has nothing unsent.
func TestPacketStreamLargeCapsuleSmallBuffer(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, EnableDatagrams: true}
		client, server := pair(t, a, b, cfg, cfg)
		ctx := t.Context()
		cs, ss := openPackets(t, ctx, client, server)
		cs.SetSendBuffer(16 << 10)
		w := mustPackets(t, cs, &PacketOptions{Policy: PacketStreamOnly})
		defer runtime.KeepAlive(w) // queued writes still need their owner while the peer reads
		r := mustPackets(t, ss, nil)
		for i := range 3 {
			if _, err := w.TrySendPacket(0, seqPacket(i, DefaultMaxPacket), DatagramSendOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		for i := range 3 {
			pk, err := r.ReceivePacket(ctx, nil)
			if err != nil {
				t.Fatalf("read packet: %v", err)
			}
			if len(pk.Data) != DefaultMaxPacket || int(binary.BigEndian.Uint32(pk.Data)) != i {
				t.Fatalf("packet %d: %d bytes", i, len(pk.Data))
			}
		}
	})
}

// Z3-T7: a queued capsule whose deadline passes is dropped and never sent.
func TestPacketStreamQueuedDeadline(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, EnableDatagrams: true, Datagram: DatagramConfig{SendQueue: fillQueue, StreamQueue: fillQueue}}
		client, server := pair(t, a, b, cfg, cfg)
		ctx := t.Context()
		cs, ss := openPackets(t, ctx, client, server)
		w := mustPackets(t, cs, &PacketOptions{Policy: PacketStreamOnly, MaxPacket: 1000})
		r := mustPackets(t, ss, &PacketOptions{MaxPacket: 1000})
		next := fillWindow(t, w)
		f, err := w.TrySendPacket(0, seqPacket(next, 1000), DatagramSendOptions{Deadline: Set(DatagramAfter(time.Millisecond))})
		if err != nil || f != PacketFormCapsuleQueued {
			t.Fatalf("%v, %v", f, err)
		}
		if _, err := w.TrySendPacket(0, seqPacket(next+1, 1000), DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		time.Sleep(2 * time.Millisecond) // the bubble's clock passes the deadline
		for want := 0; want <= next+1; want++ {
			if want == next {
				continue
			}
			pk, err := r.ReceivePacket(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			if seq := int(binary.BigEndian.Uint32(pk.Data)); seq != want {
				t.Fatalf("packet %d, want %d", seq, want)
			}
		}
		if st := w.Stats(); st.DroppedDeadline != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
}

// Z3-T13 (Z17): under PreferDatagram a packet above the TLS record bound
// but within max_datagram_frame_size cannot be sent as a datagram, so it
// is sent as a capsule.
func TestPacketStreamPreferDatagramRecordLimit(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		srv, cli := selfSignedTLS(t)
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}, EnableDatagrams: true}
		client, server := pair(t, tls.Client(a, cli), tls.Server(b, srv), cfg, cfg)
		ctx := t.Context()
		cs, ss := openPackets(t, ctx, client, server)
		w := mustPackets(t, cs, nil)
		size := cs.MaxDatagramPayload(0) + 1
		if size > 60000 {
			t.Fatalf("record bound %d not below the structural limit", size)
		}
		if err := w.SendPacket(ctx, 0, make([]byte, size), DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		pk, err := mustPackets(t, ss, nil).ReceivePacket(ctx, nil)
		if err != nil || pk.Datagram || len(pk.Data) != size {
			t.Fatalf("%+v, %v", pk, err)
		}
		if st := w.Stats(); st.DroppedTooLarge != 0 || st.SentCapsules != 1 {
			t.Fatalf("stats %+v", st)
		}
	})
}
