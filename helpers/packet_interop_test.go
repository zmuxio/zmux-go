package helpers

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go"
)

// Packet streams (EXTENSIONS.md Section 12) against the scripted peer of
// ZMUX_INTEROP_PEER, whose "packets[:stream]" command echoes every packet
// with its Context ID and "packets-bad" writes a truncated capsule.

func TestInteropPackets(t *testing.T) {
	for _, datagrams := range []bool{true, false} {
		t.Run(fmt.Sprintf("datagrams=%v", datagrams), func(t *testing.T) {
			p := startPeer(t, "server")
			addr := p.Expect(t, "LISTEN ")
			nc, err := net.Dial("tcp", addr)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			c, err := zmux.Start(ctx, zmux.NetPipe(nc), zmux.RoleClient, &zmux.Config{EnableDatagrams: datagrams, Datagram: zmux.DatagramConfig{QueueDelay: -1}})
			if err != nil {
				t.Fatal(err)
			}
			p.Expect(t, "ESTABLISHED")
			if got := c.Info().SupportsDatagrams; got.Local != datagrams || !got.Remote {
				t.Fatalf("datagram negotiation: %+v", got)
			}
			interopPacketEcho(t, ctx, c, datagrams)
			interopPacketStreamOnly(t, ctx, c)
			interopPacketMalformed(t, ctx, c)
			if datagrams {
				interopPacketRelay(t, ctx, c)
			}
			st, err := c.OpenBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_ = st.SetPreamble([]byte("close:42:bye"))
			_ = st.Close()
			var ae *zmux.ApplicationError
			if err := c.Wait(); !errors.As(err, &ae) || ae.ErrorCode != 42 {
				t.Fatalf("close: %v", err)
			}
			p.Expect(t, "CLOSED")
		})
	}
}

// interopMaxPacket is the peer's packet bound: room for a packet above
// the largest datagram.
const interopMaxPacket = 1 << 20

type interopPacket struct {
	data string
	cx   uint64
}

func openPacketStream(t *testing.T, ctx context.Context, c *zmux.Conn, cmd string, policy zmux.PacketPolicy) (*zmux.Stream, *zmux.PacketStream) {
	t.Helper()
	st, err := c.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.SetPreamble([]byte(cmd)); err != nil {
		t.Fatal(err)
	}
	ps, err := zmux.WrapPacketStream(st, &zmux.PacketOptions{Policy: policy, MaxPacket: interopMaxPacket})
	if err != nil {
		t.Fatal(err)
	}
	return st, ps
}

// readPackets reads until EOF.
func readPackets(t *testing.T, ctx context.Context, ps *zmux.PacketStream) []zmux.Packet {
	t.Helper()
	var got []zmux.Packet
	for {
		pk, err := ps.ReceivePacket(ctx, nil)
		if errors.Is(err, io.EOF) {
			return got
		}
		if err != nil {
			t.Fatalf("read packet: %v", err)
		}
		got = append(got, pk)
	}
}

// interopPacketEcho sends small datagrams and two packets above the datagram
// bound. The peer echoes the small packets using the client's advertised
// receive capability. An echo also synchronizes with each datagram handoff.
func interopPacketEcho(t *testing.T, ctx context.Context, c *zmux.Conn, datagrams bool) { //nolint:thelper // scenario body, not a helper: failures point inside it
	st, ps := openPacketStream(t, ctx, c, "packets", zmux.PacketPreferDatagram)
	maxDgram := st.MaxDatagramPayload(5)
	if maxDgram <= 0 {
		t.Fatalf("peer's MaxDatagramPayload = %d", maxDgram)
	}
	large := maxDgram + 100
	if large+16 > interopMaxPacket {
		t.Fatalf("MaxDatagramPayload %d leaves no room for a capsule-only packet", maxDgram)
	}
	for i := range 8 {
		k := interopPacket{cx: uint64(5 * (i % 2)), data: fmt.Sprintf("small-%d", i)}
		if err := ps.SendPacket(ctx, k.cx, []byte(k.data), zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		pk, err := ps.ReceivePacket(ctx, nil)
		if err != nil || pk.ContextID != k.cx || string(pk.Data) != k.data || pk.Datagram != datagrams {
			t.Fatalf("small packet %d: %+v, %v", i, pk, err)
		}
	}
	big := make([]interopPacket, 0, 2)
	for i, cx := range []uint64{0, 5} {
		k := interopPacket{cx: cx, data: string(bytes.Repeat([]byte{byte('A' + i)}, large+i))}
		big = append(big, k)
		if err := ps.SendPacket(ctx, k.cx, []byte(k.data), zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	_ = ps.Close()
	got := readPackets(t, ctx, ps)
	if len(got) != len(big) {
		t.Fatalf("received %d large packets, want %d", len(got), len(big))
	}
	for i, pk := range got {
		if pk.Datagram || pk.ContextID != big[i].cx || string(pk.Data) != big[i].data {
			t.Fatalf("large packet %d: context %d, %d bytes, datagram %t", i, pk.ContextID, len(pk.Data), pk.Datagram)
		}
	}
	if s := ps.Stats(); s.SentCapsules != 2 || s.SentDatagrams != 8 {
		t.Fatalf("sent after peer echo: %+v", s)
	}
}

// interopPacketStreamOnly: capsules only both ways, in order.
func interopPacketStreamOnly(t *testing.T, ctx context.Context, c *zmux.Conn) { //nolint:thelper // scenario body, not a helper: failures point inside it
	_, ps := openPacketStream(t, ctx, c, "packets:stream", zmux.PacketStreamOnly)
	want := make([]interopPacket, 0, 6)
	for i, n := range []int{0, 1, 100, 1500, 20000, 65535} {
		want = append(want, interopPacket{cx: uint64(5 * (i % 2)), data: string(bytes.Repeat([]byte{byte(i)}, n))})
	}
	for _, k := range want {
		if err := ps.SendPacket(ctx, k.cx, []byte(k.data), zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	_ = ps.Close()
	got := readPackets(t, ctx, ps)
	if len(got) != len(want) {
		t.Fatalf("stream only: %d of %d packets", len(got), len(want))
	}
	for i, pk := range got {
		if pk.Datagram || pk.ContextID != want[i].cx || string(pk.Data) != want[i].data {
			t.Fatalf("stream only: packet %d: context %d, %d bytes, datagram %v", i, pk.ContextID, len(pk.Data), pk.Datagram)
		}
	}
}

// truncatedCapsule is a DATAGRAM capsule of Length 10 with one payload byte.
var truncatedCapsule = []byte{0x00, 0x0a, 0x00, 0xab}

// interopPacketMalformed: a truncated capsule then FIN, either way, ends the
// stream with ZMUX_PACKET_ERROR, seen by the writer.
func interopPacketMalformed(t *testing.T, ctx context.Context, c *zmux.Conn) { //nolint:thelper // scenario body, not a helper: failures point inside it
	{
		st, err := c.OpenBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		_ = st.SetPreamble([]byte("packets"))
		_, _ = st.Write(truncatedCapsule)
		_ = st.Close()
		_, err = io.ReadAll(st)
		var se *zmux.StreamError
		if !errors.As(err, &se) || se.ErrorCode != zmux.StreamPacketError || !se.Remote {
			t.Fatalf("malformed to the peer: %v", err)
		}
	}
	{
		report := make(chan string, 1)
		go func() {
			rs, err := c.AcceptUni(ctx)
			if err != nil {
				report <- err.Error()
				return
			}
			b, _ := io.ReadAll(rs)
			report <- string(b)
		}()
		st, ps := openPacketStream(t, ctx, c, "packets-bad", zmux.PacketPreferDatagram)
		if err := st.Flush(); err != nil {
			t.Fatal(err)
		}
		if _, err := ps.ReceivePacket(ctx, nil); !errors.Is(err, zmux.ErrMalformedPacket) {
			t.Fatalf("malformed from the peer: %v", err)
		}
		if r := <-report; r != fmt.Sprintf("packet-error=%d", zmux.StreamPacketError) {
			t.Fatalf("peer saw: %q", r)
		}
	}
}

// interopPacketRelay: this side relays the peer's packet stream with
// SplicePackets onto a hop without datagrams; the peer's datagram echoes
// reach the far end as capsules.
func interopPacketRelay(t *testing.T, ctx context.Context, c *zmux.Conn) { //nolint:thelper // scenario body, not a helper: failures point inside it
	a, b := net.Pipe()
	type res struct {
		c   *zmux.Conn
		err error
	}
	srvc := make(chan res, 1)
	go func() {
		s, err := zmux.Start(ctx, zmux.NetPipe(b), zmux.RoleServer, &zmux.Config{})
		srvc <- res{s, err}
	}()
	cl, err := zmux.Start(ctx, zmux.NetPipe(a), zmux.RoleClient, &zmux.Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()
	r := <-srvc
	if r.err != nil {
		t.Fatal(r.err)
	}
	defer func() { _ = r.c.Close() }()
	up, err := c.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_ = up.SetPreamble([]byte("packets"))
	far, err := cl.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	fps, _ := zmux.WrapPacketStream(far, &zmux.PacketOptions{MaxPacket: interopMaxPacket})
	const n = 4
	for i := range n {
		if err := fps.SendPacket(ctx, uint64(i%2*5), []byte(fmt.Sprintf("relayed-%d", i)), zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	down, err := r.c.AcceptBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	spliced := make(chan SpliceResult, 1)
	go func() { res, _ := SplicePackets(ctx, up, down, nil); spliced <- res }()
	got := 0
	for got < n {
		rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
		pk, err := fps.ReceivePacket(rctx, nil)
		rcancel()
		if err != nil {
			break
		}
		if pk.Datagram || pk.ContextID != 0 && pk.ContextID != 5 || !bytes.HasPrefix(pk.Data, []byte("relayed-")) {
			t.Fatalf("relayed packet: context %d, datagram %v", pk.ContextID, pk.Datagram)
		}
		got++
	}
	if got < 1 {
		t.Fatal("no relayed packet came back")
	}
	_ = fps.Close()
	if rest := readPackets(t, ctx, fps); len(rest)+got > n {
		t.Fatalf("relay: %d packets back of %d", len(rest)+got, n)
	}
	sr := <-spliced
	if sr.AtoB.DatagramsAsCapsules < 1 || sr.AtoB.End.Kind != SpliceFinished || sr.BtoA.End.Kind != SpliceFinished {
		t.Fatalf("relay: %+v", sr)
	}
}
