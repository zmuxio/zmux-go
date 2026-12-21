package zmux

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// earlyClient exposes three cuts: before peer parameters, after receiving
// them while the local write is outstanding, and after both have committed.
func earlyClient(t *testing.T, cfg *Config) (*Conn, func(*Config) *Conn, func()) {
	t.Helper()
	cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
	cfg.Security.EarlyData.ReturnBeforeEstablished = true
	a, b := net.Pipe()
	w := &deliverBeforeReturn{Conn: a, release: make(chan struct{})}
	release := sync.OnceFunc(func() { close(w.release) })
	t.Cleanup(func() { release(); _ = a.Close(); _ = b.Close() })
	c, err := Start(t.Context(), NetPipe(w), RoleClient, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { release(); c.Abort(0, ""); _ = c.Wait() })
	return c, func(cfg *Config) *Conn {
			t.Helper()
			cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
			l := mustNewListener(&ListenerConfig{Config: cfg})
			t.Cleanup(func() { _ = l.Close() })
			if err := l.HandlePipe(t.Context(), NetPipe(b), PipeHint{}); err != nil {
				t.Fatal(err)
			}
			s, err := l.Accept(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { release(); s.Abort(0, ""); _ = s.Wait() })
			synctest.Wait()
			return s
		}, func() {
			t.Helper()
			release()
			if err := c.waitEstablished(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
		}
}

func TestBootstrapHealthUntilCommit(t *testing.T) {
	for _, multi := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			cfg := &Config{}
			if multi {
				cfg = mpConfig()
			}
			peer := cfg.Clone()
			c, receive, commit := earlyClient(t, cfg)
			p, ok := c.Pipe(0)
			if !ok {
				t.Fatal("missing bootstrap")
			}
			waited := make(chan error, 1)
			go func() { waited <- p.WaitAttached(t.Context()) }()
			check := func() {
				t.Helper()
				synctest.Wait()
				h, ok := p.Health()
				st, found := p.Stats()
				if !ok || !found || c.Info().Established || h.PeerAttached || st.PeerAttached || st.Writable || st.Eligible || c.Stats().PipesActive != 0 {
					t.Errorf("prematurely available: health %+v, attached %v, writable %v", h, st.PeerAttached, st.Writable)
				}
				for _, d := range []DirectionHealth{h.Send, h.Receive, st.Health.Send, st.Health.Receive} {
					if d.State != PipeHealthJoining || d.Reason != PipeHealthAwaitAttachment || d.CanCarry || d.Settled || !d.StableSince.IsZero() {
						t.Errorf("premature direction %+v", d)
						break
					}
				}
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				if err := p.WaitAttached(ctx); !errors.Is(err, context.Canceled) || len(waited) != 0 {
					t.Errorf("attachment visible early: %v, waiters completed %d", err, len(waited))
				}
			}
			check()
			receive(peer)
			check()
			commit()
			if err := <-waited; err != nil {
				t.Fatal(err)
			}
			if h, ok := p.Health(); !ok || !h.PeerAttached || h.Send.State == PipeHealthJoining || h.Receive.State == PipeHealthJoining {
				t.Errorf("missing attachment after commit: %+v", h)
			}
		})
	}
}

func TestStreamOpeningBeforeEstablishment(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, receive, commit := earlyClient(t, &Config{})
		st, err := c.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		u, err := c.TryOpenUni()
		if err != nil {
			t.Fatal(err)
		}
		if n := c.Stats().StreamsOpenedLocal; n != 0 {
			t.Errorf("open counted %d provisional streams", n)
		}
		checkID := func(s identifiedStream, want error) {
			t.Helper()
			id, err := s.PinID()
			if !errors.Is(err, want) || want == nil && id != 0 {
				t.Errorf("%T ID %d, error %v, want %v", s, id, err, want)
			}
		}
		for _, s := range []identifiedStream{(*Stream)(nil), (*SendStream)(nil), (*ReceiveStream)(nil)} {
			checkID(s, net.ErrClosed)
		}
		checkID(st, ErrNotEstablished)
		checkID(u, ErrNotEstablished)
		s := receive(&Config{})
		checkID(st, ErrNotEstablished)
		checkID(u, ErrNotEstablished)
		u.Reset(0)
		commit()
		if n := c.Stats().StreamsOpenedLocal; n != 0 {
			t.Errorf("cancelled and unpinned streams counted: %d", n)
		}
		checkID(st, nil)
		checkID(st, nil)
		if n := c.Stats().StreamsOpenedLocal; n != 1 {
			t.Errorf("pinned count %d", n)
		}
		if err := st.Flush(); err != nil {
			t.Fatal(err)
		}
		remote, err := s.AcceptBi(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		checkID(remote, nil)
		send, err := c.TryOpenUni()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := send.Write([]byte("open")); err != nil {
			t.Fatal(err)
		}
		if err := send.Flush(); err != nil {
			t.Fatal(err)
		}
		in, err := s.AcceptUni(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if id, err := in.PinID(); err != nil || id != 2 {
			t.Errorf("received ID %v, %v", id, err)
		}
		if n := c.Stats().StreamsOpenedLocal; n != 2 {
			t.Errorf("first frames counted %d streams", n)
		}
	})
}

func TestProvisionalDatagramQueue(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, receive, commit := earlyClient(t, &Config{EnableDatagrams: true, Datagram: DatagramConfig{SendQueue: 2}})
		if err := c.TrySendDatagram([]byte("old"), DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		payload := []byte("before")
		if err := c.TrySendDatagram(payload, DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		payload[0] = '!'
		s := receive(&Config{EnableDatagrams: true})
		if err := c.TrySendDatagram([]byte("waiting"), DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		if ds := c.Stats(); ds.DatagramsSent != 0 || ds.DatagramsDroppedSend != 1 {
			t.Errorf("sent %d, dropped %d", ds.DatagramsSent, ds.DatagramsDroppedSend)
		}
		commit()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		for _, want := range []string{"before", "waiting"} {
			if got, err := s.ReceiveDatagram(ctx); err != nil || string(got) != want {
				t.Fatalf("got %q, %v, want %q", got, err, want)
			}
		}
	})
}

func TestProvisionalDatagramNegotiation(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			c, receive, commit := earlyClient(t, &Config{EnableDatagrams: true})
			st, err := c.TryOpenBi()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = st.Close() }()
			if err := c.TrySendDatagram(make([]byte, 100), DatagramSendOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := st.SendDatagramWait(t.Context(), 42, []byte("stream"), DatagramSendOptions{}); err != nil {
				t.Fatal(err)
			}
			s := receive(&Config{EnableDatagrams: enabled, Datagram: DatagramConfig{FrameSize: 50}})
			if err := c.SendDatagramWait(t.Context(), []byte("small"), DatagramSendOptions{}); err != nil {
				t.Fatal(err)
			}
			commit()
			want := uint64(3)
			if enabled {
				want = 1
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				if got, err := s.ReceiveDatagram(ctx); err != nil || string(got) != "small" {
					t.Fatalf("session %q, %v", got, err)
				}
				in, err := s.AcceptBi(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if id, got, err := in.ReceiveDatagram(ctx); err != nil || id != 42 || string(got) != "stream" {
					t.Fatalf("stream %d, %q, %v", id, got, err)
				}
			} else if err := c.TrySendDatagram([]byte("late"), DatagramSendOptions{}); !errors.Is(err, ErrNotNegotiated) {
				t.Fatal(err)
			}
			if ds := c.Stats(); ds.DatagramsDroppedSend != want || ds.DatagramsSent != 3-want {
				t.Errorf("sent %d, dropped %d, want %d drops", ds.DatagramsSent, ds.DatagramsDroppedSend, want)
			}
		})
	}
}

func TestProvisionalDatagramFollowsStreamCredit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, receive, commit := earlyClient(t, &Config{EnableDatagrams: true})
		st, err := c.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = st.Close() }()
		const contextID = 1 << 50
		if err := st.TrySendDatagram(contextID, []byte("queued"), DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		s := receive(&Config{EnableDatagrams: true, MaxIncomingStreams: -1})
		commit()
		if n := c.Stats(); n.StreamsOpenedLocal != 0 || n.DatagramsSent != 0 || n.DatagramsDroppedSend != 0 {
			t.Fatalf("opened %d, sent %d, dropped %d without stream credit", n.StreamsOpenedLocal, n.DatagramsSent, n.DatagramsDroppedSend)
		}
		if err := s.Tuning().RaiseIncomingStreams(1, 0); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		in, err := s.AcceptBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if id, data, err := in.ReceiveDatagram(ctx); err != nil || id != contextID || string(data) != "queued" {
			t.Fatalf("stream %d, %q, %v", id, data, err)
		}
		if n := c.Stats().StreamsOpenedLocal; n != 1 {
			t.Fatalf("opened %d streams", n)
		}
	})
}

func TestProvisionalDatagramExpiryAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, receive, commit := earlyClient(t, &Config{EnableDatagrams: true})
		st, err := c.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		if err := st.TrySendDatagram(0, []byte("cancel"), DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		st.Reset(0)
		if err := c.TrySendDatagram([]byte("expire"), DatagramSendOptions{Deadline: Set(DatagramAfter(time.Millisecond))}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond) // advance the synctest clock through the TTL
		receive(&Config{EnableDatagrams: true})
		commit()
		if n := c.Stats(); n.StreamsOpenedLocal != 0 || n.DatagramsSent != 0 || n.DatagramsDroppedSend != 2 {
			t.Fatalf("opened %d, sent %d, dropped %d", n.StreamsOpenedLocal, n.DatagramsSent, n.DatagramsDroppedSend)
		}
	})
}

func TestBootstrapInboundUntilCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, receive, commit := earlyClient(t, &Config{EnableDatagrams: true})
		s := receive(&Config{EnableDatagrams: true})
		stream, err := s.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = stream.Close() }()
		if err := stream.Flush(); err != nil {
			t.Fatal(err)
		}
		if err := s.TrySendDatagram([]byte("inbound"), DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		accepted, received := make(chan error, 1), make(chan error, 1)
		go func() {
			st, err := c.AcceptBi(ctx)
			if err == nil {
				_, err = st.PinID()
			}
			accepted <- err
		}()
		go func() {
			data, err := c.ReceiveDatagram(ctx)
			if err == nil && string(data) != "inbound" {
				err = errors.New("incorrect payload")
			}
			received <- err
		}()
		synctest.Wait()
		if len(accepted) != 0 || len(received) != 0 {
			t.Errorf("released before commit: stream %d, datagram %d", len(accepted), len(received))
		}
		commit()
		if a, r := <-accepted, <-received; a != nil || r != nil {
			t.Errorf("stream %v, datagram %v", a, r)
		}
	})
}

func TestStreamSendCapacityUntilCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, receive, commit := earlyClient(t, &Config{})
		st, err := c.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		if n := st.SendCapacity(); n != 0 {
			t.Errorf("capacity before peer parameters: %d", n)
		}
		waited := make(chan error, 1)
		go func() {
			_, err := st.WaitSendCapacity(t.Context(), 1)
			waited <- err
		}()
		synctest.Wait()
		receive(&Config{})
		if n := st.SendCapacity(); n != 0 || len(waited) != 0 {
			t.Errorf("capacity %d with %d completed waiters before commit", n, len(waited))
		}
		commit()
		if err := <-waited; err != nil || st.SendCapacity() == 0 {
			t.Errorf("no capacity after commit: %v", err)
		}
	})
}

func TestNilBootstrapAccessors(t *testing.T) {
	if (*Conn)(nil).Info().Established || (*Conn)(nil).Stats().PipesActive != 0 ||
		len((*Conn)(nil).Pipes()) != 0 || len((*Conn)(nil).Observation().PipeStats()) != 0 || (*Conn)(nil).DatagramPath() != (DatagramPath{}) {
		t.Fatal("nil connection reports usable resources")
	}
	if (*Stream)(nil).SendCapacity() != 0 || (*SendStream)(nil).SendCapacity() != 0 || (*Stream)(nil).MaxDatagramPayload(0) != 0 ||
		(*Stream)(nil).DatagramPath(0).PathPayload != 0 || (*Stream)(nil).DatagramPath(0) != (DatagramPath{}) {
		t.Fatal("nil stream reports usable capacity")
	}
	check := func(err error) {
		t.Helper()
		if !errors.Is(err, net.ErrClosed) {
			t.Errorf("nil handle returned %v", err)
		}
	}
	_, err := (*Conn)(nil).TryOpenBi()
	check(err)
	_, err = (*Conn)(nil).AcceptBi(t.Context())
	check(err)
	_, err = (*Conn)(nil).ReceiveDatagram(t.Context())
	check(err)
	check((*Conn)(nil).TrySendDatagram(nil, DatagramSendOptions{}))
	_, _, err = (*Stream)(nil).ReceiveDatagram(t.Context())
	check(err)
	check((*Stream)(nil).TrySendDatagram(0, nil, DatagramSendOptions{}))
	_, err = (*Stream)(nil).WaitSendCapacity(t.Context(), 1)
	check(err)
	_, err = (*SendStream)(nil).WaitSendCapacity(t.Context(), 1)
	check(err)
}
