package zmux

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

type closePresentCarrier struct {
	readBytes atomic.Int64
	*net.TCPConn
	writeStarted chan struct{}
	writeReady   chan struct{}
	readStarted  chan struct{}
	readReady    chan struct{}
	classified   chan struct{}
	peerCalls    int
	firstWrite   sync.Once
	firstRead    sync.Once
	readEnd      sync.Once
	classify     bool
}

func (*closePresentCarrier) PreferFlatWrite() {}

func (p *closePresentCarrier) CarrierPeer() any {
	p.peerCalls++
	if p.peerCalls == 2 {
		close(p.classified)
		<-p.writeReady
	}
	return p
}

func (p *closePresentCarrier) Write(b []byte) (int, error) {
	p.firstWrite.Do(func() {
		close(p.writeStarted)
		<-p.writeReady
	})
	return p.TCPConn.Write(b)
}

func (p *closePresentCarrier) Read(b []byte) (int, error) {
	first := false
	p.firstRead.Do(func() {
		first = true
		close(p.readStarted)
		<-p.readReady
	})
	if first && !p.classify {
		// Abort classification without consuming any of the late input.
		return 0, io.ErrUnexpectedEOF
	}
	n, err := p.TCPConn.Read(b)
	p.readBytes.Add(int64(n))
	return n, err
}

func (p *closePresentCarrier) CloseWrite() error {
	p.readEnd.Do(func() { close(p.readReady) })
	return p.TCPConn.CloseWrite()
}

func (p *closePresentCarrier) Close() error {
	err := p.TCPConn.Close()
	p.readEnd.Do(func() { close(p.readReady) })
	return err
}

func TestCloseBeforeClassificationReachesTheClient(t *testing.T) {
	testCloseDuringPresentation(t, false)
}

func TestCloseAfterClassificationReachesTheClient(t *testing.T) {
	testCloseDuringPresentation(t, true)
}

func testCloseDuringPresentation(t *testing.T, classify bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	l := mustNewListener(&ListenerConfig{Config: mpConfig()})
	defer func() { _ = l.Close() }()
	a, b := tcpPair(t)
	client := a.(*net.TCPConn)
	p := &closePresentCarrier{
		TCPConn:      b.(*net.TCPConn),
		classify:     classify,
		writeStarted: make(chan struct{}), writeReady: make(chan struct{}),
		readStarted: make(chan struct{}), readReady: make(chan struct{}),
		classified: make(chan struct{}),
	}
	defer func() { _ = client.Close(); _ = p.Close() }()
	releaseWrite := sync.OnceFunc(func() { close(p.writeReady) })
	defer releaseWrite()
	deadline, _ := ctx.Deadline()
	_ = client.SetDeadline(deadline)
	done := make(chan error, 1)
	go func() { done <- l.HandlePipe(ctx, NetPipe(p), PipeHint{}) }()
	wait := func(ch <-chan struct{}, point string) {
		t.Helper()
		select {
		case <-ch:
		case <-ctx.Done():
			t.Fatalf("carrier did not reach %s", point)
		}
	}
	wait(p.writeStarted, "parameters write")
	wait(p.readStarted, "first read")
	expectedRead := int64(16)
	if classify {
		cfg, err := mpConfig().coreConfig(core.RoleInitiator, core.RoleInitiator)
		if err != nil {
			t.Fatal(err)
		}
		params, wireErr := wire.AppendParams(nil, &cfg.Local)
		if wireErr != nil {
			t.Fatal(wireErr)
		}
		record := wire.AppendTransportParams(nil, params)
		first := append(varint.AppendVarint(nil, uint64(len(record))), record...)
		expectedRead += int64(len(first))
		if _, err := client.Write(first); err != nil {
			t.Fatal(err)
		}
		p.readEnd.Do(func() { close(p.readReady) })
		wait(p.classified, "classification")
	}
	_ = l.Close()
	// Input which was not part of classification must be drained before
	// the carrier is dropped. Read the reply only after it is dropped.
	if _, err := client.Write(make([]byte, 16)); err != nil {
		t.Fatal(err)
	}
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	releaseWrite()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("the listener accepted the carrier after closing")
		}
	case <-ctx.Done():
		t.Fatal("the carrier did not finish")
	}
	got, err := io.ReadAll(client)
	class, size := core.Classify(got, MaxRecordSize)
	if class != core.ClassSession || size <= 0 {
		t.Fatalf("missing parameters: %x, %v", got, err)
	}
	if err != nil || !bytes.Equal(got[size:], []byte{4, 0x1c, 0, 0, 0}) {
		t.Fatalf("after parameters: %x, %v; want CONNECTION_CLOSE(NO_ERROR) and EOF", got[size:], err)
	}
	if n := p.readBytes.Load(); n != expectedRead {
		t.Fatalf("the carrier read %d of %d bytes before closing", n, expectedRead)
	}
}
