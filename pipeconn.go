package zmux

import (
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/carrierio"
)

// PipeConn returns p as a net.Conn, for a layer such as tls.Server or
// tls.Client to run over a carrier (ListenerConfig.WrapPipe, or a
// Candidate's Opener). Wrapping TCP here before constructing TLS lets
// deadline checks follow input through the decoder. A prebuilt tls.Conn
// over bare TCP exposes no notification when it needs more ciphertext.
// On a byte-stream carrier Read and Write go to p's
// halves as they are; on a message carrier (FramingRecords) each Write is
// one message and Read returns the bytes of the messages in order (each
// of at most MaxRecordSize bytes, the largest any zmux layer writes). Every
// Write is exactly one write on p, never merged with another, and a layer
// over the conn must keep that: one write on p for each write it takes.
//
// Read on a carrier without a receiving half returns io.EOF, and Write
// without a sending half an error. Close closes both halves, once,
// also beside zmux closing the p it handed to WrapPipe;
// CloseWrite ends the sending half where it offers CloseWrite. Addresses
// and deadlines are those of the halves that have them; a deadline with no
// half to take it is os.ErrNoDeadline. The conn exposes none of p's other
// capabilities. The PipeIO of a layer over the conn may set WriteOverhead
// to the bytes that layer adds to each of its writes.
func PipeConn(p PipeIO) net.Conn {
	c := &pipeConn{p: owned(p)} // closed through the closer zmux shares while it sets p up
	c.input.TCP, _ = unprefixed(p.R).(*net.TCPConn)
	if p.Framing == FramingRecords {
		c.mr, _ = p.R.(MessageReader)
		c.mw, _ = p.W.(adapter.MessageWriter)
	}
	return c
}

var errNoSendingHalf = errors.New("zmux: pipe without a sending half")

type pipeConn struct {
	input carrierio.Input
	mr    MessageReader
	msg   ReceivedMessage
	mw    adapter.MessageWriter
	buf   []byte // the rest of the current message
	end   error
	p     PipeIO
	rmu   sync.Mutex
}

func (c *pipeConn) CarrierInput() *carrierio.Input {
	if c.input.TCP != nil {
		return &c.input
	}
	return carrierio.InputOf(unprefixed(c.p.R))
}

func (c *pipeConn) Read(b []byte) (int, error) {
	if c.p.R == nil {
		return 0, io.EOF
	}
	if c.p.Framing != FramingRecords {
		return c.input.Read(c.p.R, b)
	}
	if c.mr == nil {
		return 0, errors.New("zmux: message pipe without a MessageReader")
	}
	c.rmu.Lock()
	defer c.rmu.Unlock()
	for len(c.buf) == 0 {
		if c.end != nil {
			return 0, c.end
		}
		if len(b) == 0 {
			return 0, nil
		}
		m, err := readMessage(c.p.R, MaxRecordSize)
		if err != nil {
			return 0, err
		}
		c.msg = m
		c.buf = m.Bytes()
		c.end = m.end
		if len(c.buf) == 0 {
			c.msg.Release()
		}
	}
	n := copy(b, c.buf)
	c.buf = c.buf[n:]
	if len(c.buf) == 0 {
		c.msg.Release()
		c.buf = nil
	}
	return n, nil
}

func (c *pipeConn) Write(b []byte) (int, error) {
	if c.p.W == nil {
		return 0, errNoSendingHalf
	}
	if c.p.Framing != FramingRecords {
		return c.p.W.Write(b)
	}
	if c.mw == nil {
		return 0, errors.New("zmux: message pipe without a MessageWriter")
	}
	if err := c.mw.WriteMessage(b); err != nil {
		return 0, err
	}
	return len(b), nil
}

func (c *pipeConn) Close() error {
	c.p.own.Close()
	c.rmu.Lock()
	c.msg.Release()
	c.buf = nil
	c.rmu.Unlock()
	return nil
}

// CloseWrite ends the sending half gracefully where it offers CloseWrite.
func (c *pipeConn) CloseWrite() error {
	if cw, ok := c.p.W.(adapter.CloseWriter); ok {
		return cw.CloseWrite()
	}
	return errors.ErrUnsupported
}

type pipeAddr struct{}

func (pipeAddr) Network() string { return "zmux" }
func (pipeAddr) String() string  { return "pipe" }

func (c *pipeConn) addr(local bool) net.Addr {
	for _, x := range []any{c.p.R, c.p.W} {
		if local {
			if a, ok := x.(interface{ LocalAddr() net.Addr }); ok && a.LocalAddr() != nil {
				return a.LocalAddr()
			}
		} else if a, ok := x.(interface{ RemoteAddr() net.Addr }); ok && a.RemoteAddr() != nil {
			return a.RemoteAddr()
		}
	}
	return pipeAddr{}
}

func (c *pipeConn) LocalAddr() net.Addr  { return c.addr(true) }
func (c *pipeConn) RemoteAddr() net.Addr { return c.addr(false) }

func (c *pipeConn) SetDeadline(t time.Time) error {
	errR, errW := c.SetReadDeadline(t), c.SetWriteDeadline(t)
	if errR != nil {
		return errR
	}
	return errW
}

func (c *pipeConn) SetReadDeadline(t time.Time) error {
	if d, ok := c.p.R.(interface{ SetReadDeadline(time.Time) error }); ok {
		return d.SetReadDeadline(t)
	}
	if c.p.R == nil {
		return nil
	}
	return os.ErrNoDeadline
}

func (c *pipeConn) SetWriteDeadline(t time.Time) error {
	if d, ok := c.p.W.(interface{ SetWriteDeadline(time.Time) error }); ok {
		return d.SetWriteDeadline(t)
	}
	if c.p.W == nil {
		return nil
	}
	return os.ErrNoDeadline
}
