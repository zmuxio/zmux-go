package carrierio

import (
	"context"
	"crypto/tls"
	"io"
	"net"
	"sync/atomic"
)

// Input tracks the single reader below a decoder. Only the decoder may
// consume the wire. A deadline can observe it or request a notification
// before it asks for more, without installing a socket deadline.
type Input struct {
	TCP      *net.TCPConn
	Next     atomic.Pointer[func(uint64)]
	progress atomic.Uint64
}

// Position publishes the wire offset and decoder phase together. An
// empty socket need not mean the decoder has finished with its input.
func (in *Input) Position() (bytes uint64, decoding bool) {
	p := in.progress.Load()
	return p >> 1, p&1 != 0
}

// Read counts wire bytes, regardless of how much plaintext they yield.
func (in *Input) Read(src io.Reader, b []byte) (int, error) {
	if in.TCP == nil {
		return src.Read(b)
	}
	pos, _ := in.Position()
	in.progress.Store(pos << 1)
	if notify := in.Next.Load(); notify != nil {
		(*notify)(pos)
	}
	n, err := src.Read(b)
	in.progress.Store((pos+uint64(n))<<1 | 1)
	return n, err
}

// InputOf follows the decoder's actual read half. A connection identity
// alone does not imply that another read can complete.
func InputOf(x any) *Input {
	if t, ok := x.(*tls.Conn); ok {
		x = t.NetConn()
	}
	if r, ok := x.(interface{ CarrierInput() *Input }); ok {
		return r.CarrierInput()
	}
	return nil
}

// DecoderConn inserts the observer only where the decoder is constructed.
// Embedding TCPConn keeps its descriptor, half-close and copy methods.
func DecoderConn(c net.Conn) net.Conn {
	if tcp, ok := c.(*net.TCPConn); ok {
		return &decoderTCP{tcp, Input{TCP: tcp}}
	}
	return c
}

// DecoderSource preserves the carrier identity exposed by a decoder.
func DecoderSource(c net.Conn) net.Conn {
	if d, ok := c.(*decoderTCP); ok {
		return d.TCPConn
	}
	return c
}

type decoderTCP struct {
	*net.TCPConn
	input Input
}

func (c *decoderTCP) NetConn() net.Conn          { return c.TCPConn }
func (c *decoderTCP) CarrierInput() *Input       { return &c.input }
func (c *decoderTCP) Read(b []byte) (int, error) { return c.input.Read(c.TCPConn, b) }

// ClientTLS mirrors tls.Dialer's name inference over a connection we
// already own, including a custom WebSocket dialer's connection.
func ClientTLS(ctx context.Context, raw net.Conn, addr string, cfg *tls.Config) (net.Conn, error) {
	if cfg == nil {
		cfg = &tls.Config{}
	}
	if cfg.ServerName == "" {
		cfg = cfg.Clone()
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			host = addr
		}
		cfg.ServerName = host
	}
	//goland:noinspection GoResourceLeak // a view over raw, which the returned connection owns
	conn := DecoderConn(raw)
	tc := tls.Client(conn, cfg)
	if err := tc.HandshakeContext(ctx); err != nil {
		_ = tc.Close()
		return nil, err
	}
	return tc, nil
}
