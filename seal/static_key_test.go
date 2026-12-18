package seal_test

import (
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"errors"
	"net"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/seal"
	"github.com/zmuxio/zmux-go/seal/proto"
)

// keyGate resolves each Handle to its pre-shared key and static key, and
// records what Credential and Commit are told.
type keyGate struct {
	links map[string]seal.Resolution

	asked   []seal.CredentialRequest
	commits []seal.CommitRequest
	mu      sync.Mutex
}

func (g *keyGate) Resolve(_ context.Context, h []byte, _ netip.AddrPort) (seal.Resolution, error) {
	r, ok := g.links[string(h)]
	if !ok {
		return seal.Resolution{}, seal.ErrUnknownHandle
	}
	return r, nil
}

func (g *keyGate) Credential(_ context.Context, r seal.CredentialRequest) (*proto.Credential, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.asked = append(g.asked, r)
	return nil, nil //nolint:nilnil // a nil Credential means none, per Gate
}

func (g *keyGate) Commit(_ context.Context, r seal.CommitRequest) (any, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.commits = append(g.commits, r)
	return "client", nil
}

// link is one Handle of a keyGate, with the client that uses it.
type link struct {
	handle, psk []byte
}

func newLink(t *testing.T) link {
	t.Helper()
	secret := make([]byte, 32)
	_, _ = rand.Read(secret)
	handle, psk, err := seal.DeriveHandlePSK(secret, []byte("test"), nil)
	if err != nil {
		t.Fatal(err)
	}
	return link{handle: handle, psk: psk}
}

func (l link) client(pinned *ecdh.PrivateKey) *seal.ClientConfig {
	return &seal.ClientConfig{Anchor: seal.PinAnchor(seal.StaticKeyID(pinned.PublicKey().Bytes())), Handle: l.handle, PSK: l.psk}
}

func keyID(k *ecdh.PrivateKey) proto.KeyID { return seal.StaticKeyID(k.PublicKey().Bytes()) }

// Each Handle's clients pin the key Resolve chooses for it, and Credential,
// Commit and the Peer learn which; a client that pins another key fails.
func TestResolveChoosesStaticKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	a, b, c := newLink(t), newLink(t), newLink(t)
	keyA, keyB, def := newKey(t), newKey(t), newKey(t)
	g := &keyGate{links: map[string]seal.Resolution{
		string(a.handle): {PSK: a.psk, StaticKey: keyA},
		string(b.handle): {PSK: b.psk, StaticKey: keyB},
		string(c.handle): {PSK: c.psk}, // the default key
	}}
	sc := &seal.ServerConfig{Gate: g, StaticKey: def}
	for _, tc := range []struct {
		name   string
		cc     *seal.ClientConfig
		key    *ecdh.PrivateKey
		pinned bool
	}{
		{name: "first handle", cc: a.client(keyA), key: keyA, pinned: true},
		{name: "second handle", cc: b.client(keyB), key: keyB, pinned: true},
		{name: "default key", cc: c.client(def), key: def, pinned: true},
		{name: "first handle pins the second key", cc: a.client(keyB), key: keyA},
		{name: "fallback pins another key", cc: c.client(keyA), key: def},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g.mu.Lock()
			g.asked, g.commits = nil, nil
			g.mu.Unlock()
			x, y := net.Pipe()
			if !tc.pinned {
				// The client fails after message 2 and closes its carrier;
				// the server, waiting for message 3, ends with it.
				serr := make(chan error, 1)
				go func() { _, err := sc.WrapPipe(ctx, zmux.NetPipe(y), zmux.PipeHint{}); serr <- err }()
				_, cerr := seal.Establish(ctx, zmux.NetPipe(x), tc.cc)
				_ = x.Close()
				if !errors.Is(cerr, seal.ErrNotPinned) {
					t.Fatalf("client %v", cerr)
				}
				if err := <-serr; err == nil {
					t.Fatal("server completed")
				}
				return
			}
			cp, sp, cerr, serr := establishPair(t, ctx, tc.cc, sc, zmux.NetPipe(x), zmux.NetPipe(y))
			if cerr != nil || serr != nil {
				t.Fatal(cerr, serr)
			}
			defer func() { _ = cp.W.Close(); _ = sp.W.Close() }()
			want := keyID(tc.key)
			cpeer, _ := seal.PeerOf(cp)
			if speer, ok := seal.PeerOf(sp); !ok || speer.StaticKeyID != want || cpeer.StaticKeyID != (proto.KeyID{}) {
				t.Fatalf("server Peer %+v, client Peer %+v", speer, cpeer)
			}
			g.mu.Lock()
			defer g.mu.Unlock()
			if len(g.asked) != 1 || g.asked[0].StaticKeyID != want {
				t.Fatalf("Credential asked %+v", g.asked)
			}
			if len(g.commits) != 1 || g.commits[0].Peer.StaticKeyID != want {
				t.Fatalf("Commit %+v", g.commits)
			}
		})
	}
}

// An invalid per-Handle override fails before message 2 even when the
// server has a valid default.
func TestResolveStaticKeyRefusals(t *testing.T) {
	p256, err := ecdh.P256().GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	l := newLink(t)
	g := &keyGate{links: map[string]seal.Resolution{string(l.handle): {PSK: l.psk, StaticKey: p256}}}
	sc := &seal.ServerConfig{Gate: g, StaticKey: newKey(t)}
	if err := sc.Validate(); err != nil {
		t.Fatal(err)
	}
	x, y := net.Pipe()
	cerr, serr := establishErrs(t, ctx, l.client(sc.StaticKey), sc, zmux.NetPipe(x), zmux.NetPipe(y))
	if !errors.Is(cerr, seal.ErrNoReply) {
		t.Fatalf("client %v", cerr)
	}
	if rej, ok := errors.AsType[*zmux.RejectError](serr); !ok || rej.Reason != "gate_error" {
		t.Fatalf("server %v", serr)
	}
	if len(g.asked) != 0 {
		t.Fatal("Credential asked")
	}
}

// A server that gives every Handle its own key needs no default. A Handle
// whose Resolution has no key is refused as gate_error before message 2,
// never answered with another key.
func TestStaticKeyPerHandleOnly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	a, b := newLink(t), newLink(t)
	keyA := newKey(t)
	g := &keyGate{links: map[string]seal.Resolution{
		string(a.handle): {PSK: a.psk, StaticKey: keyA},
		string(b.handle): {PSK: b.psk},
	}}
	sc := &seal.ServerConfig{Gate: g}
	x, y := net.Pipe()
	cp, sp, cerr, serr := establishPair(t, ctx, a.client(keyA), sc, zmux.NetPipe(x), zmux.NetPipe(y))
	if cerr != nil || serr != nil {
		t.Fatal(cerr, serr)
	}
	_ = cp.W.Close()
	_ = sp.W.Close()
	x, y = net.Pipe()
	cerr, serr = establishErrs(t, ctx, b.client(keyA), sc, zmux.NetPipe(x), zmux.NetPipe(y))
	if !errors.Is(cerr, seal.ErrNoReply) {
		t.Fatalf("client %v", cerr)
	}
	if rej, ok := errors.AsType[*zmux.RejectError](serr); !ok || rej.Reason != "gate_error" {
		t.Fatalf("server %v", serr)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.asked) != 1 || len(g.commits) != 1 {
		t.Fatalf("the keyless Handle reached Credential %d or Commit %d", len(g.asked)-1, len(g.commits)-1)
	}
}
