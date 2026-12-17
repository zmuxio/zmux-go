package seal

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/admit"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/shapeacct"
	"github.com/zmuxio/zmux-go/seal/proto"
	"github.com/zmuxio/zmux-go/shaping"
)

// Gate is the server's host: it decides who may establish.
type Gate interface {
	// Resolve returns what the host knows of a Handle: its pre-shared key and
	// the static key its clients pin. It runs before any authentication, for
	// whoever sends a Handle, and has no side effect. An unknown Handle is an
	// error that errors.Is ErrUnknownHandle (the local reason
	// unknown_handle); any other error is a host failure (gate_error). Both
	// look the same to the client. A host negatively caches what it looks
	// up, unknown Handles included.
	Resolve(ctx context.Context, handle []byte, src netip.AddrPort) (Resolution, error)
	// Credential returns the node's credential for message 2, nil: none.
	Credential(ctx context.Context, r CredentialRequest) (*Credential, error)
	// Commit accepts a client after message 3 passed. It is where any state that
	// takes effect only with a successful handshake is stored. Its value is
	// Peer.Value; an error closes the carrier. It is the handshake's last
	// step that can fail: once it returns a value the carrier is accepted, a
	// deadline that expires while it runs is seen only through ctx.
	Commit(ctx context.Context, r CommitRequest) (any, error)
}

// Resolution is what a Gate knows of a Handle before any authentication.
type Resolution struct {
	// PSK is the Handle's pre-shared key, of the Profile suite's length
	// (gate_error otherwise). The server copies it when Resolve returns
	// and never reads the slice again.
	PSK []byte
	// StaticKey is the X25519 server key this Handle's clients pin; nil
	// uses ServerConfig.StaticKey.
	//
	// It is chosen before message 1 is authenticated, yet first used in
	// message 2, which follows only a message 1 that proves the pre-shared
	// key. Several deployments can share one listener this way, each with
	// its own key; a Profile without a pre-shared key has no Handle to
	// choose by and always uses ServerConfig.StaticKey.
	// It must be an X25519 key whose scalar is not all zero (gate_error).
	StaticKey *ecdh.PrivateKey
}

// ErrUnknownHandle is the error Gate.Resolve returns, or wraps, for a
// Handle it does not know: the local reason unknown_handle.
var ErrUnknownHandle = errors.New("seal: unknown handle")

// CredentialRequest is what Gate.Credential knows of a handshake: the gate
// chooses the credential the client can accept.
type CredentialRequest struct {
	LocalContext any
	Source       netip.AddrPort // may be the zero value
	Handle       []byte         // nil on a profile without a pre-shared key
	Profile      proto.Profile
	// StaticKeyID is the KeyId of the server's static public key of the
	// handshake, which the credential is to name.
	StaticKeyID proto.KeyID
}

// CommitRequest is what Gate.Commit receives of a client that passed message 3.
type CommitRequest struct {
	// Peer is the client: its static key, credential, the ClientAnchor's
	// verdict (zero without a ClientAnchor), and the Profile and Mode of the
	// handshake.
	Peer   *Peer
	Source netip.AddrPort // may be the zero value
	Handle []byte         // nil on a profile without a pre-shared key
	// StaticKeyID is the KeyId of the server's static public key of the
	// handshake (Peer.StaticKeyID).
	StaticKeyID proto.KeyID
}

// ServerConfig is the server's side of Establish. A *ServerConfig is a
// zmux.PipeWrapper for ListenerConfig.WrapPipe, and zmux.NewListener calls its
// Validate. Refusals go to ListenerConfig.OnReject, whose default stalls them;
// nothing is ever sent to report one. Do not copy a ServerConfig after use.
type ServerConfig struct {
	// Gate is the host's decision on clients; required.
	Gate Gate
	// ClientAnchor, when set, judges the client after message 3 (zmux.RoleClient).
	// nil: clients are not authenticated beyond the pre-shared key.
	ClientAnchor Anchor
	// Signer, when set, signs the transcript in message 2, for clients whose
	// Anchor asks for it. An accepted anonymous Hello can request a signature.
	Signer Signer
	// LocalContext is passed to Gate.Credential, AppData and the ClientAnchor.
	LocalContext any
	// StaticKey is the node's default static key: that of a Handle whose
	// Resolution names none, and of the Profiles without a pre-shared key
	// (4, 5), which require it. nil: every Handle's Resolution names its key.
	// crypto/ecdh keeps the private key unexported, so it cannot be
	// zeroed when no longer used; it lives as long as the key value.
	StaticKey *ecdh.PrivateKey
	// AppData supplies the application data of message 2; its request holds
	// what is known of the client then (the Profile, the PSK identity and the
	// data of message 1; the client's static key and credential arrive in
	// message 3). nil: none.
	//
	// The client is not authenticated yet. In Profiles 4 and 5 the data goes
	// to anyone who connects, so it may hold only public content. Every
	// handshake that reaches message 2 calls it, unauthenticated ones
	// included: it must be light and without side effects, and anything that
	// queries other systems waits until the handshake completes (Gate.Commit).
	AppData AppDataSource
	// AllowRecordMode is the check of a Hello's mode, with the Establish's Peer as its
	// peer. nil: only Sealed. Joins have their own check, Config.AllowRecordMode.
	AllowRecordMode zmux.AllowRecordMode
	// Shaper is asked for the plan of each handshake message; nil: none. It is
	// called from concurrent handshakes.
	Shaper shaping.HandshakeShaper
	// AcceptedProfiles are the Profiles accepted. nil or empty: the default
	// set, the Profiles with a pre-shared key (1 and 3). Listing a Profile
	// without one (4, 5), which sends the node's credential to anonymous
	// clients, is the only way to accept it.
	AcceptedProfiles []proto.Profile
	// ShapingLimits limit those plans.
	ShapingLimits shaping.Limits
	// ShapingBudget is the direction budget the session the carrier joins
	// sends under; its handshake charges pay the optional bytes of the
	// messages. The zero Budget is Lightweight. When attaching, a padded
	// message requires the same charge name and account chains, even for
	// a default charge. The session applies its own credit and limits.
	ShapingBudget shaping.Budget
	// HandshakeLimits limits concurrent reply construction. Nil uses a limit
	// for this configuration of max(GOMAXPROCS, 2). Half the total, rounded
	// up, is available for anonymous Hellos, leaving at least one permit for PSK.
	HandshakeLimits *HandshakeLimits
	// MaxAppData bounds the application data of a received message; zero is
	// proto.DefaultMaxAppData, negative no bound beyond the message.
	MaxAppData int
	// RequirePQAuth fails a client that is not authenticated by a post-quantum
	// transcript signature; it needs ClientAnchor.
	RequirePQAuth bool

	defaultHandshakeLimits *HandshakeLimits
}

// WrapPipe runs the server's side of Establish on a new carrier. A carrier whose first
// byte is 02 is a Join and passes on untouched; any other first byte is refused.
func (c *ServerConfig) WrapPipe(ctx context.Context, p zmux.PipeIO, hint zmux.PipeHint) (q zmux.PipeIO, err error) {
	// The Gate, AppData, Signer and AllowRecordMode are host code that an
	// unauthenticated peer reaches: a panic in any of them rejects the
	// carrier (gate_error), as an Anchor's does, and ends nothing else.
	defer func() {
		if r := recover(); r != nil {
			q, err = zmux.PipeIO{}, &zmux.RejectError{Reason: "gate_error", Err: hostPanic(r)}
		}
	}()
	return c.wrapPipe(ctx, p, hint)
}

// hostPanic is the error of a host callback that panicked; not the value,
// which may hold secrets.
func hostPanic(r any) error {
	return fmt.Errorf("%w: a host callback panicked (%T)", errGate, r)
}

func (c *ServerConfig) wrapPipe(ctx context.Context, p zmux.PipeIO, hint zmux.PipeHint) (zmux.PipeIO, error) {
	accepted, err := c.accepted()
	if err != nil {
		return zmux.PipeIO{}, err
	}
	f := framingOf(p)
	u := &unitReader{p: p, f: f}
	defer u.message.Release()
	for {
		if f == proto.Message || len(u.buf) == 0 {
			if err := u.fill(); err != nil {
				return zmux.PipeIO{}, err
			}
		}
		switch proto.Dispatch(u.buf, f) {
		case join.ClassIncomplete:
			continue
		case join.ClassJoin:
			return u.replay(), nil
		case join.ClassEstablish:
		default:
			fr := zmux.FramingByteStream
			if f == proto.Message {
				fr = zmux.FramingRecords
			}
			lane, need := admit.FirstRecordIsLane(u.buf, fr)
			if need > 0 {
				if err := u.fill(); err != nil {
					return zmux.PipeIO{}, err
				}
				continue
			}
			if lane {
				return u.replay(), nil
			}
			return zmux.PipeIO{}, &zmux.RejectError{Reason: "unknown_profile"}
		}
		break
	}
	var h proto.Hello
	for {
		var err error
		h, _, err = proto.ParseHelloExact(u.buf, f)
		if err == nil {
			break
		}
		if !errors.Is(err, proto.ErrIncomplete) {
			return zmux.PipeIO{}, &zmux.RejectError{Reason: reasonOf(err), Err: err}
		}
		if err := u.fill(); err != nil {
			return zmux.PipeIO{}, err
		}
	}
	// The parsed Hello aliases its input through the final gate commit.
	hello := u.message
	u.message = zmux.ReceivedMessage{}
	defer hello.Release()
	mode := zmux.RecordMode(h.Mode)
	reject := func(err error) (zmux.PipeIO, error) {
		if ctx.Err() != nil {
			return zmux.PipeIO{}, ctx.Err()
		}
		return zmux.PipeIO{}, &zmux.RejectError{Profile: uint64(h.Profile), RecordMode: mode, Reason: reasonOf(err), Err: err}
	}
	if !slices.Contains(accepted, h.Profile) {
		return reject(errProfile)
	}
	withPSK := h.Profile.HasPSK()
	if mode != zmux.RecordSealed && c.AllowRecordMode == nil {
		return reject(errMode)
	}
	if mode == zmux.RecordSealed {
		if err := zmux.CheckSealedCarrier(p); err != nil {
			return reject(err)
		}
	}
	src := hint.Source
	var psk []byte
	key := c.StaticKey
	if withPSK {
		r, err := c.Gate.Resolve(ctx, h.Handle, src)
		switch {
		case errors.Is(err, ErrUnknownHandle):
			return reject(err)
		case err != nil:
			return reject(fmt.Errorf("%w: %w", errGate, err))
		}
		// The Resolution is checked here, in one place. The server keeps
		// its own copy of the key and zeroes it when the handshake ends,
		// so the host may change its buffer once Resolve has returned.
		if n, want := len(r.PSK), h.Profile.PSKLen(); n != want {
			return reject(fmt.Errorf("%w: Resolve's pre-shared key is %d bytes, not %d", errGate, n, want))
		}
		psk = slices.Clone(r.PSK)
		defer clear(psk)
		if r.StaticKey != nil {
			if err := checkStaticKey(r.StaticKey); err != nil {
				return reject(fmt.Errorf("%w: Resolve's static key %w", errGate, err))
			}
			key = r.StaticKey
		}
	}
	if key == nil {
		// Only a Handle can lack a key: accepted() requires the default
		// for the Profiles without one.
		return reject(errNoStaticKey)
	}
	keyID := StaticKeyID(key.PublicKey().Bytes())
	var binding []byte
	if mode == zmux.RecordBound {
		var err error
		// A carrier without the Bound contract has no Binding to check it
		// with, which ends as auth. Its early data never reaches this point
		// before the carrier is complete (zmux.EarlyServerCarrier).
		if binding, err = readBinding(ctx, p, false); err != nil {
			return reject(fmt.Errorf("%w: %w", errBinding, err))
		}
	}
	hs, err := proto.NewResponder(proto.Config{Profile: h.Profile, Mode: h.Mode, Handle: h.Handle, PSK: psk, Binding: binding, Static: key,
		MaxAppData: c.MaxAppData})
	if err != nil {
		return reject(err)
	}
	first, err := hs.ReadMessage(h.Msg1)
	if err != nil {
		return reject(err)
	}
	if err := hs.CheckReplyKey(); err != nil {
		return reject(err)
	}
	early := appData(1, first.AppData)
	msg, writes, carried, err := c.buildReply(ctx, hs, p, h, src, keyID, early, hint.FirstBytes)
	if err != nil {
		return reject(err)
	}
	if err := ctx.Err(); err != nil {
		return zmux.PipeIO{}, err
	}
	writes[0].At = time.Now()
	if err := writeUnit(p, msg); err != nil {
		return zmux.PipeIO{}, err
	}
	writes[0].Baseline = uint64(len(msg)) - writes[0].Extra
	if carried > 0 {
		// The session's first bytes went in message 2 (item 3); its
		// Locator is registered only once message 3 verified, when the
		// session starts on the result.
		hint.FirstBytes.Sent = carried
	}
	u.buf = nil
	finish, _, err := u.frame()
	if err != nil {
		if errors.Is(err, proto.ErrTooLarge) || errors.Is(err, proto.ErrMalformed) {
			return reject(err)
		}
		return zmux.PipeIO{}, err // the carrier failed or ended
	}
	third, err := hs.ReadMessage(finish)
	if err != nil {
		return reject(err)
	}
	peer := &Peer{Static: append([]byte(nil), hs.PeerStatic()...), Handle: bytes.Clone(h.Handle), Credential: third.Credential,
		AppData: append(early, appData(3, third.AppData)...), Profile: h.Profile, RecordMode: mode,
		PQConfidential: h.Profile.PQConfidential(), StaticKeyID: keyID}
	if c.ClientAnchor != nil {
		in := VerifyInput{Role: zmux.RoleClient, Profile: h.Profile, PeerStatic: peer.Static, PSKIdentity: h.Handle,
			Credential: third.Credential, PeerAppData: slices.Clone(peer.AppData), LocalContext: c.LocalContext}
		v, pq, err := judge(ctx, c.ClientAnchor, in, third.Proof, c.RequirePQAuth)
		if e := ctx.Err(); e != nil {
			// Cancelled during or right after Verify: not a refusal (the
			// caller closes the carrier, as on every other failure).
			return zmux.PipeIO{}, e
		}
		if err != nil {
			return reject(err)
		}
		peer.Verdict, peer.PQAuthenticated = v, pq
		authenticated(peer.AppData)
	}
	if c.AllowRecordMode != nil && !c.AllowRecordMode(carrierInfo(p), mode, peer) {
		return reject(errMode)
	}
	// Commit is the last step that can fail: the handshake completes and
	// the deadline is checked before it, and nothing refuses the carrier
	// after it returned a value.
	res, err := hs.Finish()
	if err != nil {
		return reject(err)
	}
	if err := ctx.Err(); err != nil || !carrierio.CommitPoint(ctx) {
		return zmux.PipeIO{}, context.Cause(ctx)
	}
	q := wrapResult(p, u, res, peer)
	q.HandshakeWrites = writes
	if peer.Value, err = c.Gate.Commit(ctx, CommitRequest{Handle: h.Handle, Source: src, Peer: peer, StaticKeyID: keyID}); err != nil {
		err = fmt.Errorf("%w: %w", errCommit, err)
		if carried > 0 {
			// The client holds the session's parameters from message 2
			// and may already run it: the session core writes its
			// CONNECTION_CLOSE on the completed carrier, so that it ends
			// at once instead of taking the carrier's end for a lost pipe.
			err = refusal(q, err)
		}
		return zmux.PipeIO{}, &zmux.RejectError{Profile: uint64(h.Profile), RecordMode: mode, Reason: reasonOf(err), Err: err}
	}
	return q, nil
}

// RefusalError is the error a Gate.Commit returns to refuse a client with an
// application error code: a client that already holds the session's
// parameters (message 2 carried them) ends with the ApplicationError of
// Code and Reason. Any other Commit error ends it with CONNECTION_REFUSED.
type RefusalError struct {
	Reason string
	Code   zmux.ApplicationErrorCode
}

func (r *RefusalError) Error() string {
	return fmt.Sprintf("seal: refused (code %#x): %s", uint64(r.Code), r.Reason)
}

// refusal is the refusal at Commit of a client whose message 2 carried the
// session's first bytes: the session core writes the unstarted session's
// close on q, the application close of a RefusalError, else
// CONNECTION_REFUSED.
func refusal(q zmux.PipeIO, cause error) error {
	u := &carrierio.UnstartedCloseError{Carrier: q, Err: cause}
	if r, ok := errors.AsType[*RefusalError](cause); ok {
		u.App, u.Code, u.Reason = true, uint64(r.Code), r.Reason
	}
	return u
}

// checkStaticKey reports a static key that is not X25519 or whose scalar
// is all zero.
func checkStaticKey(k *ecdh.PrivateKey) error {
	if k.Curve() != ecdh.X25519() {
		return errors.New("is not X25519")
	}
	var zero byte
	for _, b := range k.Bytes() {
		zero |= b
	}
	if zero == 0 {
		return errors.New("has an all-zero scalar")
	}
	return nil
}

// buildReply holds one execution permit through the last host callback and
// the completion of message 2. Sending it and waiting for message 3 hold none.
//
// With fb, a Profile whose message 2 knows the carrier's first bytes
// (XXhfs+psk0, secure-carrier/SPEC.md Section 6.3) carries the session's
// first bytes in it when they all fit; carried is their length, 0 when they
// follow at completion.
func (c *ServerConfig) buildReply(ctx context.Context, hs *proto.Handshake, p zmux.PipeIO, h proto.Hello,
	src netip.AddrPort, keyID proto.KeyID, early []AppData, fb *zmux.FirstBytes) (msg []byte, writes shaping.HandshakeWrites, carried int, err error) {
	if err := ctx.Err(); err != nil {
		return nil, writes, 0, err
	}
	limits := c.handshakeLimits()
	anon := !h.Profile.HasPSK()
	if !limits.acquire(anon) {
		return nil, writes, 0, errHandshakeCapacity
	}
	defer limits.release(anon)
	cred, err := c.Gate.Credential(ctx, CredentialRequest{Handle: h.Handle, Profile: h.Profile, Source: src,
		LocalContext: c.LocalContext, StaticKeyID: keyID})
	if err != nil {
		return nil, writes, 0, fmt.Errorf("%w: %w", errGate, err)
	}
	second := proto.Payload{Credential: cred, Proof: proofPlaceholder(c.Signer)}
	known := &VerifyInput{Role: zmux.RoleClient, Profile: h.Profile, PSKIdentity: h.Handle, PeerAppData: early, LocalContext: c.LocalContext}
	if second.AppData, err = askAppData(ctx, c.AppData, AppDataRequest{Message: 2, Peer: known}); err != nil {
		return nil, writes, 0, fmt.Errorf("%w: %w", errGate, err)
	}
	f := framingOf(p)
	hs.SetHead(proto.FrameHeaderLen(f))
	if fb != nil && fb.Bytes != nil && h.Profile.HasPSK() && f == proto.Stream {
		// What the configuration may depend on is known after message 1:
		// the PSK identity, the Profile and the record mode.
		second.FirstBytes = fb.Bytes(zmux.RecordMode(h.Mode), &Peer{Handle: bytes.Clone(h.Handle), Profile: h.Profile,
			RecordMode: zmux.RecordMode(h.Mode), PQConfidential: h.Profile.PQConfidential(), StaticKeyID: keyID})
	}
	if err := shape(ctx, c.Shaper, c.ShapingLimits, c.ShapingBudget, p, msgReply, hs, proto.FrameHeaderLen(f), &second, &writes, new(shapeacct.Handshake), 0); err != nil {
		return nil, writes, 0, err
	}
	if n := len(second.FirstBytes); n > 0 {
		// All of them or none: the rest of a record could not follow it
		// through every record mode.
		if room, err := hs.FirstBytesRoom(second); err != nil || room < n {
			second.FirstBytes = nil
		}
	}
	carried = len(second.FirstBytes)
	msg, err = writeProof(ctx, hs, second, c.Signer)
	if err != nil {
		return nil, writes, 0, err
	}
	msg, err = proto.AppendFrame(nil, f, msg)
	return msg, writes, carried, err
}

// Reasons of a refusal that has no error class in the protocol.
var (
	errProfile           = errors.New("profile_disabled")
	errMode              = errors.New("record_mode")
	errBinding           = errors.New("binding_unavailable")
	errGate              = errors.New("gate_error")
	errCommit            = errors.New("commit")
	errHandshakeCapacity = errors.New("handshake_capacity")
	errNoStaticKey       = errors.New("no_static_key")
)

func supported(p proto.Profile) bool { return p.Supported() }

// Validate reports a configuration that cannot serve (proto.ErrInvalidConfig): a
// missing Gate, a missing StaticKey with a Profile without a pre-shared key
// accepted, or an unknown or reserved Profile among AcceptedProfiles. zmux.NewListener calls it for a ServerConfig in
// ListenerConfig.WrapPipe.
func (c *ServerConfig) Validate() error {
	_, err := c.accepted()
	return err
}

// accepted is the accepted set, or the configuration error.
func (c *ServerConfig) accepted() ([]proto.Profile, error) {
	switch {
	case c.Gate == nil:
		return nil, fmt.Errorf("%w: ServerConfig without a Gate", proto.ErrInvalidConfig)
	case c.HandshakeLimits != nil && c.HandshakeLimits.totalLimit == 0:
		return nil, fmt.Errorf("%w: uninitialized Establish handshake limits", proto.ErrInvalidConfig)
	case c.RequirePQAuth && c.ClientAnchor == nil:
		return nil, fmt.Errorf("%w: RequirePQAuth without a ClientAnchor", proto.ErrInvalidConfig)
	}
	if err := checkPQAuth(c.RequirePQAuth, c.ClientAnchor); err != nil {
		return nil, err
	}
	if c.StaticKey != nil {
		if err := checkStaticKey(c.StaticKey); err != nil {
			return nil, fmt.Errorf("%w: ServerConfig.StaticKey %w", proto.ErrInvalidConfig, err)
		}
	}
	accepted := c.AcceptedProfiles
	if len(accepted) == 0 {
		accepted = serverProfiles
	}
	for _, p := range accepted {
		if !supported(p) {
			return nil, fmt.Errorf("%w: ServerConfig.AcceptedProfiles holds %d, not a supported Establish Profile", proto.ErrInvalidConfig, p)
		}
		if c.StaticKey == nil && !p.HasPSK() {
			return nil, fmt.Errorf("%w: ServerConfig without a StaticKey accepts Profile %d, which has no Handle to resolve a key by", proto.ErrInvalidConfig, p)
		}
	}
	return accepted, nil
}

func carrierInfo(p zmux.PipeIO) zmux.RecordPolicyInput {
	_, exp := zmux.Exporter(p)
	return zmux.RecordPolicyInput{HasExporter: exp, Secure: zmux.IsCarrierSecure(p), Label: p.Label, IsFirstPipe: true}
}

// reasonOf is the local reject reason of a failure: the error class of
// the protocol, or a finer local reason.
func reasonOf(err error) string {
	if errors.Is(err, ErrVerifyUnavailable) {
		return "verify_unavailable"
	}
	if n, ok := proto.ErrorClass(err); ok {
		return n // the one table of the handshake's error classes
	}
	for _, c := range []struct {
		err  error
		name string
	}{
		{errProfile, "profile_disabled"}, {errMode, "record_mode"},
		{errBinding, "binding_unavailable"}, {ErrUnknownHandle, "unknown_handle"},
		{errGate, "gate_error"}, {errCommit, "commit"}, {errHandshakeCapacity, "handshake_capacity"},
		{errNoStaticKey, "no_static_key"},
	} {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "failed"
}
