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

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/admit"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/join"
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
	// Commit accepts the authenticated carrier after Finish and all required
	// checks. An error refuses the carrier: a *zmux.RefusalError is
	// reported to the client as its application close, any other error as
	// CONNECTION_REFUSED after parameters carried in message 2. Success completes Establish and
	// supplies Peer.Value to the listener. Session admission follows and
	// may still fail: state registered here for the session is released in
	// zmux.ListenerConfig.OnAbandon, called once if Accept never returns
	// the session.
	// A deadline that expires during Commit is seen only through ctx.
	Commit(ctx context.Context, r CommitRequest) (any, error)
}

// Resolution is what a Gate knows of a Handle before any authentication.
type Resolution struct {
	// PSK is the Handle's pre-shared key, of the Profile suite's length
	// (gate_error otherwise). The server copies it when Resolve returns
	// and never reads the slice again.
	PSK []byte
	// StaticKey is the X25519 server key this Handle's clients pin; nil
	// uses ServerConfig.StaticKey. With neither, the handshake fails as
	// gate_error before message 2: a Handle never falls back to a key it
	// was not given.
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
}

// ServerConfig is the server's side of Establish. A *ServerConfig is a
// zmux.PipeWrapper for ListenerConfig.WrapPipe, and zmux.NewListener calls its
// Validate. Unauthenticated refusals go to ListenerConfig.OnReject and
// are silent. After Finish and any required client credential and proof
// have verified, a refusal following a Reply with session parameters
// triggers a bounded attempt to send CONNECTION_CLOSE.
// Do not copy a ServerConfig after use.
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
	// StaticKey is the default X25519 static key. It is required when
	// AcceptedProfiles holds a Profile without a pre-shared key, which
	// has no Handle to choose a key by. A Handle's Resolution can override
	// it for that handshake; a server that gives every Handle its own key
	// can leave it nil.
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
	// peer. nil: only Sealed. Joins have their own check, Config.Security.AllowRecordMode.
	AllowRecordMode zmux.AllowRecordMode
	// Shaper is asked for the plan of each handshake message; nil: none. It is
	// called from concurrent handshakes. The Reply plan covers the whole
	// message, including the parameters record when the layer carries it.
	Shaper shaping.HandshakeShaper
	// AcceptedProfiles are the Profiles accepted. nil or empty: the default
	// set, the Profiles with a pre-shared key (1 and 3). Listing a Profile
	// without one (4, 5), which sends the node's credential to anonymous
	// clients, is the only way to accept it.
	AcceptedProfiles []proto.Profile
	// ShapingLimits limit those plans.
	ShapingLimits shaping.Limits
	// ShapingBudget bounds padding before the session exists. An unset
	// budget uses Lightweight. Every padded message records its original
	// charge, including the default. At attachment each policy account must
	// fund its share, subject also to the session's local limits.
	ShapingBudget shaping.Budget
	// HandshakeLimits bounds the replies computed at the same time; further
	// ones wait within their handshake timeout. Nil uses a limit for this
	// configuration of max(GOMAXPROCS, 2). Half the total, rounded up, is
	// available for anonymous Hellos, leaving at least one permit for PSK.
	HandshakeLimits *HandshakeLimits
	// MaxAppData bounds the application data of a received message; zero is
	// proto.DefaultMaxAppData, negative no bound beyond the message.
	MaxAppData int
	// RequirePQAuth fails a client that is not authenticated by a post-quantum
	// transcript signature; it needs ClientAnchor.
	RequirePQAuth bool

	defaultHandshakeLimits *HandshakeLimits
}

// HelloInfo is what message 1 proved when the server offers the session's
// transport parameters in message 2: the client holds the Handle's
// pre-shared key, and nothing else is verified. The listener gives it to
// zmux.ListenerConfig.OfferConfig as OfferRequest.Layer, for a Profile
// with a pre-shared key; the parameters it selects there bind the session.
type HelloInfo struct {
	Handle     []byte // the PSK identity
	Profile    proto.Profile
	RecordMode zmux.RecordMode
	// StaticKeyID is the KeyId of the static key this server uses in the
	// handshake (Peer.StaticKeyID).
	StaticKeyID proto.KeyID
}

// WrapPipe runs the server's side of Establish on a new carrier. A carrier whose first
// bytes identify a Join or a lane passes through for attachment to its session.
func (c *ServerConfig) WrapPipe(ctx context.Context, p zmux.PipeIO, hint zmux.PipeHint) (q zmux.PipeIO, err error) {
	// A panic in a host callback rejects only this carrier, without its
	// value, which may hold secrets: an unauthenticated client sees what
	// any gate_error rejection gives it. Once the client is authenticated
	// under a listener it stays a panic, which the listener reports to
	// the client as INTERNAL_ERROR.
	var authenticated bool
	defer func() {
		if r := recover(); r != nil {
			if authenticated {
				panic(hostPanic(r))
			}
			q, err = zmux.PipeIO{}, &zmux.RejectError{Reason: "gate_error", Err: hostPanic(r)}
		}
	}()
	return c.wrapPipe(ctx, p, hint, &authenticated)
}

// hostPanic is the error of a host callback that panicked; not the value,
// which may hold secrets.
func hostPanic(r any) error {
	return fmt.Errorf("%w: a host callback panicked (%T)", errGate, r)
}

func (c *ServerConfig) wrapPipe(ctx context.Context, p zmux.PipeIO, hint zmux.PipeHint, authed *bool) (zmux.PipeIO, error) {
	accepted, err := c.accepted()
	if err != nil {
		return zmux.PipeIO{}, err
	}
	f := framingOf(p)
	u := &unitReader{p: p, f: f}
	defer u.message.Release()
	setup := hint.Setup
	var clk timeshim.Clock = timeshim.Real
	if setup != nil {
		clk = setup.Clock()
	}

	// Restore the lower carrier's optional capabilities only when no
	// interrupt can close it under the returned halves.
	handoff := func() bool {
		if setup == nil {
			return true
		}
		var ok bool
		p, ok = setup.Handoff(p)
		u.p = p
		return ok
	}
	existing := func() (zmux.PipeIO, error) {
		if !handoff() {
			return zmux.PipeIO{}, context.Cause(ctx)
		}
		if setup != nil {
			setup.Existing()
		}
		return u.replay(), nil
	}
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
			return existing()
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
				return existing()
			}
			return zmux.PipeIO{}, &zmux.RejectError{Reason: "unknown_profile"}
		}
		break
	}
	if setup != nil {
		setup.BeginHandshake()
	}
	check := func() error { return carrierio.CheckDeadline(ctx, clk) }
	if err := check(); err != nil {
		return zmux.PipeIO{}, err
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
			return reject(gateError{"unknown_handle", err})
		case err != nil:
			return reject(gateError{"gate_error", err})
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
		if key == nil {
			return reject(fmt.Errorf("%w: Resolve gave no static key and ServerConfig has none", errGate))
		}
	}
	keyID := StaticKeyID(key.PublicKey().Bytes())
	var binding []byte
	if mode == zmux.RecordBound {
		var err error
		// A carrier without the Bound contract has no Binding to check it
		// with, which ends as auth. Its early data never reaches this point
		// before the carrier is complete (adapter.EarlyServerCarrier).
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
	msg, writes, offer, err := c.buildReply(ctx, setup, clk, hs, p, h, src, keyID, early)
	if err != nil {
		return reject(err)
	}
	if err := check(); err != nil {
		return zmux.PipeIO{}, err
	}
	if offer != nil {
		if err := offer.Prepare(); err != nil {
			return zmux.PipeIO{}, err
		}
		if err := check(); err != nil {
			return zmux.PipeIO{}, err
		}
	}
	writes[0].At = time.Now()
	if err := writeUnit(p, msg); err != nil {
		return zmux.PipeIO{}, err
	}
	writes[0].Baseline = uint64(len(msg)) - writes[0].Extra
	if offer != nil {
		offer.Commit()
	}
	u.buf = nil
	finish, _, err := u.frame()
	if err != nil {
		if errors.Is(err, proto.ErrTooLarge) || errors.Is(err, proto.ErrMalformed) {
			return reject(err)
		}
		return zmux.PipeIO{}, err // the carrier failed or ended
	}
	// No further raw I/O is needed. Keep cancellation from closing a
	// carrier we may need to write on, even while the Anchor is running.
	if !handoff() {
		return zmux.PipeIO{}, context.Cause(ctx)
	}
	third, err := hs.ReadMessage(finish)
	if err != nil {
		return reject(err)
	}
	peer := &Peer{Static: append([]byte(nil), hs.PeerStatic()...), Handle: bytes.Clone(h.Handle), Credential: third.Credential,
		AppData: append(early, appData(3, third.AppData)...), Profile: h.Profile, RecordMode: mode,
		PQConfidential: h.Profile.PQConfidential(), StaticKeyID: keyID}
	res, err := hs.Finish()
	if err != nil {
		return reject(err)
	}
	if c.ClientAnchor != nil {
		in := VerifyInput{Role: zmux.RoleClient, Profile: h.Profile, PeerStatic: peer.Static, PSKIdentity: h.Handle,
			Credential: third.Credential, PeerAppData: slices.Clone(peer.AppData), LocalContext: c.LocalContext}
		v, pq, err := judge(ctx, c.ClientAnchor, in, third.Proof, c.RequirePQAuth)
		if err != nil {
			return reject(err)
		}
		peer.Verdict, peer.PQAuthenticated = v, pq
		authenticated(peer.AppData)
	}
	// Only this point authorizes session output. A decrypted Finish alone
	// does not authenticate the client to the host.
	q := wrapResult(p, u, res, peer, third.FirstBytes)
	q.HandshakeWrites = writes
	if setup != nil {
		setup.Authenticate(q)
		*authed = true
	}
	if err := check(); err != nil {
		return zmux.PipeIO{}, err
	}
	if c.AllowRecordMode != nil && !c.AllowRecordMode(carrierInfo(p), mode, peer) {
		return reject(errMode)
	}
	// Commit is the final decision of Establish. The listener still
	// selects and admits the session after a successful Commit.
	if err := check(); err != nil {
		return zmux.PipeIO{}, err
	}
	if peer.Value, err = c.Gate.Commit(ctx, CommitRequest{Handle: h.Handle, Source: src, Peer: peer}); err != nil {
		err = gateError{"commit", err}
		return zmux.PipeIO{}, &zmux.RejectError{Profile: uint64(h.Profile), RecordMode: mode, Reason: reasonOf(err), Err: err}
	}
	return q, nil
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

// buildReply asks the host for the parts of message 2 and then computes it.
//
// Return the offer only when its whole record fits. It is committed
// by the caller after the successful write of message 2.
func (c *ServerConfig) buildReply(ctx context.Context, setup *zmux.SetupControl, clk timeshim.Clock, hs *proto.Handshake, p zmux.PipeIO, h proto.Hello,
	src netip.AddrPort, keyID proto.KeyID, early []AppData) (msg []byte, writes shaping.HandshakeWrites, offer *zmux.ParameterOffer, err error) {
	if err := ctx.Err(); err != nil {
		return nil, writes, nil, err
	}
	cred, err := c.Gate.Credential(ctx, CredentialRequest{Handle: h.Handle, Profile: h.Profile, Source: src,
		LocalContext: c.LocalContext, StaticKeyID: keyID})
	if err != nil {
		return nil, writes, nil, gateError{"gate_error", err}
	}
	second := proto.Payload{Credential: cred, Proof: proofPlaceholder(c.Signer)}
	known := &VerifyInput{Role: zmux.RoleClient, Profile: h.Profile, PSKIdentity: h.Handle, PeerAppData: early, LocalContext: c.LocalContext}
	if second.AppData, err = askAppData(ctx, c.AppData, AppDataRequest{Message: 2, Peer: known}); err != nil {
		return nil, writes, nil, gateError{"gate_error", err}
	}
	f := framingOf(p)
	hs.SetHead(proto.FrameHeaderLen(f))
	// Give the complete parameters record priority over optional padding.
	// Its TLV is part of the ordinary length the Reply shaper sees.
	if setup != nil && h.Profile.HasPSK() {
		mode, framing := zmux.RecordMode(h.Mode), p.Framing
		if mode == zmux.RecordSealed {
			framing = zmux.FramingRecords
		}
		hello := &HelloInfo{Handle: bytes.Clone(h.Handle), Profile: h.Profile, RecordMode: mode, StaticKeyID: keyID}
		if offer, err = setup.Offer(mode, framing, hello); err != nil {
			return nil, writes, nil, gateError{"gate_error", err}
		}
		if rec := offer.Record(); len(rec) != 0 {
			room, err := hs.FirstBytesRoom(second)
			if err != nil {
				return nil, writes, nil, err
			}
			if len(rec) <= room {
				second.FirstBytes = rec
			} else {
				offer = nil
			}
		} else {
			offer = nil
		}
	}
	if err := shape(ctx, clk, c.Shaper, c.ShapingLimits, c.ShapingBudget, p, msgReply, hs, proto.FrameHeaderLen(f), &second, &writes, new(zmux.HandshakePayer), 0); err != nil {
		return nil, writes, nil, err
	}
	msg, err = c.computeReply(ctx, hs, second, !h.Profile.HasPSK())
	if err != nil {
		return nil, writes, nil, err
	}
	msg, err = proto.AppendFrame(nil, f, msg)
	return msg, writes, offer, err
}

// computeReply computes message 2 under a permit of HandshakeLimits, given
// up while a Signer of the host's own signs.
func (c *ServerConfig) computeReply(ctx context.Context, hs *proto.Handshake, pl proto.Payload, anonymous bool) ([]byte, error) {
	limits := c.handshakeLimits()
	if err := limits.acquire(ctx, anonymous); err != nil {
		return nil, err
	}
	held := true
	defer func() {
		if held {
			limits.release(anonymous)
		}
	}()
	signer := c.Signer
	if _, local := signer.(keySigner); signer != nil && !local {
		signer = signerFunc{signer, func(ctx context.Context, m []byte) ([]byte, error) {
			limits.release(anonymous)
			held = false
			sig, err := c.Signer.SignProof(ctx, m)
			if err == nil {
				err = limits.acquire(ctx, anonymous)
				held = err == nil
			}
			return sig, err
		}}
	}
	return writeProof(ctx, hs, pl, signer)
}

// signerFunc is a Signer that signs through sign.
type signerFunc struct {
	Signer
	sign func(context.Context, []byte) ([]byte, error)
}

func (s signerFunc) SignProof(ctx context.Context, m []byte) ([]byte, error) { return s.sign(ctx, m) }

// Reasons of a refusal that has no error class in the protocol.
var (
	errProfile = errors.New("profile_disabled")
	errMode    = errors.New("record_mode")
	errBinding = errors.New("binding_unavailable")
	errGate    = errors.New("gate_error")
)

func supported(p proto.Profile) bool { return p.Supported() }

// Validate checks the static server settings, including the shaping budget
// and local limits. NewListener calls it before accepting any carriers.
func (c *ServerConfig) Validate() error {
	if _, err := c.accepted(); err != nil {
		return err
	}
	if err := c.ShapingBudget.Validate(); err != nil {
		return fmt.Errorf("%w: ServerConfig.ShapingBudget: %w", proto.ErrInvalidConfig, err)
	}
	if err := c.ShapingLimits.Validate(); err != nil {
		return fmt.Errorf("%w: ServerConfig.ShapingLimits: %w", proto.ErrInvalidConfig, err)
	}
	if !c.ShapingBudget.Fits(c.ShapingLimits) {
		return fmt.Errorf("%w: ServerConfig shaping budget conflicts with limits", proto.ErrInvalidConfig)
	}
	return nil
}

// accepted is the accepted set, or the configuration error.
func (c *ServerConfig) accepted() ([]proto.Profile, error) {
	switch {
	case c == nil || c.Gate == nil:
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
			return nil, fmt.Errorf("%w: ServerConfig without a StaticKey accepts Profile %d, which has no pre-shared key", proto.ErrInvalidConfig, p)
		}
	}
	return accepted, nil
}

func carrierInfo(p zmux.PipeIO) zmux.RecordPolicyInput {
	_, exp := zmux.Exporter(p)
	return zmux.RecordPolicyInput{HasExporter: exp, Secure: zmux.IsCarrierSecure(p), Label: p.Label, IsFirstPipe: true}
}

// Gate callbacks may wrap errors used by any other stage. Only the
// outer decision determines the reason. Keep the cause for diagnostics.
type gateError struct {
	reason string
	cause  error
}

func (e gateError) Error() string { return e.reason + ": " + e.cause.Error() }
func (e gateError) Unwrap() error { return e.cause }

// reasonOf is the local reject reason of a failure: the error class of
// the protocol, or a finer local reason.
func reasonOf(err error) string {
	if e, ok := errors.AsType[gateError](err); ok {
		return e.reason
	}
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
		{errBinding, "binding_unavailable"},
		{errGate, "gate_error"},
	} {
		if errors.Is(err, c.err) {
			return c.name
		}
	}
	return "failed"
}
