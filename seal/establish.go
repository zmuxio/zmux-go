package seal

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/adapter"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/seal/proto"
	"github.com/zmuxio/zmux-go/shaping"
)

// Peer is what an Establish learned of the other end. A client gets it with PeerOf; on a
// server it is AdmittedAs.
type Peer struct {
	// Value is Gate.Commit's result (server only).
	Value any
	// Credential is the credential the peer presented, nil: none.
	Credential *Credential
	// Static is the peer's static key.
	Static []byte
	// Handle is the PSK identity of the handshake (server side), nil
	// without a PSK.
	Handle []byte
	// StaticKeyID is the KeyId of the static public key this server used in
	// the handshake, the one Gate.Resolve chose or ServerConfig.StaticKey
	// (server side); zero on a client.
	StaticKeyID proto.KeyID
	// AppData is the application data the peer sent, in message order (from a
	// client messages 1 and 3, from a server message 2).
	AppData []AppData
	// Verdict is the Anchor's; zero when the peer was not judged (a client of a
	// server without ClientAnchor, a server under AllowPSKOnly).
	Verdict VerifyVerdict
	// Profile and Mode are those of the handshake.
	Profile    proto.Profile
	RecordMode zmux.RecordMode
	// PQConfidential reports that the handshake's Profile resists a quantum
	// adversary; PQAuthenticated that the peer's transcript signature, which
	// the verdict asked for, is post-quantum and verified.
	PQConfidential  bool
	PQAuthenticated bool
}

// PeerOf returns the Peer of a carrier Establish returned.
func PeerOf(p zmux.PipeIO) (*Peer, bool) {
	for _, x := range []any{p.W, p.R} {
		if c, ok := x.(adapter.CarrierPeer); ok {
			if v, ok := c.CarrierPeer().(*Peer); ok {
				return v, true
			}
		}
	}
	return nil, false
}

// ClientConfig is the client's side of Establish.
type ClientConfig struct {
	// Anchor judges the server. It is required unless AllowPSKOnly.
	Anchor Anchor
	// Signer, when set, signs the transcript in message 3, for a server whose
	// ClientAnchor asks for it.
	Signer Signer
	// LocalContext is passed to the Anchor as VerifyInput.LocalContext.
	LocalContext any
	// StaticKey is the client's static key; nil is a key generated once per process.
	// crypto/ecdh keeps the private key unexported, so it cannot be
	// zeroed when no longer used; it lives as long as the key value.
	StaticKey *ecdh.PrivateKey
	// Credential goes in message 3; nil: none.
	Credential *Credential
	// AppData supplies the application data of message 1, in Profiles 1 and 3
	// only, and of message 3, after the server is judged; nil: none.
	AppData AppDataSource
	// Shaper is asked for the plan of each handshake message; nil: none.
	Shaper shaping.HandshakeShaper
	// Handle and PSK select a profile with a pre-shared key; both empty
	// selects one without.
	Handle, PSK []byte
	// AllowedProfiles are the profiles this client may use, the first that fits Handle,
	// and PSK being used. nil: both ciphers, the one with hardware support
	// first. A refusal never makes a client choose another profile.
	AllowedProfiles []proto.Profile
	// ShapingLimits limit those plans.
	ShapingLimits shaping.Limits
	// ShapingBudget bounds padding before the session exists. An unset
	// budget uses Lightweight. Every padded message records its original
	// charge, including the default. At attachment each policy account must
	// fund its share, subject also to the session's local limits.
	ShapingBudget shaping.Budget
	// MaxAppData bounds the application data of a received message; zero is
	// proto.DefaultMaxAppData, negative no bound beyond the message.
	MaxAppData int
	// AllowPSKOnly accepts any server that knows the pre-shared key. It is an explicit
	// bootstrap and must not override trust the host already holds.
	AllowPSKOnly bool
	// RequirePQAuth fails a server that is not authenticated by a post-quantum
	// transcript signature.
	RequirePQAuth bool
	// RecordMode is the carrier's record mode; the zero value is Sealed.
	RecordMode zmux.RecordMode
}

var processKey = sync.OnceValues(func() (*ecdh.PrivateKey, error) {
	k, err := ecdh.X25519().GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", proto.ErrRandomFailed, err)
	}
	return k, nil
})

func (c *ClientConfig) profile(withPSK bool) (proto.Profile, error) {
	list := c.AllowedProfiles
	if list == nil {
		list = defaultClientProfiles()
	}
	for _, p := range list {
		if p.HasPSK() == withPSK {
			return p, nil
		}
	}
	return 0, fmt.Errorf("%w: no allowed profile fits the pre-shared key", proto.ErrInvalidConfig)
}

// Establish runs the client's handshake on p and returns the carrier for zmux.Start. On
// a failure p is closed, and nothing is retried: a different choice is a new carrier.
func Establish(ctx context.Context, p zmux.PipeIO, cfg *ClientConfig) (q zmux.PipeIO, err error) {
	// The bound and every failure close p through one closer: once. q is
	// a layer over p, so it ends with p.
	own := carrierio.NewCloser(p.R, p.W)
	stop := context.AfterFunc(ctx, own.Close)
	defer func() {
		if fired := !stop(); err == nil && (fired || ctx.Err() != nil) {
			err = context.Cause(ctx) // the bound closed p
		}
		if err != nil {
			if ctx.Err() != nil && !errors.Is(err, ErrNoReply) {
				err = context.Cause(ctx)
			}
			own.Close()
			q = zmux.PipeIO{}
		}
	}()
	// The AppData source, the Signer and the Anchor are host code: a panic
	// in one fails the handshake (and closes p above) instead of the
	// process. Deferred after the cleanup, so it runs first.
	defer func() {
		if r := recover(); r != nil {
			err = hostPanic(r)
		}
	}()
	if cfg.Anchor == nil && !cfg.AllowPSKOnly {
		return q, fmt.Errorf("%w: no Anchor", proto.ErrInvalidConfig)
	}
	if len(cfg.Handle) > 0 && len(cfg.PSK) == 0 {
		return q, fmt.Errorf("%w: Handle set without a pre-shared key", proto.ErrInvalidConfig)
	}
	if err := checkPQAuth(cfg.RequirePQAuth, cfg.Anchor); err != nil {
		return q, err
	}
	if cfg.RequirePQAuth && cfg.Anchor == nil {
		return q, fmt.Errorf("%w: RequirePQAuth without an Anchor", proto.ErrInvalidConfig)
	}
	handle, psk := cfg.Handle, cfg.PSK
	profile, err := cfg.profile(len(psk) > 0)
	if err != nil {
		return q, err
	}
	if cfg.AllowPSKOnly && !profile.HasPSK() {
		return q, fmt.Errorf("%w: AllowPSKOnly without a pre-shared key", proto.ErrInvalidConfig)
	}
	if cfg.RecordMode == zmux.RecordSealed {
		if err := zmux.CheckSealedCarrier(p); err != nil {
			return q, err
		}
	}
	key := cfg.StaticKey
	if key == nil {
		if key, err = processKey(); err != nil {
			return q, err
		}
	}
	var binding []byte
	if cfg.RecordMode == zmux.RecordBound {
		if binding, err = readBinding(ctx, p, true); err != nil {
			return q, err
		}
	}
	hs, err := proto.NewInitiator(proto.Config{Profile: profile, Mode: proto.Mode(cfg.RecordMode), Handle: handle, PSK: psk, Binding: binding, Static: key,
		MaxAppData: cfg.MaxAppData})
	if err != nil {
		return q, err
	}
	f := framingOf(p)
	var writes shaping.HandshakeWrites
	var acct zmux.HandshakePayer
	first := proto.Payload{}
	if profile.HasPSK() {
		if first.AppData, err = askAppData(ctx, cfg.AppData, AppDataRequest{Message: 1}); err != nil {
			return q, err
		}
	}
	hs.SetHead(proto.HelloHeaderLen(f, profile))
	if err := shape(ctx, timeshim.Real, cfg.Shaper, cfg.ShapingLimits, cfg.ShapingBudget, p, msgHello, hs, proto.HelloHeaderLen(f, profile), &first, &writes, &acct, 0); err != nil {
		return q, err
	}
	msg, err := hs.WriteMessage(nil, first)
	if err != nil {
		return q, err
	}
	hello, err := proto.AppendHello(nil, f, proto.Hello{Profile: profile, Mode: proto.Mode(cfg.RecordMode), Handle: handle, Msg1: msg})
	if err != nil {
		return q, err
	}
	writes[0].At = time.Now()
	if err := writeUnit(p, hello); err != nil {
		return q, err
	}
	writes[0].Baseline = uint64(len(hello)) - writes[0].Extra
	u := &unitReader{p: p, f: f}
	defer u.message.Release()
	reply, framingError, err := u.frame()
	if err != nil {
		if framingError {
			return q, err
		}
		if f == proto.Message && errors.Is(err, zmux.ErrMessageTooLarge) {
			return q, fmt.Errorf("%w: %w", proto.ErrTooLarge, err)
		}
		if ctx.Err() != nil {
			err = context.Cause(ctx)
		}
		return q, &NoReplyError{Err: err}
	}
	pl, err := hs.ReadMessage(reply)
	if err != nil {
		return q, err
	}
	peer := &Peer{Static: bytes.Clone(hs.PeerStatic()), Credential: pl.Credential, AppData: appData(2, pl.AppData), Profile: profile, RecordMode: cfg.RecordMode,
		PQConfidential: profile.PQConfidential()}
	// The server is judged before anything of this client is written.
	in, err := cfg.verify(ctx, peer, handle, pl)
	if err != nil {
		return q, err
	}
	last := proto.Payload{Credential: cfg.Credential, Proof: proofPlaceholder(cfg.Signer)}
	r := AppDataRequest{Message: 3, Peer: in}
	if cfg.Anchor != nil {
		v := peer.Verdict
		r.Verdict = &v
	}
	if last.AppData, err = askAppData(ctx, cfg.AppData, r); err != nil {
		return q, err
	}
	hs.SetHead(proto.FrameHeaderLen(f))
	if err := shape(ctx, timeshim.Real, cfg.Shaper, cfg.ShapingLimits, cfg.ShapingBudget, p, msgFinish, hs, proto.FrameHeaderLen(f), &last, &writes, &acct, 1); err != nil {
		return q, err
	}
	finish, err := writeProof(ctx, hs, last, cfg.Signer)
	if err != nil {
		return q, err
	}
	if finish, err = proto.AppendFrame(nil, f, finish); err != nil {
		return q, err
	}
	writes[1].At = time.Now()
	if err := writeUnit(p, finish); err != nil {
		return q, err
	}
	writes[1].Baseline = uint64(len(finish)) - writes[1].Extra
	res, err := hs.Finish()
	if err != nil {
		return q, err
	}
	q = wrapResult(p, u, res, peer, pl.FirstBytes)
	q.HandshakeWrites = writes
	return q, nil
}

// ErrNoReply matches the error of a client whose carrier ended, or whose
// handshake was cancelled or timed out, before message 2 (*NoReplyError).
var ErrNoReply = errors.New("seal: no reply")

// NoReplyError is a client's handshake that got no message 2. A server says
// nothing about a refused Hello, and one that stalls it leaves the client
// waiting until its own deadline, so give Establish a context with a time limit.
// It wraps the end of the carrier or ctx's error.
type NoReplyError struct{ Err error }

func (e *NoReplyError) Error() string {
	return "seal: no reply from the server (the Profile is not accepted, the Handle is unknown, " +
		"the pre-shared key is wrong, or the record mode is not allowed): " + e.Err.Error()
}

// Unwrap returns Err.
func (e *NoReplyError) Unwrap() error { return e.Err }

// Is matches ErrNoReply.
func (e *NoReplyError) Is(t error) bool { return t == ErrNoReply }

// writeProof writes the next message with a proof of signer, or without one
// when signer is nil.
func writeProof(ctx context.Context, hs *proto.Handshake, pl proto.Payload, signer Signer) ([]byte, error) {
	if signer == nil {
		return hs.WriteMessage(nil, pl)
	}
	return hs.WriteMessageProof(nil, pl, func(m []byte) ([]byte, error) { return signer.SignProof(ctx, m) })
}

// proofPlaceholder is the proof of signer with a signature of zeros, which
// gives the message its length before it is signed.
func proofPlaceholder(signer Signer) *proto.Proof {
	if signer == nil {
		return nil
	}
	alg, pub := signer.ProofKey()
	return &proto.Proof{Alg: alg, Pub: pub, Sig: make([]byte, alg.SigLen())}
}

// verify runs the Anchor over the server's message 2 and returns what it
// judged.
func (c *ClientConfig) verify(ctx context.Context, peer *Peer, handle []byte, pl proto.Payload) (*VerifyInput, error) {
	in := &VerifyInput{Role: zmux.RoleServer, Profile: peer.Profile, PeerStatic: peer.Static, PSKIdentity: handle,
		Credential: pl.Credential, PeerAppData: slices.Clone(peer.AppData), LocalContext: c.LocalContext}
	if c.Anchor == nil {
		return in, nil // AllowPSKOnly
	}
	v, pq, err := judge(ctx, c.Anchor, *in, pl.Proof, c.RequirePQAuth)
	if errors.Is(err, ErrVerifyUnavailable) {
		return nil, fmt.Errorf("%w: %w", ErrCredentialsFailed, err)
	}
	if err != nil {
		return nil, err
	}
	peer.Verdict, peer.PQAuthenticated = v, pq
	authenticated(peer.AppData)
	return in, nil
}

// askAppData runs src, nil for none; an error ends the handshake.
func askAppData(ctx context.Context, src AppDataSource, r AppDataRequest) ([]byte, error) {
	if src == nil {
		return nil, nil
	}
	b, err := src(ctx, r)
	if err != nil {
		return nil, fmt.Errorf("seal: application data of message %d: %w", r.Message, err)
	}
	return b, nil
}

// Messages of an Establish.
const (
	msgHello  = "hello"
	msgReply  = "reply"
	msgFinish = "finish"
)

// shape asks for the plan of the next message, applies the limits, waits out the
// delay and sets the padding of pl, whose message has head bytes before its
// Noise message: what the plan asks for within the protocol's room and what
// its charge admits after the messages before it.
func shape(ctx context.Context, clk timeshim.Clock, s shaping.HandshakeShaper, l shaping.Limits, budget shaping.Budget, p zmux.PipeIO, msg string, hs *proto.Handshake, head int, pl *proto.Payload, writes *shaping.HandshakeWrites, acct *zmux.HandshakePayer, index int) error {
	if s == nil {
		return nil
	}
	if budget.Validate() != nil || l.Validate() != nil {
		return zmux.ErrInvalidConfig
	}
	budget = budget.Resolved()
	kind := ""
	if p.Carrier != 0 {
		kind = p.Carrier.String()
	}
	var plan shaping.UnitPlan
	// Each handshake family has its own name: a plan made for the lengths of one
	// is never applied to another.
	_, _ = shaping.Ask(s, &shaping.HandshakeView{Kind: kind, Variant: p.Variant, Handshake: proto.HandshakeEstablish, Message: msg,
		Charges: shaping.NewInstalled(budget)}, &plan)
	inForce := l.InForce(budget)
	shaping.ApplyLimits(&plan, &inForce)
	if plan.Delay > 0 {
		t := timeshim.NewTimer(clk, plan.Delay)
		defer t.Stop()
		select {
		case <-t.C:
			writes[index].Delay = plan.Delay
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	noise := hs.EmptyMessageLen() + proto.PayloadLen(*pl)
	w := head + noise + max(p.WriteOverhead, 0)
	admitted := acct.Allowance(budget, l, writes[:index], plan.Charge)
	room := shaping.HandshakeRoom(w, int(min(uint64(max(join.HandshakeFloor-head-noise, 0)), admitted)), &plan)
	writes[index].Allowance = uint64(room)
	if v, ok := join.FitValue(room); ok {
		extra := uint64(join.ItemSize(v))
		receipt, ok := acct.Receipt(plan.Charge, extra)
		if !ok {
			return errPaddingUnpaid
		}
		pl.Padding, pl.PadEmpty = v, v == 0
		writes[index].Extra, writes[index].Charge = extra, receipt
	}
	return nil
}

// errPaddingUnpaid fails a handshake whose payer refused padding it
// admitted.
var errPaddingUnpaid = errors.New("seal: handshake padding unpaid")

// readBinding drives the carrier's handshake and reads its Binding (the Binding of the Bound mode). up says
// whether the writing half is the uplink, as it is at the client. Only a split carrier
// has an exporter per half.
func readBinding(ctx context.Context, p zmux.PipeIO, up bool) ([]byte, error) {
	for _, x := range []any{p.W, p.R} {
		if h, ok := x.(adapter.Handshaker); ok {
			if err := h.HandshakeContext(ctx); err != nil {
				return nil, fmt.Errorf("seal: carrier handshake: %w", err)
			}
		}
	}
	if p.Carrier != zmux.CarrierSplit {
		return zmux.ExportBoundCarrier(p, proto.BoundExporterLabel)
	}
	w, err := zmux.ExportBoundCarrier(zmux.PipeIO{W: p.W}, proto.BoundExporterLabel)
	if err != nil {
		return nil, err
	}
	r, err := zmux.ExportBoundCarrier(zmux.PipeIO{R: p.R}, proto.BoundExporterLabel)
	if err != nil {
		return nil, err
	}
	if up {
		return proto.BoundExporter(w, r)
	}
	return proto.BoundExporter(r, w)
}

// wrapResult makes the carrier of a finished handshake and replays any unread input.
func wrapResult(p zmux.PipeIO, u *unitReader, res *proto.Result, peer *Peer, first []byte) zmux.PipeIO {
	lower := u.replay()
	exp := &resultExporter{res: res, peer: peer}
	var q zmux.PipeIO
	if peer.RecordMode == zmux.RecordSealed {
		q = zmux.SealRecords(lower, res.Sealer, res.Opener, zmux.RecordSealed, exp)
	} else {
		q = rawCarrier(p, lower, peer.RecordMode, exp)
	}
	// Item 3 in Reply or Finish is already plaintext. Deliver it above
	// record protection, ahead of any read-ahead on the lower carrier.
	if len(first) == 0 {
		return q
	}
	if q.Framing == zmux.FramingRecords {
		return zmux.PrefixedMessagePipe(q, zmux.CopyMessage(first), nil)
	}
	return zmux.PrefixedPipe(q, bytes.Clone(first))
}

// resultExporter is the handshake's exporter: no exporter of the carrier passes through.
type resultExporter struct {
	res  *proto.Result
	peer *Peer
}

func (e *resultExporter) ExportKeyingMaterial(label string, context []byte, n int) ([]byte, error) {
	return e.res.ExportKeyingMaterial(label, context, n)
}

func (e *resultExporter) CarrierPeer() any { return e.peer }

func framingOf(p zmux.PipeIO) proto.Framing {
	if p.Framing == zmux.FramingRecords {
		return proto.Message
	}
	return proto.Stream
}

func writeUnit(p zmux.PipeIO, b []byte) error {
	return carrierio.WriteUnit(p.W, p.Framing == zmux.FramingRecords, b)
}

// unitReader reads handshake units from a carrier and keeps what is beyond them.
type unitReader struct {
	message zmux.ReceivedMessage
	end     error
	buf     []byte
	p       zmux.PipeIO
	used    int
	f       proto.Framing
}

// fill reads once: a whole message on a message carrier, some bytes on a byte stream.
//
//goland:noinspection GoDfaErrorMayBeNotNil // ReadMessage returns a message with its terminal status
func (u *unitReader) fill() error {
	if u.end != nil {
		return u.end
	}
	var err error
	if u.f == proto.Message {
		mr, ok := u.p.R.(zmux.MessageReader)
		if !ok {
			return errors.New("seal: Records framing needs a MessageReader")
		}
		var msg zmux.ReceivedMessage
		msg, err = mr.ReadMessage(zmux.MaxRecordSize)
		if msg.Len() > zmux.MaxRecordSize {
			msg.Release()
			return proto.ErrTooLarge
		}
		if err != nil && !msg.Present() {
			return err
		}
		u.end, err = err, nil
		u.message.Release()
		u.message = msg
		u.buf = msg.Bytes()
	} else {
		before := len(u.buf)
		u.buf, err = carrierio.ReadStreamUnit(u.p.R, u.buf, zmux.MaxUntakenRead+4096, 4096)
		if len(u.buf) > before {
			u.end, err = err, nil
		}
	}
	return err
}

func (u *unitReader) replay() zmux.PipeIO {
	if u.f == proto.Message {
		if len(u.buf) != 0 {
			m := u.message
			u.message = zmux.ReceivedMessage{}
			return zmux.PrefixedMessagePipe(u.p, m, u.end)
		}
		if u.end != nil {
			return zmux.PrefixedMessagePipe(u.p, zmux.ReceivedMessage{}, u.end)
		}
	}
	return zmux.PrefixedBytePipe(u.p, u.buf, u.used, u.end)
}

// frame returns the next Reply or Finish and identifies errors from its parser.
func (u *unitReader) frame() (unit []byte, framingError bool, err error) {
	if u.f == proto.Message {
		if err := u.fill(); err != nil {
			return nil, errors.Is(err, proto.ErrTooLarge), err
		}
		unit, _, err := proto.CutFrame(u.buf, u.f)
		u.buf = nil
		return unit, err != nil, err
	}
	for {
		unit, n, err := proto.CutFrame(u.buf[u.used:], u.f)
		if err == nil {
			u.used += n
			return unit, false, nil
		}
		if !errors.Is(err, proto.ErrIncomplete) {
			return nil, true, err
		}
		if err := u.fill(); err != nil {
			return nil, false, err
		}
	}
}
