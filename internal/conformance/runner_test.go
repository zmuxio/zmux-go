//go:build zmux_interop

package conformance

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime/debug"
	"slices"
	"strings"
	"testing"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// specDir holds the specification's public fixtures, copied unchanged
// from the specification.
// localDirs, when present, hold traces kept in the development repository
// only: the specification's traces of the local sender policy and this
// repository's own traces of local behaviour. A missing one is skipped.
const specDir = "../../testdata/spec/fixtures"

var localDirs = []string{"../../testdata/local/spec-traces", "../../testdata/local/traces"}

type profile struct {
	TP     map[string]any `json:"tp"`
	Config map[string]any `json:"config"`
	Test   map[string]any `json:"test"`
}

type header struct {
	ID        string   `json:"id"`
	Profile   string   `json:"profile"`
	LocalRole string   `json:"local_role"`
	Overrides profile  `json:"overrides"`
	Groups    []string `json:"groups"`
}

func decodeJSON(b []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	return d.Decode(v)
}

func loadProfiles(t *testing.T) map[string]profile {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(specDir, "profiles.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]profile
	if err := decodeJSON(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

var policyByName = map[string]core.Policy{"affinity": core.PolicyAffinity, "session-affinity": core.PolicySessionAffinity,
	"spread-eta": core.PolicySpreadETA, "spread-round-robin": core.PolicySpreadRoundRobin,
	"spread-rate-weighted": core.PolicySpreadRateWeighted}

// traceFiles lists the traces under dir, sorted.
func traceFiles(dir string) []string {
	var files []string
	_ = filepath.WalkDir(dir, func(p string, _ os.DirEntry, _ error) error {
		if strings.HasSuffix(p, ".ndjson") {
			files = append(files, p)
		}
		return nil
	})
	slices.Sort(files)
	return files
}

func TestTraces(t *testing.T) {
	profiles := loadProfiles(t)
	files := traceFiles(filepath.Join(specDir, "traces"))
	index, err := os.ReadFile(filepath.Join(specDir, "traces", "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	var inventory struct {
		Traces []json.RawMessage `json:"traces"`
	}
	if err := decodeJSON(index, &inventory); err != nil {
		t.Fatal(err)
	}
	if len(files) != len(inventory.Traces) || len(files) == 0 {
		t.Fatalf("found %d specification traces, want %d from index", len(files), len(inventory.Traces))
	}
	for _, dir := range localDirs {
		if _, err := os.Stat(dir); err != nil {
			t.Logf("%s absent: skipped", dir)
			continue
		}
		local := traceFiles(dir)
		if len(local) == 0 {
			t.Errorf("%s holds no traces", dir)
		}
		files = append(files, local...)
	}
	for _, f := range files {
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		lines := bytes.Split(bytes.TrimSpace(raw), []byte("\n"))
		var h header
		if err := decodeJSON(lines[0], &h); err != nil {
			t.Fatal(err)
		}
		t.Run(h.ID, func(t *testing.T) {
			defer func() {
				if p := recover(); p != nil {
					t.Fatalf("panic: %v\n%s", p, debug.Stack())
				}
			}()
			r := newRunner(t, h, profiles)
			for i, l := range lines[1:] {
				var st map[string]any
				if err := decodeJSON(l, &st); err != nil {
					t.Fatal(err)
				}
				if err := r.step(st); err != nil {
					t.Fatalf("step %d (%s): %v\n%s", i+1, st["op"], err, l)
				}
				// The gauges are running sums: they match a recount.
				if err := r.s.CheckWaiting(); err != nil {
					t.Fatalf("step %d: %v", i+1, err)
				}
				if g := r.s.Gauges(); g.BytesUnread != r.s.RecvBufferedSum() || g.BytesUnsent < g.BlockedByStreams+g.BlockedBySession+g.BlockedByLimit {
					t.Fatalf("step %d: %+v, recounted %d unread", i+1, g, r.s.RecvBufferedSum())
				}
			}
			if e := r.s.Err(); e != nil && !r.closeCovered {
				t.Fatalf("session closed without expect_close: %v", e)
			}
		})
	}
}

type rlane struct {
	closed  string // "", "graceful", "abort"
	in      []byte // unconsumed inbound bytes
	frames  []map[string]any
	first   []map[string]any
	recIdx  []int
	recs    int
	written uint64
}

type rpipe struct {
	lanes    map[uint64]*rlane
	held     []map[string]any // peer_send steps held until the carrier handshake completes
	acc      *join.Acceptor
	hello    []byte
	replyIn  []byte
	id       uint64
	in, out  bool
	framing  core.Framing
	writable bool
	channel  bool
	// A local join: joining until the Reply; hello holds what JoinHello wrote and
	// acc reads it as the peer (Hello last read).
	joining bool
	// The carrier handshake is pending (pipe_up handshake): peer bytes are
	// carrier early data, held by the adapter until it completes.
	hsPending bool
}

func (p *rpipe) lane(l uint64) *rlane {
	if p.lanes[l] == nil {
		p.lanes[l] = &rlane{}
	}
	return p.lanes[l]
}

type rcarrier struct {
	slot                 *core.PendingSlot // listener slot held until the first record
	up                   map[string]any    // the pipe_up step of a carrier whose handshake is pending
	held                 []map[string]any  // peer_send steps held until its handshake completes
	heldHello            *join.Hello
	pendingAuthorization *core.PeerJoin
	pj                   *core.PeerJoin
	joiner               *join.Joiner // the scripted peer
	name                 string
	via                  string
	dir                  string
	conn                 string
	outcome              string // what the handshake came to: accept, refuse, reject, fatal, or "" while it runs
	binding              []byte
	buf                  []byte
	reply                []byte
	msgs                 [][]byte // units held until Confirmed
	pipe                 uint64
	lane                 uint64
	deadline             core.Time
	hsDeadline           core.Time
	framing              core.Framing
	attached             bool
	channel              bool
	rejected             bool
	confirm              bool // write the confirmation once the Reply came
	decision             join.Decision
	holdAuthorization    bool
}

type runner struct {
	initial core.Config // peer input and parameters for pre-handshake restarts

	ep           runnerEpochs
	pairing      core.SplitPairing
	stepNo       any
	carriers     map[string]*rcarrier
	t            *testing.T
	s            *core.Session
	streams      map[string]*core.Stream
	pipes        map[uint64]*rpipe
	evSeen       map[string]int
	enc          encodeCtx
	modes        map[string]bool // AllowRecordMode; nil accepts every mode
	h            header
	events       []core.Event
	closesSent   []map[string]any
	pending      core.PendingCarriers
	b            core.Batch
	now          core.Time
	closeCovered bool
}

func merge(dst, src map[string]any) map[string]any {
	out := map[string]any{}
	maps.Copy(out, dst)
	maps.Copy(out, src)
	return out
}

func ms(v any) core.Duration { return core.Duration(num(v)) * core.Millisecond }

func newRunner(t *testing.T, h header, profiles map[string]profile) *runner {
	t.Helper()
	p := profiles[h.Profile]
	tp := merge(p.TP, h.Overrides.TP)
	cf := merge(p.Config, h.Overrides.Config)
	// The test-mode sender: the ETA choice, no probation,
	// no redundant copies, standby pipes probed at 15 s.
	switch cf["sender"] {
	case nil:
	case "test-mode":
		for k, v := range map[string]any{"scheduler": "spread-eta", "probation": json.Number("0"),
			"redundancy": "off", "standby_probe": json.Number("0")} {
			if _, ok := cf[k]; !ok {
				cf[k] = v
			}
		}
	default:
		t.Fatalf("unknown sender %v", cf["sender"])
	}
	th := merge(p.Test, h.Overrides.Test)
	cfg := core.DefaultConfig()
	unconfirmedCap := core.DefaultMaxUnconfirmed
	if v, ok := th["unconfirmed_cap"]; ok {
		unconfirmedCap = int(num(v))
	}
	cfg.SessionPolicy.Limits.PendingPeerJoins = unconfirmedCap
	cfg.Local = paramsFromMap(tp)
	cfg.Test.Enabled = true
	// A profile's sessions: pipe 0 is end to end by declaration.
	cfg.Declared = true
	cfg.JoinEarlyHello = 8 << 10
	if g, ok := th["grease_tp"].(map[string]any); ok {
		cfg.Local.GreaseID = num(g["id"])
		cfg.Local.GreaseValue = hexb(g["value"])
	}
	if g, ok := th["grease_tlv"].(map[string]any); ok {
		cfg.Test.GreaseTLV = &wire.TLV{Type: num(g["type"]), Value: hexb(g["value"])}
	}
	if v, ok := th["ping_seq_start"]; ok {
		cfg.Test.PingSeqStart = num(v)
	}
	if v, ok := th["rtt_ms"]; ok {
		cfg.Test.RTT = ms(v)
	}
	if m, ok := th["pipe_rtt_ms"].(map[string]any); ok {
		cfg.Test.PipeRTT = map[uint64]core.Duration{}
		for k, v := range m {
			cfg.Test.PipeRTT[num(json.Number(k))] = ms(v)
		}
	}
	if v, ok := th["pipe_cap"]; ok {
		cfg.Test.PipeCap = int(num(v))
	}

	if v, ok := th["role_nonce"]; ok {
		cfg.Local.RoleNonce = num(v)
	}
	// Traces script every exchange: no policy of this end starts one.
	cfg.EpochPeriod, cfg.EpochJoins, cfg.NoEpochAfterFirstPipe, cfg.NoEpochAfterResume = -1, -1, true, true
	if v, ok := th["epoch_locator_prefix"]; ok {
		cfg.Test.EpochLocatorPrefix = hexb(v)
	}
	if v, ok := th["session_nonce"]; ok {
		copy(cfg.Local.SessionNonce[:], hexb(v))
	}
	if v, ok := th["lane_key"]; ok && cfg.Local.Has&wire.HasLanes != 0 {
		copy(cfg.Local.LaneKey[:], hexb(v))
	}
	if h.LocalRole == "responder" {
		cfg.Role, cfg.TransportRole = core.RoleResponder, core.RoleResponder
	} else {
		cfg.Role, cfg.TransportRole = core.RoleInitiator, core.RoleInitiator
	}
	if m, ok := th["datagram"].(map[string]any); ok {
		if n := getU(m, "window"); n != 0 {
			cfg.DgramWindow = int(n)
		}
		cfg.Test.DatagramSequence = getU(m, "next_sequence")
		if n, ok := m["hold_packets"]; ok {
			count := int(num(n))
			cfg.Test.DatagramHoldCount = &count
		}
		if n, ok := m["hold_ms"]; ok {
			cfg.Test.DatagramHoldTime = ms(n)
		}
		if n := getU(m, "copies"); n > 1 {
			cfg.DatagramOptions.Copy, cfg.DatagramOptions.Copies = core.DatagramDuplicate, int(n)
		}
		if n, ok := m["ttl_ms"]; ok {
			cfg.DatagramOptions.DeadlineMode, cfg.DatagramOptions.TTL = core.DatagramDeadlineAfter, ms(n)
		}
	}
	var modes map[string]bool
	for k, v := range cf {
		switch k {
		case "keep_alive_period":
			cfg.KeepAlive = ms(v)
		case "handshake_timeout":
			cfg.HandshakeTimeout = ms(v)
		case "max_incoming_uni_streams":
			cfg.StagedUni = v == nil
		case "role":
			cfg.Role = map[string]core.Role{"auto": core.RoleAuto, "initiator": core.RoleInitiator,
				"responder": core.RoleResponder}[v.(string)]
		case "max_pipes":
			cfg.SessionPolicy.Limits.SteadyAttachments = int(num(v))
		case "resume_timeout":
			cfg.Resume = ms(v)
		case "probation":
			if v != nil {
				cfg.Probation = ms(v)
			}
		case "suspect_floor":
			if v != nil {
				cfg.SuspectFloor = ms(v)
			}
		case "dead_timeout":
			if v != nil {
				cfg.DeadTimeout = ms(v)
			}
		case "overflow_delay":
			if v != nil {
				cfg.OverflowDelay = ms(v)
			}
		case "standby_probe":
			if v != nil {
				cfg.StandbyProbe = ms(v)
			}
		case "probe_interval":
			if v != nil {
				cfg.ProbeInterval = ms(v)
			}
		case "probe_jitter":
			if v != nil {
				j, err := v.(json.Number).Float64()
				if err != nil {
					t.Fatalf("probe_jitter %v: %v", v, err)
				}
				cfg.ProbeJitter = j
			}
		case "redundancy":
			cfg.Redundancy = v.(string) == "urgent"
		case "scheduler":
			cfg.Policy = policyByName[v.(string)]
		case "pipe_auth":
			m := v.(map[string]any)
			if ps, ok := m["psk"]; ok {
				cfg.PSK = hexb(ps)
			}
		case "declared_end_to_end":
			cfg.Declared = v.(bool)
		case "record_modes":
			modes = map[string]bool{}
			for _, x := range v.([]any) {
				modes[x.(string)] = true
			}
		case "early_data":
			m := v.(map[string]any)
			cfg.EarlyPlainQMux, _ = m["plain_qmux"].(bool)
		}
	}
	r := &runner{t: t, h: h, streams: map[string]*core.Stream{}, pipes: map[uint64]*rpipe{}, evSeen: map[string]int{},
		carriers: map[string]*rcarrier{}, modes: modes}
	if v, ok := th["pending_cap"]; ok {
		r.pending.MaxTotal = int(num(v))
	}
	r.initial = cfg
	r.s = core.New(cfg, 0)
	r.enc.sent = func(pipe, lane uint64) uint64 {
		if p := r.pipes[pipe]; p != nil {
			return p.lane(lane).written
		}
		return 0
	}
	return r
}

func (r *runner) step(st map[string]any) error {
	op := st["op"].(string)
	r.stepNo = st["step"]
	switch op {
	case "note":
		return nil
	case "pipe_up":
		return r.pipeUp(st)
	case "pipe_down":
		return r.pipeDown(st)
	case "set_writable":
		p := r.pipes[num(st["pipe"])]
		p.writable = st["writable"].(bool)
		for ln := range p.lanes {
			r.s.SetWritable(p.id, ln, p.writable, r.now)
		}
		return nil
	case "carrier_handshake_done":
		return r.handshakeDone(st)
	case "carrier_handshake_failed":
		return r.handshakeFailed(st)
	case "peer_send":
		if r.holdEarly(st) {
			return nil
		}
		if getB(st, "carrier_early") {
			r.s.CarrierEarlyIn(st["early_context"] == "plain_qmux")
			defer r.s.CarrierHandshakeDone()
		}
		return r.peerSend(st)
	case "peer_datagram":
		r.s.ReceiveChannelDatagram(num(st["pipe"]), hexb(st["hex"]), r.now)
		return nil
	case "api":
		return r.api(st)
	case "advance":
		return r.advance(ms(st["ms"]))
	case "peer_join":
		return r.peerJoin(st)
	case "peer_epoch":
		return r.peerEpoch(st)
	case "peer_join_finish":
		return r.peerJoinFinish(st)
	case "peer_confirm":
		return r.peerConfirm(st)
	}
	r.flush()
	switch op {
	case "expect_join_hello":
		return r.expectJoinHello(st)
	case "peer_join_reply":
		return r.peerJoinReply(st)
	case "expect_frames":
		return r.expectFrames(st)
	case "expect_no_frames":
		return r.expectNoFrames(st)
	case "expect_close":
		return r.expectClose(st)
	case "expect_open":
		if r.s.State() >= core.StateClosing {
			return fmt.Errorf("session is %v: %w", r.s.State(), r.s.Err())
		}
		return nil
	case "expect_state":
		return r.expectState(st)
	case "expect_event":
		return r.expectEvent(st, true)
	case "expect_no_event":
		return r.expectEvent(st, false)
	case "expect_pipe_closed":
		return r.expectPipeClosed(st)
	case "expect_reject_carrier":
		c := r.carriers[st["carrier"].(string)]
		if c == nil || !c.rejected {
			return errors.New("carrier not rejected")
		}
		return nil
	}
	return fmt.Errorf("unknown op %s", op)
}

func (r *runner) pipeUp(st map[string]any) error {
	via, _ := st["via"].(string)
	conn, _ := st["conn"].(string)
	if via == "lane" {
		name := st["carrier"].(string)
		r.carriers[name] = &rcarrier{name: name, conn: conn, via: via}
		return nil
	}
	if via == "listener" {
		return r.listenerUp(st)
	}
	if via != "" && via != "bootstrap" {
		return fmt.Errorf("pipe_up via %s", via)
	}
	id := num(st["pipe"])
	p := &rpipe{id: id, lanes: map[uint64]*rlane{}, writable: true, channel: getB(st, "channel")}
	if f, _ := st["framing"].(string); f == "records" {
		p.framing = core.FramingRecords
	}
	dir := st["dir"].(string)
	p.in, p.out = dir != "out", dir != "in"
	r.pipes[id] = p
	ci := core.CarrierInfo{LowWater: true, Framing: p.framing, MinRTT: true, Lanes: conn != "", Channel: p.channel}
	if raw, ok := st["remembered_plain"].(map[string]any); ok {
		cfg := r.initial
		cfg.Local = *r.s.LocalParams()
		remembered := paramsFromMap(raw)
		cfg.EarlyCarrier, cfg.EarlyPlainQMux, cfg.EarlyRemembered = true, true, &remembered
		r.initial = cfg
		r.s = core.New(cfg, r.now)
	}
	if st["handshake"] == "seal" {
		// The first pipe runs over the secure carrier, which supplies the
		// join secret (secure-carrier/SPEC.md Section 5).
		cfg := r.initial
		cfg.Local = *r.s.LocalParams()
		cfg.SecureFirstPipe = true
		r.initial = cfg
		r.s = core.New(cfg, r.now)
	}
	local := r.s.LocalParams()
	padding := local.Has & wire.HasCarrierDatagramPadding
	r.s.AttachBootstrap(ci, ci, nil)
	if local.Has&wire.HasCarrierDatagrams != 0 {
		local.Has = local.Has&^wire.HasCarrierDatagramPadding | padding
	}
	if conn != "" {
		r.s.SetCarrierConn(id, conn)
	}
	r.drainEvents()
	if _, ok := st["handshake"]; ok {
		// The local endpoint writes before completion: a responder its
		// parameters with its first handshake flight (SPEC.md Section 6.1
		// rule 4), an initiator what it sends as carrier early data.
		p.hsPending = true
		r.flush()
	}
	return nil
}

// holdEarly holds a peer_send on a carrier whose handshake is pending: the
// adapter delivers nothing of it before completion.
func (r *runner) holdEarly(st map[string]any) bool {
	if cn, ok := st["carrier"].(string); ok {
		if c := r.carriers[cn]; c != nil && c.up != nil {
			c.held = append(c.held, st)
			return true
		}
		return false
	}
	if p := r.pipes[num(st["pipe"])]; p != nil && p.hsPending {
		p.held = append(p.held, st)
		return true
	}
	return false
}

// handshakeDone completes a pending carrier handshake: the held bytes are
// delivered in order. With early_data "rejected" what the local endpoint
// wrote before is discarded, as the carrier does.
func (r *runner) handshakeDone(st map[string]any) error {
	if cn, ok := st["carrier"].(string); ok {
		c := r.carriers[cn]
		if c == nil || c.up == nil {
			return fmt.Errorf("carrier %s has no pending handshake", cn)
		}
		up, held := c.up, c.held
		delete(up, "handshake")
		r.pending.Leave(c.slot) // listenerUp takes the carrier's slot again
		if err := r.listenerUp(up); err != nil {
			return err
		}
		for _, h := range held {
			if err := r.peerSend(h); err != nil {
				return err
			}
		}
		return nil
	}
	p := r.pipes[num(st["pipe"])]
	if p == nil || !p.hsPending {
		return fmt.Errorf("pipe %v has no pending handshake", st["pipe"])
	}
	p.hsPending = false
	if st["early_data"] == "rejected" {
		for _, l := range p.lanes {
			l.frames, l.first, l.recIdx, l.recs, l.written = nil, nil, nil, 0, 0
		}
		r.s.EarlyDiscarded()
		r.drainEvents()
	}
	held := p.held
	p.held = nil
	for _, h := range held {
		if err := r.peerSend(h); err != nil {
			return err
		}
	}
	return nil
}

// handshakeFailed fails a pending carrier handshake: its held bytes are
// dropped with it. On the bootstrap the session ends with HANDSHAKE_FAILED;
// a listener carrier is closed alone.
func (r *runner) handshakeFailed(st map[string]any) error {
	if cn, ok := st["carrier"].(string); ok {
		c := r.carriers[cn]
		if c == nil || c.up == nil {
			return fmt.Errorf("carrier %s has no pending handshake", cn)
		}
		c.up, c.held = nil, nil
		r.closeCarrier(c, "reject")
		return nil
	}
	p := r.pipes[num(st["pipe"])]
	if p == nil || !p.hsPending {
		return fmt.Errorf("pipe %v has no pending handshake", st["pipe"])
	}
	p.hsPending, p.held = false, nil
	r.s.CarrierHandshakeFailed(r.now, nil)
	r.drainEvents()
	return nil
}

func (r *runner) pipeDown(st map[string]any) error {
	if cn, ok := st["carrier"].(string); ok {
		c := r.carriers[cn]
		if c == nil || !c.attached {
			return nil
		}
		r.s.PipeEnded(c.pipe, c.lane, st["how"].(string) == "eof", len(c.buf) > 0, nil, nil, r.now)
		r.drainEvents()
		return nil
	}
	id := num(st["pipe"])
	lane := getU(st, "lane")
	dir := st["dir"].(string)
	how := st["how"].(string)
	if dir == "in" || dir == "bidi" {
		l := r.pipes[id].lane(lane)
		partial := len(l.in) > 0
		r.s.PipeEnded(id, lane, how == "eof", partial, nil, nil, r.now)
	}
	if dir == "out" || dir == "bidi" {
		r.s.PipeWriteFailed(id, lane, errors.New("carrier failed"), nil, r.now)
	}
	r.drainEvents()
	return nil
}

func (r *runner) peerSend(st map[string]any) error {
	if cn, ok := st["carrier"].(string); ok {
		c := r.carriers[cn]
		if c != nil && c.via == "listener" {
			return r.listenerSend(c, st)
		}
		return r.carrierSend(c, st)
	}
	id := num(st["pipe"])
	p := r.pipes[id]
	if p == nil {
		return fmt.Errorf("no pipe %d", id)
	}
	if p.joining {
		return r.joinerRead(p, st)
	}
	if msgs, ok := st["messages"].([]any); ok || st["messages_hex"] != nil {
		var list [][]byte
		if ok {
			for _, m := range msgs {
				list = append(list, r.enc.encodeBody(m))
			}
		} else {
			for _, m := range st["messages_hex"].([]any) {
				list = append(list, hexb(m))
			}
		}
		for _, m := range list {
			receiveMessageTest(r.s, id, 0, m, r.now)
		}
		r.drainEvents()
		return nil
	}
	defer r.retryHeld()
	var data []byte
	if hx, ok := st["hex"].(string); ok {
		data = hexb(hx)
	} else {
		data = r.enc.encodeRecords(st["records"].([]any))
	}
	chunks := []int{len(data)}
	if c, ok := st["chunks"].([]any); ok {
		chunks = nil
		for _, x := range c {
			chunks = append(chunks, int(num(x)))
		}
	}
	l := p.lane(0)
	for _, c := range chunks {
		if c > len(data) {
			c = len(data)
		}
		l.in = append(l.in, data[:c]...)
		data = data[c:]

		n := receiveTest(r.s, id, 0, l.in, r.now)
		l.in = append([]byte(nil), l.in[n:]...)
		r.drainEvents()
	}
	if len(data) > 0 {
		l.in = append(l.in, data...)

		n := receiveTest(r.s, id, 0, l.in, r.now)
		l.in = append([]byte(nil), l.in[n:]...)
		r.drainEvents()
	}
	return nil
}

func (r *runner) advance(d core.Duration) error {
	target := r.now.Add(d)
	for {
		r.flush()
		nt := r.s.NextTimeout()
		if nt > target {
			break
		}
		if nt > r.now {
			r.now = nt
		}
		r.s.HandleTimeout(r.now)
		r.drainEvents()
		if r.s.NextTimeout() <= r.now {
			// A timer that does not move would loop; let one flush happen.
			r.flush()
			if r.s.NextTimeout() <= r.now {
				return fmt.Errorf("deadline did not advance after flush at %v", r.now)
			}
		}
	}
	r.now = target
	r.s.HandleTimeout(r.now)
	r.drainEvents()
	r.handshakeDeadlines()
	for _, c := range r.carriers {
		if c.slot != nil && !c.rejected && r.now >= c.deadline {
			r.pending.Leave(c.slot)
			c.slot = nil
			c.rejected = true
		}
	}
	return nil
}

func (r *runner) drainEvents() {
	for {
		e, ok := r.s.PollEvent()
		if !ok {
			break
		}
		r.events = append(r.events, e)
	}
	r.s.TakeWakes(nil)
	for _, a := range r.s.TakeActions(nil) {
		p := r.pipes[a.Pipe]
		if p == nil {
			continue
		}
		switch a.Kind {
		case core.ActShutdown:
			if l := p.lane(a.Lane); l.closed == "" {
				l.closed = "graceful"
			}
		case core.ActAbort:
			for _, l := range p.lanes {
				if l.closed == "" {
					l.closed = "abort"
				}
			}
			if len(p.lanes) == 0 {
				p.lane(0).closed = "abort"
			}
		case core.ActOpenLane:
			r.s.LaneOpened(a.Pipe, core.CarrierInfo{LowWater: true, MinRTT: true, Lanes: true}, nil)
		case core.ActResetLane:
			if l := p.lane(a.Lane); l.closed == "" {
				l.closed = "abort"
			}
		case core.ActClose:
			for _, l := range p.lanes {
				if l.closed == "" {
					l.closed = "graceful"
				}
			}
		}
	}
}

// flush polls every writable outbound lane until nothing comes out.
func (r *runner) flush() {
	r.writeHellos()
	for range 64 {
		var lanes []uint64
		matched := false
		ids := make([]uint64, 0, len(r.pipes))
		for id := range r.pipes {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			p := r.pipes[id]
			if !p.out || !p.writable {
				continue
			}
			if p.channel {
				out, _ := r.s.PollChannel(id, core.ChannelUse{Limit: 1200, Room: 1200}, nil, r.now)
				for _, d := range out {
					var f wire.Frame
					if err := wire.DecodeChannelFrame(d.Frame, &f, false); err != nil {
						r.t.Fatal(err)
					}
					l := p.lane(0)
					obj := frameObj(&f)
					obj["channel"] = true
					l.frames = append(l.frames, obj)
				}
				r.s.ChannelDone(out, r.now)
				matched = matched || len(out) > 0
			}
			lanes = r.s.OutLanes(id, lanes[:0])
			for _, ln := range lanes {
				for r.s.PollTransmit(id, ln, &r.b, core.DefaultBatch, r.now) {
					matched = true
					l := p.lane(ln)
					if l.closed != "" {
						r.t.Errorf("pipe %d lane %d: a batch after the lane was closed (%s)", id, ln, l.closed)
					}
					shut := r.b.Shutdown
					r.capture(p, ln)
					if shut && l.closed == "" {
						l.closed = "graceful"
					}
					r.s.WriteDone(&r.b, r.b.Len(), nil, r.now)
					r.drainEvents()
				}
			}
		}
		r.drainEvents()
		if !matched {
			return
		}
	}
	r.t.Fatalf("flush does not converge")
}

func (r *runner) capture(p *rpipe, lane uint64) {
	l := p.lane(lane)
	var recs [][]byte
	if p.framing == core.FramingRecords {
		recs = r.b.Messages()
		for _, m := range recs {
			l.written += uint64(varint.SizeVarint(uint64(len(m))) + len(m))
		}
	} else {
		data := r.b.Flat()
		l.written += uint64(len(data))
		for len(data) > 0 {
			size, n := varint.ConsumeVarint(data)
			if n == 0 || uint64(len(data)-n) < size {
				r.t.Fatalf("local endpoint wrote a partial record")
			}
			recs = append(recs, data[n:n+int(size)])
			data = data[n+int(size):]
		}
	}
	for _, rec := range recs {
		l.recs++
		var f wire.Frame
		for len(rec) > 0 {
			n, err := wire.DecodeFrameWith(wire.Parts{Head: rec}, &f, wire.Syntax{AckTime: r.s.Features().AckTime})
			if err != nil {
				r.t.Fatalf("local endpoint wrote an undecodable frame: %v", err)
			}
			o := frameObj(&f)
			if os.Getenv("ZTRACE") != "" {
				show := o
				if d, ok := o["data"].(string); ok && len(d) > 40 {
					show = maps.Clone(o)
					show["data"] = fmt.Sprintf("<%d bytes>", len(d)/2)
				}
				j, err := json.Marshal(show)
				if err != nil {
					r.t.Fatal(err)
				}
				if len(j) > 200 {
					j = j[:200]
				}
				r.t.Logf("step %v pipe %d lane %d t=%d: %s", r.stepNo, p.id, lane, r.now/1e6, j)
			}
			if f.Kind == wire.KindClose {
				r.closesSent = append(r.closesSent, o)
			}
			if f.Kind == wire.KindSessionEpoch {
				r.localEpoch(&f, o)
			}
			l.frames = append(l.frames, o)
			l.recIdx = append(l.recIdx, l.recs)
			if len(l.first) < 64 {
				l.first = append(l.first, o)
			}
			rec = rec[n:]
		}
	}
}

func (r *runner) lanesFor(st map[string]any) []*rlane {
	lane := getU(st, "lane")
	if s, ok := st["pipe"].(string); ok && s == "*" {
		var out []*rlane
		ids := make([]uint64, 0, len(r.pipes))
		for id := range r.pipes {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		for _, id := range ids {
			for _, l := range r.pipes[id].lanes {
				out = append(out, l)
			}
		}
		return out
	}
	p := r.pipes[num(st["pipe"])]
	if p == nil {
		return nil
	}
	return []*rlane{p.lane(lane)}
}

func dumpFrames(fs []map[string]any) string {
	var b strings.Builder
	for _, f := range fs {
		j, err := json.Marshal(f)
		if err != nil {
			j = []byte(err.Error())
		}
		b.Write(j)
		b.WriteByte('\n')
	}
	return b.String()
}

func (r *runner) expectFrames(st map[string]any) error {
	lanes := r.lanesFor(st)
	var frames []map[string]any
	var recIdx []int
	for _, l := range lanes {
		frames = append(frames, l.frames...)
		recIdx = append(recIdx, l.recIdx...)
	}
	mode := st["match"].(string)
	if mode == "first" {
		frames = nil
		for _, l := range lanes {
			frames = append(frames, l.first...)
		}
	}
	framePats := st["frames"].([]any)
	pats := make([]map[string]any, 0, len(framePats))
	for _, p := range framePats {
		pats = append(pats, p.(map[string]any))
	}
	err := matchFrames(mode, pats, nonPadding(frames, pats))
	if err == nil && getB(st, "one_credit_per_record") {
		err = oneCreditPerRecord(frames, recIdx)
	}
	for _, l := range lanes {
		l.frames, l.recIdx = nil, nil
	}
	if err != nil {
		return fmt.Errorf("%w\nframes:\n%s", err, dumpFrames(frames))
	}
	return nil
}

func oneCreditPerRecord(frames []map[string]any, recIdx []int) error {
	seen := map[string]bool{}
	last := -1
	for i, f := range frames {
		if recIdx[i] != last {
			seen = map[string]bool{}
			last = recIdx[i]
		}
		var k string
		switch f["type"] {
		case "MAX_DATA":
			k = "md"
		case "MAX_STREAM_DATA":
			k = fmt.Sprint("msd", f["id"])
		case "MAX_STREAMS":
			k = fmt.Sprint("ms", f["bidi"])
		default:
			continue
		}
		if seen[k] {
			return errors.New("two credit frames of one scope in a record")
		}
		seen[k] = true
	}
	return nil
}

func nonPadding(fs, pats []map[string]any) []map[string]any {
	for _, p := range pats {
		if p["type"] == "PADDING" {
			return fs
		}
	}
	out := fs[:0:0]
	for _, f := range fs {
		if f["type"] != "PADDING" {
			out = append(out, f)
		}
	}
	return out
}

func matchFrames(mode string, pats, frames []map[string]any) error {
	switch mode {
	case "exact", "first":
		i := 0
		for pi, p := range pats {
			if p["type"] == "STREAM_DATA" {
				j, ok := matchStreamData(p, frames, i, mode == "exact" || mode == "first")
				if !ok {
					return fmt.Errorf("pattern %d (STREAM_DATA) does not match", pi)
				}
				i = j
				continue
			}
			if i >= len(frames) {
				return fmt.Errorf("pattern %d: no frame left", pi)
			}
			if !matchFrame(p, frames[i]) {
				return fmt.Errorf("pattern %d does not match frame %d", pi, i)
			}
			i++
		}
		if mode == "exact" && i != len(frames) {
			return fmt.Errorf("%d extra frames", len(frames)-i)
		}
		return nil
	case "contains":
		i := 0
		for pi, p := range pats {
			if p["type"] == "STREAM_DATA" {
				j, ok := matchStreamData(p, frames, i, false)
				if !ok {
					return fmt.Errorf("pattern %d (STREAM_DATA) not found", pi)
				}
				i = j
				continue
			}
			for i < len(frames) && !matchFrame(p, frames[i]) {
				i++
			}
			if i >= len(frames) {
				return fmt.Errorf("pattern %d not found", pi)
			}
			i++
		}
		return nil
	case "unordered":
		for pi, p := range pats {
			if p["type"] == "STREAM_DATA" {
				if _, ok := matchStreamData(p, frames, 0, false); !ok {
					return fmt.Errorf("pattern %d (STREAM_DATA) not found", pi)
				}
				continue
			}
			c := 0
			for _, f := range frames {
				if matchFrame(p, f) {
					c++
				}
			}
			if cnt, ok := p["count"]; ok {
				if m, ok := cnt.(map[string]any); ok {
					if mn, ok := m["min"]; ok && uint64(c) < num(mn) {
						return fmt.Errorf("pattern %d: %d matches", pi, c)
					}
					if mx, ok := m["max"]; ok && uint64(c) > num(mx) {
						return fmt.Errorf("pattern %d: %d matches", pi, c)
					}
				} else if uint64(c) != num(cnt) {
					return fmt.Errorf("pattern %d: %d matches, want %v", pi, c, cnt)
				}
			} else if c == 0 {
				return fmt.Errorf("pattern %d not found", pi)
			}
		}
		return nil
	}
	return fmt.Errorf("unknown match %s", mode)
}

// matchStreamData matches the STREAM_DATA pseudo-frame starting the search
// at index from. strict: the STREAM frames must be consecutive at from.
// It returns the index after the last STREAM frame covering the range.
func matchStreamData(p map[string]any, frames []map[string]any, from int, strict bool) (int, bool) {
	id := num(p["id"])
	off := getU(p, "off")
	var want []byte
	wantLen := -1
	switch d := p["data"].(type) {
	case string:
		want = hexb(d)
		wantLen = len(want)
	case map[string]any:
		wantLen = int(num(d["len"]))
	}
	end := off + uint64(wantLen)
	got := make([]byte, wantLen)
	have := make([]bool, wantLen)
	finSeen := false
	last := -1
	i := from
	for ; i < len(frames); i++ {
		f := frames[i]
		if f["type"] != "STREAM" || f["id"].(uint64) != id {
			if strict {
				if last >= 0 {
					break
				}
				return 0, false
			}
			continue
		}
		fo := f["off"].(uint64)
		fd, _ := hex.DecodeString(f["data"].(string))
		fe := fo + uint64(len(fd))
		if fo < off || fe > end {
			if last >= 0 && strict {
				break
			}
			if fe <= off || fo >= end {
				continue
			}
			return 0, false
		}
		copy(got[fo-off:], fd)
		for k := fo; k < fe; k++ {
			have[k-off] = true
		}
		if f["fin"].(bool) {
			finSeen = fe == end
		}
		last = i
		complete := true
		for _, h := range have {
			if !h {
				complete = false
				break
			}
		}
		if complete && (p["fin"] == nil || p["fin"].(bool) == finSeen || !finSeen && p["fin"].(bool) && i+1 < len(frames)) {
			if want != nil && !bytes.Equal(got, want) {
				return 0, false
			}
			if fin, ok := p["fin"].(bool); ok && fin != finSeen {
				// A FIN-only frame may follow.
				if fin && i+1 < len(frames) {
					n := frames[i+1]
					if n["type"] == "STREAM" && n["id"].(uint64) == id && n["fin"].(bool) &&
						n["off"].(uint64) == end && n["data"].(string) == "" {
						return i + 2, true
					}
				}
				continue
			}
			return i + 1, true
		}
	}
	if wantLen == 0 && last < 0 {
		return from, false
	}
	return 0, false
}

func (r *runner) expectNoFrames(st map[string]any) error {
	lanes := r.lanesFor(st)
	var types []string
	if ts, ok := st["types"].([]any); ok {
		for _, x := range ts {
			types = append(types, x.(string))
		}
	}
	for _, l := range lanes {
		for _, f := range l.frames {
			if f["type"] == "PADDING" {
				continue
			}
			if len(types) == 0 {
				return fmt.Errorf("unexpected frames:\n%s", dumpFrames(l.frames))
			}
			for _, t := range types {
				if f["type"] == t {
					return fmt.Errorf("unexpected %s:\n%s", t, dumpFrames(l.frames))
				}
			}
		}
		l.frames, l.recIdx = nil, nil
	}
	return nil
}

func errorObj(e *core.SessionError) map[string]any {
	o := map[string]any{"remote": e.Remote}
	switch e.Kind {
	case core.CloseApplication:
		o["space"], o["code"] = "application", e.Code
	case core.CloseTransport:
		o["space"], o["code"] = "transport", wire.TransportErrorName(e.Code)
	case core.CloseIdle:
		o["space"], o["code"] = "local", "IDLE_TIMEOUT"
	case core.CloseHandshakeTimeout:
		o["space"], o["code"] = "local", "HANDSHAKE_TIMEOUT"
	case core.CloseHandshakeFailed:
		o["space"], o["code"] = "local", "HANDSHAKE_FAILED"
	case core.ClosePipesLost:
		o["space"], o["code"] = "local", "PIPES_LOST"
	case core.CloseResumeTimeout:
		o["space"], o["code"] = "transport", "ZMUX_RESUME_TIMEOUT"
	}
	return o
}

func matchObj(pat, got map[string]any) bool {
	for k, v := range pat {
		g, ok := got[k]
		if !ok {
			return false
		}
		if pm, ok := v.(map[string]any); ok {
			gm, ok := g.(map[string]any)
			if !ok || !matchObj(pm, gm) {
				return false
			}
			continue
		}
		if pa, ok := v.([]any); ok {
			ga, ok := g.([]any)
			if !ok || len(ga) != len(pa) {
				return false
			}
			for i := range pa {
				pm, _ := pa[i].(map[string]any)
				gm, _ := ga[i].(map[string]any)
				if pm != nil {
					if gm == nil || !matchObj(pm, gm) {
						return false
					}
				} else if !matchValue(pa[i], ga[i]) {
					return false
				}
			}
			continue
		}
		if !matchValue(v, g) {
			return false
		}
	}
	return true
}

func (r *runner) expectClose(st map[string]any) error {
	e := r.s.Err()
	if e == nil {
		return fmt.Errorf("session not closed (state %v)", r.s.State())
	}
	r.closeCovered = true
	pat := st["error"].(map[string]any)
	got := errorObj(e)
	if !matchObj(pat, got) {
		return fmt.Errorf("close error %v (%w), want %v", got, e, pat)
	}
	if w, ok := st["wire"].(bool); ok {
		code := pat["code"]
		found := false
		for _, c := range r.closesSent {
			if cs, ok := code.(string); ok {
				if wc, ok2 := wire.TransportErrorCode(cs); ok2 && c["code"].(uint64) == wc && !c["app"].(bool) {
					found = true
				}
			} else if c["code"].(uint64) == num(code) {
				found = true
			}
		}
		if w != found {
			return fmt.Errorf("CONNECTION_CLOSE on the wire: %v, want %v (sent %v)", found, w, r.closesSent)
		}
	}
	return nil
}

func (r *runner) expectState(st map[string]any) error {
	if s, ok := st["session"].(string); ok {
		if got := r.s.State().String(); got != s {
			return fmt.Errorf("session state %s, want %s", got, s)
		}
	}
	if pv, ok := st["pipe"]; ok {
		out, in, ok := r.s.PipeState(num(pv))
		if !ok {
			out, in = core.OutRetired, core.InRetired
		}
		got := out.String()
		if st["dir"] == "in" {
			got = in.String()
		}
		want := st["state"]
		if m, ok := want.(map[string]any); ok {
			for _, x := range m["oneof"].([]any) {
				if x.(string) == got {
					return nil
				}
			}
			return fmt.Errorf("pipe %v %v state %s, want %v", pv, st["dir"], got, want)
		}
		if got != want.(string) {
			return fmt.Errorf("pipe %v %v state %s, want %v", pv, st["dir"], got, want)
		}
	}
	return nil
}

var featureNames = []string{"role", "goaway", "preamble", "priority", "multipath", "pipe_ack", "ack_time", "resume", "peer_quality"}

func eventObj(e core.Event) (string, map[string]any) {
	switch e.Kind {
	case core.EvEstablished:
		f := e.Features
		on := []bool{f.Role, f.GoAway, f.Preamble, f.Priority, f.Multipath, f.PipeAck, f.AckTime, f.Resume, f.PeerQuality}
		var fs []any
		for i, n := range featureNames {
			if on[i] {
				fs = append(fs, n)
			}
		}
		role := "initiator"
		if e.Role == core.RoleResponder {
			role = "responder"
		}
		return "established", map[string]any{"role": role, "features": fs}
	case core.EvClosed:
		return "closed", map[string]any{}
	case core.EvGoAwayReceived:
		return "goaway_received", map[string]any{"max_bidi": e.MaxBidi, "max_uni": e.MaxUni, "code": e.Code}
	case core.EvDatagramDropped:
		return "datagram_dropped", map[string]any{"count": e.Count}
	case core.EvSuspended:
		return "suspended", map[string]any{}
	case core.EvResumed:
		return "resumed", map[string]any{}
	case core.EvPipeState:
		state := e.OutState.String()
		if e.Dir == core.DirIn {
			state = e.InState.String()
		}
		return "pipe_state", map[string]any{"pipe": e.Pipe, "state": state}
	case core.EvJoinAuthFailed:
		return "join_auth_failed", map[string]any{"reason": e.Reason.String()}
	case core.EvTierSaturation, core.EvPipePriority, core.EvPipeQuality,
		core.EvCapacityBelow, core.EvCapacityRestored, core.EvJoinKeys, core.EvPipeAttached,
		core.EvEpochCommitted, core.EvEpochDeleted, core.EvLocatorAdded, core.EvLocatorRemoved, core.EvDatagramPath,
		core.EvStreamPlaced, core.EvStreamGapStarted, core.EvStreamGapFilled, core.EvPipePathQuality, core.EvPipeHealth, core.EvShaping, core.EvPipeHold, core.EvPipeHoldSettled, core.EvPipeEnd:
		// Not in the trace vocabulary.
	}
	return "other", nil
}

func (r *runner) expectEvent(st map[string]any, want bool) error {
	name := st["event"].(string)
	start := r.evSeen[name]
	for i := start; i < len(r.events); i++ {
		n, o := eventObj(r.events[i])
		if n != name {
			continue
		}
		if !want {
			return fmt.Errorf("event %s reported", name)
		}
		pat, _ := st["fields"].(map[string]any)
		if pat != nil && !matchEventFields(pat, o) {
			continue
		}
		r.evSeen[name] = i + 1
		return nil
	}
	if want {
		return fmt.Errorf("event %s not reported", name)
	}
	r.evSeen[name] = len(r.events)
	return nil
}

func matchEventFields(pat, got map[string]any) bool {
	for k, v := range pat {
		if k == "features" {
			ps, _ := v.([]any)
			gs, _ := got[k].([]any)
			if len(ps) != len(gs) {
				return false
			}
			for _, p := range ps {
				found := false
				for _, g := range gs {
					if p == g {
						found = true
					}
				}
				if !found {
					return false
				}
			}
			continue
		}
		if !matchValue(v, got[k]) {
			return false
		}
	}
	return true
}

func (r *runner) expectPipeClosed(st map[string]any) error {
	how := st["how"].(string)
	p := r.pipes[num(st["pipe"])]
	if p == nil {
		// A join carrier closed before its pipe was attached (an evicted
		// Unconfirmed carrier): after the listener accepted its join, the
		// pipe ID names the carrier (TRACES.md 5.1).
		for _, c := range r.carriers {
			if c.pipe == num(st["pipe"]) && c.outcome == "accept" && !c.attached {
				if !c.rejected {
					return errors.New("join carrier still open")
				}
				if how != "any" {
					return fmt.Errorf("join carrier closed before attachment, want %s", how)
				}
				return nil
			}
		}
		return fmt.Errorf("no pipe %v", st["pipe"])
	}
	lanes := p.lanes
	if ln, ok := st["lane"]; ok {
		lanes = map[uint64]*rlane{num(ln): p.lane(num(ln))}
	}
	for _, l := range lanes {
		if l.closed == "" || how != "any" && l.closed != how {
			return fmt.Errorf("pipe closed %q, want %s", l.closed, how)
		}
	}
	return nil
}

// carrierSend delivers bytes on an inbound lane carrier: the first record
// is routed by its PIPE_LANE, the rest is the lane's.
func (r *runner) carrierSend(c *rcarrier, st map[string]any) error {
	if c == nil {
		return errors.New("unknown carrier")
	}
	var data []byte
	if hx, ok := st["hex"].(string); ok {
		data = hexb(hx)
	} else {
		data = r.enc.encodeRecords(st["records"].([]any))
	}
	c.buf = append(c.buf, data...)
	if c.rejected {
		c.buf = nil
		return nil
	}
	if !c.attached {
		size, n := varint.ConsumeVarint(c.buf)
		if n == 0 || uint64(len(c.buf)-n) < size {
			return nil
		}
		var f wire.Frame
		if _, err := wire.DecodeFrame(c.buf[n:n+int(size)], &f); err != nil || f.Kind != wire.KindPipeLane ||
			!r.s.LaneKeyMatches(f.LaneKey) {
			c.rejected = true
			c.buf = nil
			return nil //nolint:nilerr // a malformed carrier is the scenario's reject, not a step failure
		}
		if !r.s.AcceptLane(c.conn, f.PipeID, f.Lane, core.CarrierInfo{LowWater: true, MinRTT: true, Lanes: true}) {
			c.rejected = r.s.State() < core.StateClosing
			c.buf = nil
			r.drainEvents()
			return nil
		}
		c.attached, c.pipe, c.lane = true, f.PipeID, f.Lane
	}

	n := receiveTest(r.s, c.pipe, c.lane, c.buf, r.now)
	c.buf = append([]byte(nil), c.buf[n:]...)
	r.drainEvents()
	return nil
}

func receiveTest(s *core.Session, pipe, lane uint64, data []byte, now core.Time) int {
	buf := core.NewBuf(data)
	defer buf.Unref()
	return s.Receive(pipe, lane, core.Input{First: buf.Span(0, len(data))}, now)
}

func receiveMessageTest(s *core.Session, pipe, lane uint64, data []byte, now core.Time) {
	buf := core.NewBuf(data)
	defer buf.Unref()
	s.ReceiveMessage(pipe, lane, buf.Span(0, len(data)), now)
}
