package zmux

import (
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go/internal/core"
)

// The public names mirror the engine's values; a renumbering on either side
// must show up here.
func TestPublicNamesMirrorTheEngine(t *testing.T) {
	if !errors.Is(ErrDatagramEvidence, core.ErrDatagramEvidence) || !errors.Is(ErrDatagramStaleSource, core.ErrDatagramStaleSource) ||
		errors.Is(ErrDatagramEvidence, ErrDatagramStaleSource) {
		t.Fatal("datagram outcome sentinels")
	}
	limits := []SendLimit{sendLimitOf(core.LoadUnknown), sendLimitOf(core.LoadApplicationLimited),
		sendLimitOf(core.LoadCreditLimited), sendLimitOf(core.LoadLocallyLimited), sendLimitOf(core.LoadBacklogged)}
	lanes := map[LaneState]core.LaneState{LaneOpening: core.LaneOpening, LaneOpen: core.LaneOpen, LaneClosing: core.LaneClosing}
	for public, engine := range lanes {
		if public != LaneState(engine) {
			t.Fatalf("lane state %v is %d in the engine", public, engine)
		}
	}
	sources := map[RTTSource]core.RTTSource{RTTFromNone: core.RTTFromNone, RTTFromAcks: core.RTTFromAcks, RTTFromPings: core.RTTFromPings}
	for public, engine := range sources {
		if public != RTTSource(engine) {
			t.Fatalf("round-trip source %v is %d in the engine", public, engine)
		}
	}
	states := []PipeHealthState{PipeHealthAbsent, PipeHealthJoining, PipeHealthUnknown, PipeHealthUsable,
		PipeHealthUnavailable, PipeHealthDraining, PipeHealthEnded}
	reasons := []PipeHealthReason{PipeHealthAwaitAttachment, PipeHealthObserveJoin, PipeHealthIdle, PipeHealthProbation,
		PipeHealthRevalidate, PipeHealthAckStall, PipeHealthWriteStall, PipeHealthInboundSilence, PipeHealthCarrierError,
		PipeHealthJoinTimeout, PipeHealthProgress, PipeHealthPlannedDrain, PipeHealthSessionClosing, PipeHealthCanceled,
		PipeHealthTopologyExcluded}
	proofs := []PipeHealthProof{PipeHealthProofNone, PipeHealthProofProbe, PipeHealthProofRecord}
	if !errors.Is(ErrPipeNotHeld, core.ErrPipeNotHeld) || EventPipeHoldSettled.String() != "PipeHoldSettled" ||
		EventPipeHold.String() != "PipeHold" {
		t.Fatal("hold settling names")
	}
	distinct(t, "send limit", limits)
	distinct(t, "health state", states)
	distinct(t, "health reason", reasons)
	distinct(t, "health proof", proofs)
}

func distinct[T comparable](t *testing.T, what string, values []T) {
	t.Helper()
	seen := make(map[T]bool, len(values))
	for _, v := range values {
		if seen[v] {
			t.Fatalf("%s %v repeats", what, v)
		}
		seen[v] = true
	}
}

func TestDatagramPolicyOptions(t *testing.T) {
	at := time.Unix(100, 0)
	valid := []DatagramSendOptions{
		{Copy: DatagramSingle, Carrier: DatagramPreferNative, Deadline: Set(DatagramAfter(time.Second))},
		{Copy: DatagramDuplicate, Copies: 2, Carrier: DatagramRequireNative, Deadline: Set(DatagramAt(at))},
		{Copy: DatagramAdaptive, Deadline: Set(DatagramAfter(0))},
	}
	for i, o := range valid {
		if err := o.validate(); err != nil {
			t.Fatalf("options %d: %v", i, err)
		}
	}
	invalid := []DatagramSendOptions{
		{Copy: DatagramSingle, Copies: 1},
		{Deadline: Set(DatagramAfter(-time.Second))},
		{Deadline: Set(DatagramAt(time.Time{}))},
	}
	for i, o := range invalid {
		if err := o.validate(); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("invalid options %d: %v", i, err)
		}
	}
	if d := DatagramAt(at); d.mode != core.DatagramDeadlineAt || !d.at.Equal(at) {
		t.Fatalf("DatagramAt = %+v", d)
	}
}

func TestPrefixedBytePipeReplaysFromUsed(t *testing.T) {
	a, b := net.Pipe()
	defer func() { _ = a.Close(); _ = b.Close() }()
	p := PrefixedBytePipe(NetPipe(a), []byte("xxhello"), 2, io.EOF)
	got, err := io.ReadAll(p.R)
	if string(got) != "hello" || err != nil {
		t.Fatalf("read %q, %v", got, err)
	}
}

type endOnlyMessages struct{ io.Writer }

func (endOnlyMessages) Close() error { return nil }

func (endOnlyMessages) Read([]byte) (int, error) { return 0, io.EOF }
func (endOnlyMessages) ReadMessage(_ int) (ReceivedMessage, error) {
	return ReceivedMessage{}, io.ErrUnexpectedEOF
}

//goland:noinspection GoDfaErrorMayBeNotNil // ReceivedMessage is a value; the read returns it with its terminal status
func TestPrefixedMessagePipeReplaysAStandaloneEnd(t *testing.T) {
	src := endOnlyMessages{io.Discard}
	end := errors.New("replayed end")
	p := PrefixedMessagePipe(PipeIO{R: src, W: src}, ReceivedMessage{}, end)
	mr, ok := p.R.(MessageReader)
	if !ok {
		t.Fatal("not a message reader")
	}
	m, err := mr.ReadMessage(MaxRecordSize)
	if m.Present() || !errors.Is(err, end) {
		t.Fatalf("first read: present=%v, %v", m.Present(), err)
	}
}
