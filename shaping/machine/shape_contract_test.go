package machine

import (
	"testing"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/shaping"
)

func TestOutboundMachineContract(t *testing.T) {
	c, err := ParseCandidate([]byte(`{
	  "include_control":true,
	  "machines":[{"start":0,"timers":1,"states":[
	    {"record":{"pad":7},"datagram":{"pad_to":17},"next":[{"on":"datagram_plan","to":1}]},
	    {"record":{"pad":11},"enter":[{"op":"inject","after":0,"len":9}],
	     "next":[{"on":"outbound","to":2}]},
	    {"enter":[{"op":"inject","after":0,"len":5}],
	     "next":[{"on":"injection_rejected","to":1}]}]}]
	}`), nil, SizeLimits{})
	if err != nil {
		t.Fatal(err)
	}
	p := c.Compile(Options{})
	sh := p.Policy().Factory(zmux.ShapedPipe{})
	if need := shaping.CapOutbound | shaping.CapIncludeControl | shaping.CapDatagramPlan; sh.Capabilities()&need != need {
		t.Fatalf("capabilities %#x", sh.Capabilities())
	}
	var r shaping.Effects
	sh.OnEvent(&shaping.Event{Kind: shaping.EventStart}, &r)
	var plan shaping.DatagramPlan
	sh.(shaping.DatagramPlanner).PlanDatagram(&shaping.DatagramView{}, &plan)
	// A datagram plan is an entry: its intent uses reliable placement.
	if plan.PadTo != 17 || plan.Effects.Injection.ID != 1 || plan.Effects.Injection.PadBytes != 9 {
		t.Fatalf("plan %+v", plan)
	}
	sh.OnEvent(&shaping.Event{Kind: shaping.EventOutbound, Data: true}, &r)
	if r.Injection.ID != 2 || r.Injection.PadBytes != 5 {
		t.Fatalf("outbound effects %+v", r)
	}
	r = shaping.Effects{}
	// Feedback without an adjudicated request does nothing.
	sh.OnEvent(&shaping.Event{Kind: shaping.EventInjectionRejected}, &r)
	if r.Set != 0 {
		t.Fatalf("unmatched feedback %+v", r)
	}
	sh.OnEvent(&shaping.Event{Kind: shaping.EventInjectionRejected, RequestID: 2}, &r)
	if r.Injection.ID != 3 || r.Injection.PadBytes != 9 {
		t.Fatalf("rejection effects %+v", r)
	}
}

func TestInvalidShapingAccounts(t *testing.T) {
	for _, raw := range []string{
		`{"wire":{"initial":1}}`,
		`{"wire":{"ceiling":0,"initial":1}}`,
		`{"profile":{"extra_bytes_ppm":1}}`,
		`{"profile":{"extra_bytes_ppm":0,"max_added_delay":-1}}`,
	} {
		if _, err := ParseLimits([]byte(raw)); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
	for _, raw := range []string{
		`{"machines":[{"start":0,"states":[{"next":[{"on":"record_in","to":0}]}]}]}`,
		`{"machines":[{"start":0,"states":[{"next":[{"on":"record_out","to":0}]}]}]}`,
	} {
		if _, err := ParseCandidate([]byte(raw), nil, SizeLimits{}); err == nil {
			t.Errorf("accepted %s", raw)
		}
	}
}
