package zmuxtest

import (
	"testing"
	"time"
)

func TestProfilePresets(t *testing.T) {
	if p := NginxDefaults(); !p.BufferRequests || !p.BufferResponses || !p.HonorAccel || p.WebSocket || p.MaxBody != 1<<20 {
		t.Fatalf("NginxDefaults = %+v", p)
	}
	if p := BufferingCDN(time.Second); !p.BufferRequests || !p.BufferResponses || p.ResponseTimeout != time.Second || p.WebSocket {
		t.Fatalf("BufferingCDN = %+v", p)
	}
	if p := WebSocketFront(); !p.WebSocket || !p.WebSocketOnly || p.BufferRequests {
		t.Fatalf("WebSocketFront = %+v", p)
	}
}
