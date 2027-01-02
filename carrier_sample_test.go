package zmux

import (
	"runtime"
	"testing"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
)

func TestCarrierSampleMapping(t *testing.T) {
	for _, tc := range []struct {
		source CarrierSource
		unit   LossUnit
		known  bool
	}{
		{source: CarrierSourceLinuxTCPInfo, known: true, unit: LossUnitTCPSegments},
		{source: CarrierSourceDarwinTCPConnectionInfo, known: true, unit: LossUnitTCPPackets},
		{source: CarrierSourceQUICGo, known: true, unit: LossUnitQUICPackets},
		{source: CarrierSourceWindowsSIOTCPInfo},
		{source: CarrierSourceUnknown},
	} {
		t.Run(string(tc.source), func(t *testing.T) {
			w := &carrierTestWriter{source: tc.source, known: tc.known}
			defer runtime.KeepAlive(w)
			id := NewCarrierID()
			if got, ok := carrierSampleOf(id, carrierstats.Cached(w.CarrierSampler())); ok {
				t.Fatalf("before the first look: %+v", got)
			}
			primeCarrierSample(w)
			got, ok := carrierSampleOf(id, carrierstats.Cached(w.CarrierSampler()))
			if !ok || got.Source != tc.source || got.CarrierID != id || got.At.IsZero() {
				t.Fatalf("sample = %+v", got)
			}
			if counters, known := got.Counters.Get(); known != tc.known || counters != (CarrierCounters{Unit: tc.unit}) {
				t.Fatalf("counters = %+v", got.Counters)
			}
		})
	}
}

type carrierTestWriter struct {
	source CarrierSource
	known  bool
}

func (*carrierTestWriter) Write(p []byte) (int, error) { return len(p), nil }
func (*carrierTestWriter) Close() error                { return nil }
func (w *carrierTestWriter) CarrierSampler() *carrierstats.Sampler {
	return carrierstats.For(w, carrierstats.Source(w.source), func(w *carrierTestWriter) carrierstats.Readout {
		return carrierstats.Readout{Known: w.known}
	})
}

func TestPipeDiagnosticsTCPCarrier(t *testing.T) {
	a, b := tcpPair(t)
	client, server := pair(t, a, b, nil, nil)
	for _, c := range []*Conn{client, server} {
		got := carrierOf(c, 0)
		if got == nil || got.Source != CarrierSource(carrierstats.TCPSource) || got.Restarts != 0 {
			t.Fatalf("bootstrap sample = %+v", got)
		}
	}
}

func BenchmarkTCPPairQuery(b *testing.B) {
	a, c := tcpPair(b)
	b.Cleanup(func() { _ = a.Close(); _ = c.Close() })
	tcp := carrierstats.TCPConnOf(a)
	b.ReportAllocs()
	for b.Loop() {
		_ = carrierstats.ReadTCPPair(tcp)
	}
}
