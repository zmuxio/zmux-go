//go:build zmux_interop

package core

// Test hooks: entry points for tests outside this package that need state
// the protocol produces only over many round trips. Nothing else calls them.

// PublishDeliveryForTest publishes a delivery window of pipe id as the
// acknowledgement path does when the window closes, its Load as given. Only
// for tests: fixtures that script delivery intervals no real window spans.
func (s *Session) PublishDeliveryForTest(id uint64, observation MeasuredDelivery, expires Time) {
	if p := s.pipe(id); p != nil && p.out != nil && observation.Interval > 0 {
		s.publishDelivery(p, observation, expires, false)
	}
}

// MeasureRTTForTest sets the round trip of pipe id to rtt, as its first
// acknowledgement at now does, and publishes it with the given validity.
func (s *Session) MeasureRTTForTest(id uint64, rtt Duration, now, expires Time) {
	if p := s.pipe(id); p != nil {
		*p.rtt() = rttEst{}
		p.path().observeRTT(rtt, 0, now, false)
		s.RecordProtocolRTT(id, rtt, now, expires)
	}
}
