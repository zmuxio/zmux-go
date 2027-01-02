package core

// CarrierKeys identifies the physical connections of the two halves.
type CarrierKeys [2]any

func (s *Session) CanAcquireCarriers(keys CarrierKeys) bool {
	needed := 0
	for _, k := range keys {
		if k != nil && k != s.carrierKey && s.carriers[k] == 0 {
			needed++
		}
	}
	return needed <= s.CarrierLimit()-s.CarrierCount() || needed == 0
}

func (s *Session) AcquireCarriers(keys CarrierKeys) {
	// Keep the first physical carrier inline. Additional connections
	// (including a second half) share a reference count by identity.
	for _, k := range keys {
		if k == nil {
			continue
		}
		if k == s.carrierKey || s.carrierRefs == 0 && s.carriers[k] == 0 {
			s.carrierKey = k
			s.carrierRefs++
			continue
		}
		if s.carriers == nil {
			s.carriers = make(map[any]int)
		}
		s.carriers[k]++
	}
	s.NotifyCapacity()
}

func (s *Session) ReleaseCarriers(keys CarrierKeys) {
	for _, k := range keys {
		if k != nil {
			if k == s.carrierKey {
				s.carrierRefs--
				if s.carrierRefs == 0 {
					s.carrierKey = nil
				}
				continue
			}
			n := s.carriers[k]
			if n == 1 {
				delete(s.carriers, k)
				if len(s.carriers) == 0 {
					s.carriers = nil
				}
			} else {
				s.carriers[k] = n - 1
			}
		}
	}
	s.NotifyCapacity()
}

func (s *Session) CarrierCount() int {
	n := len(s.carriers)
	if s.carrierRefs > 0 {
		n++
	}
	return n
}

// TryReserveOpener reserves a slot for host execution. A cancelled attempt
// still occupies its slot until the opener returns.
func (s *Session) TryReserveOpener() bool {
	if s.openers >= s.policy.Limits.AttachmentLimit() {
		return false
	}
	s.openers++
	s.NotifyCapacity()
	return true
}

func (s *Session) ReleaseOpener() {
	s.openers--
	s.NotifyCapacity()
}

func (s *Session) Openers() int { return s.openers }
