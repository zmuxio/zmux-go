package zmux

import "context"

func snapshotOf(c *Conn) (s ConnSnapshot) {
	c.Snapshot(&s)
	return s
}

func allPipes(c *Conn) []PipeStats { return snapshotOf(c).Pipes }

// capacityOf fails once the session has ended.
func capacityOf(c *Conn) (CapacitySnapshot, error) {
	s := snapshotOf(c)
	if !s.Session.EndedAt.IsZero() {
		return s.Capacity, context.Cause(c.Context())
	}
	return s.Capacity, nil
}

// carrierOf is the sample of the connection pipe id sends on, nil without one.
func carrierOf(c *Conn, id PipeID) *CarrierSample {
	s := snapshotOf(c)
	for _, p := range s.Pipes {
		for i := range s.Carriers {
			if p.PipeID == id && s.Carriers[i].CarrierID == p.Send.CarrierID {
				return &s.Carriers[i]
			}
		}
	}
	return nil
}
