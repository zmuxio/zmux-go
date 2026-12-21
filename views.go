package zmux

// Membership provides access to attachment capacity and Join policy.
type Membership struct{ c *Conn }

// Membership returns a view of the session's attachment capacity and Join policy.
func (c *Conn) Membership() Membership { return Membership{c} }

// Tuning provides access to live scheduling, liveness and stream credit.
type Tuning struct{ c *Conn }

// Tuning returns a view of the session's live scheduling, liveness and stream credit.
func (c *Conn) Tuning() Tuning { return Tuning{c} }

// Observation provides access to pipe measurements and notification thresholds.
type Observation struct{ c *Conn }

// Observation returns a view of the session's pipe measurements and notification thresholds.
func (c *Conn) Observation() Observation { return Observation{c} }

// Security provides access to session authentication, replay and key management.
type Security struct{ c *Conn }

// Security returns a view of the session's authentication, replay and key management.
func (c *Conn) Security() Security { return Security{c} }

// Shaping provides access to record shaping policy, limits and meters.
type Shaping struct{ c *Conn }

// Shaping returns a view of the session's record shaping policy, limits and meters.
func (c *Conn) Shaping() Shaping { return Shaping{c} }

// PipeAdapter accepts carrier evidence for a single attachment.
type PipeAdapter Pipe

// Adapter returns the carrier view of this attachment.
func (p *Pipe) Adapter() *PipeAdapter { return (*PipeAdapter)(p) }
