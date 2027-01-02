// Package carrierstats shares lazy native observations across a connection's users.
package carrierstats

import (
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"weak"
)

type Source string

const (
	SourceUnknown                 Source = "unknown"
	SourceLinuxTCPInfo            Source = "linux_tcp_info"
	SourceDarwinTCPConnectionInfo Source = "darwin_tcp_connection_info"
	SourceWindowsSIOTCPInfo       Source = "windows_sio_tcp_info"
	SourceQUICGo                  Source = "quic_go"
)

// carrierIdentity is large enough to have an allocation of its own, which
// cleanups and weak pointers need.
type carrierIdentity struct {
	serial uint64
	_      [2]uintptr
}

var carrierSerial atomic.Uint64

type CarrierID struct{ identity *carrierIdentity }

func NewCarrierID() CarrierID {
	return CarrierID{identity: &carrierIdentity{serial: carrierSerial.Add(1)}}
}

// Serial numbers the identities of this process from 1. The zero ID has 0.
func (id CarrierID) Serial() uint64 {
	if id.identity == nil {
		return 0
	}
	return id.identity.serial
}

type WeakCarrierID struct{ identity weak.Pointer[carrierIdentity] }

func Weaken(id CarrierID) WeakCarrierID {
	return WeakCarrierID{identity: weak.Make(id.identity)}
}

func OnCarrierRelease[T any](id CarrierID, cleanup func(T), arg T) {
	runtime.AddCleanup(id.identity, cleanup, arg)
}

type Readout struct {
	Sent, Lost uint64
	Known      bool
}

type Observation struct {
	At     time.Time
	Source Source
	Readout
	Interval             time.Duration
	DeltaSent, DeltaLost uint64
	ID                   CarrierID
	Generation           uint64
	LossVersion          uint64
}

// Sampler serializes native reads and publishes the pair with its metadata.
type Sampler struct {
	queriedAt time.Time // when the last query was asked for
	since     time.Time // the last query that found the counters of last
	read      func() Readout
	firstDone chan struct{}
	last      Observation
	views     []weak.Pointer[Sampler]
	view      *clockView
	published atomic.Uint64 // counts the changes of last
	route     func() Route
	path      Route         // what the last CheckPath found
	paths     atomic.Uint64 // counts the moves to another network path
	// When CheckPath compares the addresses next, as time since started.
	// Zero: never.
	routeDue atomic.Int64
	mu       sync.Mutex
	inFlight bool
}

var registry struct {
	caches map[weak.Pointer[byte]]*Sampler
	sync.Mutex
}

func cache(conn *byte, source Source, makeRead func() func() Readout) *Sampler {
	key := weak.Make(conn)
	registry.Lock()
	defer registry.Unlock()
	if sampler := registry.caches[key]; sampler != nil {
		// Only an upgrade changes last.Source after publication. It holds
		// both locks, so a lookup can read that field under registry alone.
		if sampler.last.Source == SourceUnknown && source != SourceUnknown {
			sampler.mu.Lock()
			sampler.read = makeRead()
			sampler.last = Observation{ID: sampler.last.ID, Source: source}
			sampler.queriedAt = time.Time{}
			sampler.published.Add(1)
			sampler.mu.Unlock()
		}
		return sampler
	}
	if registry.caches == nil {
		registry.caches = make(map[weak.Pointer[byte]]*Sampler)
	}
	sampler := &Sampler{read: makeRead(), last: Observation{
		ID: NewCarrierID(), Source: source,
	}}
	registry.caches[key] = sampler
	runtime.AddCleanup(conn, func(key weak.Pointer[byte]) {
		registry.Lock()
		delete(registry.caches, key)
		registry.Unlock()
	}, key)
	return sampler
}

func For[T any](conn *T, source Source, read func(*T) Readout) *Sampler {
	if conn == nil {
		return nil
	}
	pointer := weak.Make(conn)
	return cache((*byte)(reflect.ValueOf(conn).UnsafePointer()), source, func() func() Readout {
		return func() Readout {
			if conn := pointer.Value(); conn != nil {
				return read(conn)
			}
			return Readout{}
		}
	})
}

// ForQUIC registers the shared packet counters for a native connection.
//
//goland:noinspection GoUnusedExportedFunction // used by the QUIC and HTTP/3 adapter modules
func ForQUIC[T any](conn *T, packets func(*T) (sent, lost uint64), route func(*T) Route) *Sampler {
	s := For(conn, SourceQUICGo, func(c *T) Readout {
		sent, lost := packets(c)
		return Readout{Sent: sent, Lost: lost, Known: true}
	})
	if s != nil && s.routeDue.Load() == 0 {
		pointer := weak.Make(conn)
		s.follow(func() Route {
			if conn := pointer.Value(); conn != nil {
				return route(conn)
			}
			return Route{}
		})
	}
	return s
}

// Unknown tracks a concrete pointer identity with no native provider.
func Unknown(conn any) *Sampler {
	value := reflect.ValueOf(conn)
	if value.Kind() != reflect.Pointer || value.IsNil() || value.Type().Elem().Size() == 0 {
		return nil
	}
	return cache((*byte)(value.UnsafePointer()), SourceUnknown, func() func() Readout {
		return func() Readout { return Readout{} }
	})
}

// Prime acquires the first sample at attachment. Concurrent attachments
// wait for that same sample. Public readers never wait.
func Prime(s *Sampler) {
	s.Native().prime(time.Now)
}

func (s *Sampler) prime(now func() time.Time) {
	for {
		s.mu.Lock()
		if !s.last.At.IsZero() {
			s.mu.Unlock()
			return
		}
		if s.inFlight {
			if s.firstDone == nil {
				s.firstDone = make(chan struct{})
			}
			done := s.firstDone
			s.mu.Unlock()
			<-done
			continue
		}
		s.inFlight = true
		read, source := s.read, s.last.Source
		s.mu.Unlock()
		s.query(now, read, source)
	}
}

// Cached returns the last publication without scheduling a query.
func Cached(s *Sampler) Observation {
	native := s.Native()
	native.mu.Lock()
	o := native.last
	native.mu.Unlock()
	return s.Project(o)
}

func Sample(s *Sampler) Observation {
	return s.SampleWith(time.Now, func(query func()) { go query() })
}

// SampleWith is Sample on the caller's clock, with start running the query
// a refresh needs.
func (s *Sampler) SampleWith(now func() time.Time, start func(func())) Observation {
	last, _ := s.Native().refresh(now, start)
	return s.Project(last)
}

// Refresh requests a sample like Sample and returns how long to wait before
// the next request: a caller that keeps the time itself need not ask the
// sampler in between.
func Refresh(s *Sampler) time.Duration {
	return s.RefreshWith(time.Now, func(query func()) { go query() })
}

// RefreshWith is Refresh with the arguments of SampleWith.
func (s *Sampler) RefreshWith(now func() time.Time, start func(func())) time.Duration {
	_, wait := s.Native().refresh(now, start)
	return wait
}

// Mark samples the counters now, in the caller, unless that was done within the
// last second: what is sent next starts an interval of its own.
func Mark(s *Sampler) { s.RefreshWith(time.Now, func(query func()) { query() }) }

// Live reports whether another sample can tell anything new.
func Live(s *Sampler) bool {
	if s == nil {
		return false
	}
	s = s.Native()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.queriedAt.IsZero() || s.last.Source != SourceWindowsSIOTCPInfo && s.last.Source != SourceUnknown
}

// Published changes whenever the observation Cached returns does. Reading it
// takes no lock.
func (s *Sampler) Published() uint64 { return s.Native().published.Load() }

func (s *Sampler) refresh(now func() time.Time, start func(func())) (last Observation, wait time.Duration) {
	requested := now()
	s.mu.Lock()
	last = s.last
	if s.inFlight || !s.queriedAt.IsZero() && (s.last.Source == SourceWindowsSIOTCPInfo || s.last.Source == SourceUnknown) {
		s.mu.Unlock()
		return last, time.Second
	}
	if !s.queriedAt.IsZero() {
		if age := requested.Sub(s.queriedAt); age < time.Second {
			s.mu.Unlock()
			return last, time.Second - max(age, 0)
		}
	}
	s.inFlight, s.queriedAt = true, requested
	read, source := s.read, s.last.Source
	s.mu.Unlock()
	start(func() { s.query(now, read, source) })
	return last, time.Second
}

func (s *Sampler) query(now func() time.Time, read func() Readout, source Source) {
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.inFlight = false
		if s.firstDone != nil {
			close(s.firstDone)
			s.firstDone = nil
		}
	}()
	at, paths := now(), s.paths.Load()
	next := read()
	s.mu.Lock()
	defer s.mu.Unlock()
	if source != s.last.Source {
		return // The provider was superseded during the query.
	}
	if paths != s.paths.Load() && !s.last.At.IsZero() {
		return // The path was: its first counts are known already.
	}
	if s.queriedAt.IsZero() {
		s.queriedAt = at
	}
	previous := s.last
	if !next.Known {
		// A consumer may miss every publication inside the gap.
		if previous.Known {
			s.last.Generation++
		}
		next = Readout{}
	} else if previous.Known {
		switch source {
		case SourceLinuxTCPInfo:
			raw := next
			var sentOK, lostOK bool
			next.Sent, sentOK = extend(previous.Sent, raw.Sent)
			next.Lost, lostOK = extend(previous.Lost, raw.Lost)
			if !sentOK || !lostOK {
				s.last.Generation++
				next = raw
			}
		case SourceDarwinTCPConnectionInfo, SourceQUICGo:
			if next.Sent < previous.Sent || source == SourceDarwinTCPConnectionInfo && next.Lost < previous.Lost {
				s.last.Generation++
			}
		case SourceUnknown, SourceWindowsSIOTCPInfo:
			// These sources have no native pair.
		}
		if previous.Generation == s.last.Generation && next.Sent == previous.Sent {
			if next.Lost == previous.Lost {
				s.since = at
			}
			if next.Lost >= previous.Lost {
				return
			}
			// Withdraw the corrected interval without renewing its age.
			at = previous.At
		}
	}
	s.last.Interval, s.last.DeltaSent, s.last.DeltaLost = 0, 0, 0
	if previous.Known && next.Known && previous.Generation == s.last.Generation &&
		next.Sent > previous.Sent && next.Lost >= previous.Lost && at.After(s.since) {
		s.last.Interval = at.Sub(s.since)
		s.last.DeltaSent, s.last.DeltaLost = next.Sent-previous.Sent, next.Lost-previous.Lost
	}
	if previous.Interval > 0 && s.last.Interval == 0 {
		s.last.LossVersion++
	}
	s.last.At, s.last.Readout, s.since = at, next, at
	s.published.Add(1)
}

// Extend a wrap only when a rollback crosses the 32-bit boundary with
// both values in the adjacent quarters. Other rollbacks are ambiguous.
func extend(previous, raw uint64) (uint64, bool) {
	const span = 1 << 32
	low := previous % span
	high := previous - low
	if raw >= low {
		return high + raw, true
	}
	if low >= 3*span/4 && raw < span/4 {
		return high + span + raw, true
	}
	return raw, false
}

// Provider is the capability forwarded by sending halves.
type Provider interface {
	CarrierSampler() *Sampler
}

func ProviderOf(half any) *Sampler {
	if p, ok := half.(Provider); ok {
		return p.CarrierSampler()
	}
	return nil
}
