package zmux

import (
	"io"
	"runtime"
	"strconv"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
)

// CarrierID identifies one network connection within this process. Equal IDs
// mean the same connection. The zero value means that it is not known.
type CarrierID carrierstats.CarrierID

// String returns a short name unique in this process, such as "c17", and "-"
// for the zero value.
func (id CarrierID) String() string {
	n := carrierstats.CarrierID(id).Serial()
	if n == 0 {
		return "-"
	}
	return "c" + strconv.FormatUint(n, 10)
}

// MarshalText returns String, or nothing for the zero value.
func (id CarrierID) MarshalText() ([]byte, error) {
	if id == (CarrierID{}) {
		return nil, nil
	}
	return []byte(id.String()), nil
}

// NewCarrierID creates an identity for a physical connection whose adapter
// supplies its own observation metadata. Share it across that connection's halves.
func NewCarrierID() CarrierID { return CarrierID(carrierstats.NewCarrierID()) }

// CarrierSource identifies a native provider and its counter semantics.
type CarrierSource carrierstats.Source

// Native carrier source tags.
const (
	CarrierSourceUnknown                 = CarrierSource(carrierstats.SourceUnknown)
	CarrierSourceLinuxTCPInfo            = CarrierSource(carrierstats.SourceLinuxTCPInfo)
	CarrierSourceDarwinTCPConnectionInfo = CarrierSource(carrierstats.SourceDarwinTCPConnectionInfo)
	CarrierSourceWindowsSIOTCPInfo       = CarrierSource(carrierstats.SourceWindowsSIOTCPInfo)
	CarrierSourceQUICGo                  = CarrierSource(carrierstats.SourceQUICGo)
)

// primeCarrierSample runs before committing an outbound attachment, outside
// the session and listener locks.
func primeCarrierSample(w io.WriteCloser) *carrierstats.Sampler {
	sampler := samplerOf(w)
	if sampler != nil {
		carrierstats.Prime(sampler)
	}
	runtime.KeepAlive(w)
	return sampler
}

func samplerOf(w any) *carrierstats.Sampler {
	if sampler := carrierstats.ProviderOf(w); sampler != nil {
		return sampler
	}
	return carrierstats.SocketSampler(w)
}
