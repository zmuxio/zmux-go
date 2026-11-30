package carrierstats

import (
	"encoding/binary"
	"net"
	"reflect"
)

// TCPConnOf finds the TCP socket under a carrier half: a TCP connection, or
// any stack of layers over one that name the connection beneath them, by
// NetConn (TLS, a host's wrapper) or CarrierConn (a WebSocket carrier, a
// secure carrier over one).
func TCPConnOf(x any) *net.TCPConn {
	var seen map[any]any
	for x != nil {
		if c, ok := x.(*net.TCPConn); ok {
			return c
		}
		v := reflect.ValueOf(x)
		if v.Kind() == reflect.Pointer && v.IsNil() {
			return nil
		}
		if key := connectionIdentity(v); key != nil {
			if _, repeated := seen[key]; repeated {
				return nil
			}
			if seen == nil {
				seen = make(map[any]any)
			}
			seen[key] = x
		}
		x = beneath(x)
	}
	return nil
}

// beneath is the connection a layer names beneath it, nil when none.
func beneath(x any) any {
	if nc, ok := x.(interface{ NetConn() net.Conn }); ok {
		if c := nc.NetConn(); c != nil {
			return c
		}
	}
	if cc, ok := x.(interface{ CarrierSampleConn() any }); ok {
		if c := cc.CarrierSampleConn(); c != nil {
			return c
		}
	}
	if cc, ok := x.(interface{ CarrierConn() any }); ok {
		return cc.CarrierConn()
	}
	return nil
}

// connectionIdentity also recognizes wrappers backed by a map or slice.
func connectionIdentity(v reflect.Value) any {
	if v.Comparable() && v.Equal(v) { //nolint:gocritic // check map-key reflexivity
		return v.Interface()
	}
	type identity struct {
		typ      reflect.Type
		ptr      uintptr
		len, cap int
	}
	switch v.Kind() {
	case reflect.Map:
		return identity{typ: v.Type(), ptr: v.Pointer()}
	case reflect.Slice:
		return identity{v.Type(), v.Pointer(), v.Len(), v.Cap()}
	default:
		return nil
	}
}

// SocketSampler resolves the connection beneath a sending half.
func SocketSampler(w any) *Sampler {
	//goland:noinspection GoResourceLeak // borrowed view of the caller's connection; the caller owns its close
	if tcp := TCPConnOf(w); tcp != nil {
		return For(tcp, TCPSource, ReadTCPPair)
	}
	var id any
	if cc, ok := w.(interface{ CarrierSampleConn() any }); ok {
		id = cc.CarrierSampleConn()
	}
	if id == nil {
		if cc, ok := w.(interface{ CarrierConn() any }); ok {
			id = cc.CarrierConn()
		}
	}
	if id != nil {
		//goland:noinspection GoResourceLeak // borrowed view of the caller's connection; the caller owns its close
		if tcp := TCPConnOf(id); tcp != nil {
			return For(tcp, TCPSource, ReadTCPPair)
		}
		if sampler := Unknown(id); sampler != nil {
			return sampler
		}
	}
	if nc, ok := w.(interface{ NetConn() net.Conn }); ok {
		if sampler := Unknown(nc.NetConn()); sampler != nil {
			return sampler
		}
	}
	if nc, ok := w.(net.Conn); ok {
		return Unknown(nc)
	}
	return nil
}

// TCP_INFO fields tcpi_total_retrans and tcpi_data_segs_out.
func decodeLinuxPair(buf []byte) Readout {
	if len(buf) < 160 {
		return Readout{}
	}
	return Readout{
		Sent:  uint64(binary.NativeEndian.Uint32(buf[156:])),
		Lost:  uint64(binary.NativeEndian.Uint32(buf[100:])),
		Known: true,
	}
}

// TCP_CONNECTION_INFO fields tcpi_txpackets and tcpi_txretransmitpackets.
// Older kernels end the layout before the retransmitted packet counter.
func decodeDarwinPair(buf []byte) Readout {
	if len(buf) < 112 {
		return Readout{}
	}
	return Readout{
		Sent:  binary.NativeEndian.Uint64(buf[56:]),
		Lost:  binary.NativeEndian.Uint64(buf[104:]),
		Known: true,
	}
}
