module github.com/zmuxio/zmux-go/interop/dgpeer

go 1.27

require (
	github.com/djylb/timeshim v0.0.0-20261205172209-dd4a81d840f3
	github.com/quic-go/quic-go v0.66.0
	github.com/zmuxio/zmux-go v1.6.8
	github.com/zmuxio/zmux-go/zmuxh3 v0.0.0-00010101000000-000000000000
	github.com/zmuxio/zmux-go/zmuxquic v1.6.8
	github.com/zmuxio/zmux-go/zmuxws v0.0.0-00010101000000-000000000000
)

require (
	github.com/djylb/netx v0.0.0-20261205231126-5f374556b2b9 // indirect
	github.com/quic-go/qpack v0.6.0 // indirect
	golang.org/x/crypto v0.60.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
	golang.org/x/text v0.44.0 // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxquic => ../../zmuxquic

replace github.com/zmuxio/zmux-go/zmuxh3 => ../../zmuxh3

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
