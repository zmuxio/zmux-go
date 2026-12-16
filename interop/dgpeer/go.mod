module github.com/zmuxio/zmux-go/interop/dgpeer

go 1.27

require (
	github.com/djylb/timeshim v0.0.0-20261210142930-56de6c86212d
	github.com/quic-go/quic-go v0.66.0
	github.com/zmuxio/zmux-go v1.6.11
	github.com/zmuxio/zmux-go/zmuxh3 v1.6.11
	github.com/zmuxio/zmux-go/zmuxquic v1.6.11
	github.com/zmuxio/zmux-go/zmuxws v1.6.11
)

require (
	github.com/djylb/netx v0.0.0-20261214061559-190be26529a4 // indirect
	github.com/quic-go/qpack v0.6.0 // indirect
	golang.org/x/crypto v0.62.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.45.0 // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxquic => ../../zmuxquic

replace github.com/zmuxio/zmux-go/zmuxh3 => ../../zmuxh3

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
