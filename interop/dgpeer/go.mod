module github.com/zmuxio/zmux-go/interop/dgpeer

go 1.27

require (
	github.com/djylb/timeshim v0.0.0-20261225173207-65a8d66db61f
	github.com/quic-go/quic-go v0.67.0
	github.com/zmuxio/zmux-go v1.6.18
	github.com/zmuxio/zmux-go/zmuxh3 v0.0.0-00010101000000-000000000000
	github.com/zmuxio/zmux-go/zmuxquic v1.6.18
	github.com/zmuxio/zmux-go/zmuxws v0.0.0-00010101000000-000000000000
)

require (
	github.com/djylb/netx v0.0.0-20261225174543-52c3d391e1a6 // indirect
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
