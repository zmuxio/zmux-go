module github.com/zmuxio/zmux-go/interop/dgpeer

go 1.27

require (
	github.com/quic-go/quic-go v0.66.0
	github.com/zmuxio/zmux-go v1.6.6
	github.com/zmuxio/zmux-go/zmuxquic v1.6.6
)

require (
	github.com/djylb/netx v0.0.0-20261204113322-32ac90e15fc2 // indirect
	github.com/djylb/timeshim v0.0.0-20261129010139-fb420a78a208 // indirect
	golang.org/x/crypto v0.59.0 // indirect
	golang.org/x/net v0.63.0 // indirect
	golang.org/x/sys v0.50.0 // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxquic => ../../zmuxquic

replace github.com/zmuxio/zmux-go/zmuxh3 => ../../zmuxh3

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
