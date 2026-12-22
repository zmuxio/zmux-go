module github.com/zmuxio/zmux-go/interop/dgpeer

go 1.27

require (
	github.com/quic-go/quic-go v0.67.0
	github.com/zmuxio/zmux-go v1.6.16
	github.com/zmuxio/zmux-go/zmuxquic v1.6.16
)

require (
	github.com/djylb/netx v0.0.0-20261222215140-4cec0a9e35c4 // indirect
	github.com/djylb/timeshim v0.0.0-20261220195132-5e55432e8dd1 // indirect
	golang.org/x/crypto v0.62.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxquic => ../../zmuxquic

replace github.com/zmuxio/zmux-go/zmuxh3 => ../../zmuxh3

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
