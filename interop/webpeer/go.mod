module github.com/zmuxio/zmux-go/interop/webpeer

go 1.27

require (
	github.com/zmuxio/zmux-go v1.6.25
	github.com/zmuxio/zmux-go/zmuxws v1.6.25
)

require (
	github.com/djylb/netx v0.0.0-20261226232130-18733d09a3cb // indirect
	github.com/djylb/timeshim v0.0.0-20261226232457-5156a130fac1 // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
