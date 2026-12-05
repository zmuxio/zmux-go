module github.com/zmuxio/zmux-go/interop/webpeer

go 1.27

require (
	github.com/zmuxio/zmux-go v1.6.8
	github.com/zmuxio/zmux-go/zmuxws v1.6.8
)

require (
	github.com/djylb/netx v0.0.0-20261205071955-360d95249533 // indirect
	github.com/djylb/timeshim v0.0.0-20261129010139-fb420a78a208 // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
