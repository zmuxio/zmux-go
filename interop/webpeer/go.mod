module github.com/zmuxio/zmux-go/interop/webpeer

go 1.27

require (
	github.com/zmuxio/zmux-go v1.6.9
	github.com/zmuxio/zmux-go/zmuxws v1.6.9
)

require (
	github.com/djylb/netx v0.0.0-20261212140403-bb36d5febdb8 // indirect
	github.com/djylb/timeshim v0.0.0-20261210142930-56de6c86212d // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
