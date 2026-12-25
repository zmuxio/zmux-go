module github.com/zmuxio/zmux-go/interop/webpeer

go 1.27

require (
	github.com/zmuxio/zmux-go v1.6.17
	github.com/zmuxio/zmux-go/zmuxws v1.6.17
)

require (
	github.com/djylb/netx v0.0.0-20261225174543-52c3d391e1a6 // indirect
	github.com/djylb/timeshim v0.0.0-20261225173207-65a8d66db61f // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
