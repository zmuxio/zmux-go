module github.com/zmuxio/zmux-go/interop/webpeer

go 1.27

require (
	github.com/zmuxio/zmux-go v1.6.15
	github.com/zmuxio/zmux-go/zmuxws v1.6.15
)

require (
	github.com/djylb/netx v0.0.0-20261221043442-daa4ea1cb156 // indirect
	github.com/djylb/timeshim v0.0.0-20261220195132-5e55432e8dd1 // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
