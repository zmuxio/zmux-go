module github.com/zmuxio/zmux-go/interop/webpeer

go 1.27

require (
	github.com/zmuxio/zmux-go v1.6.14
	github.com/zmuxio/zmux-go/zmuxws v1.6.14
)

require (
	github.com/djylb/netx v0.0.0-20261219035503-ef986726eeaf // indirect
	github.com/djylb/timeshim v0.0.0-20261210142930-56de6c86212d // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
