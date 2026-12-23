module github.com/zmuxio/zmux-go/interop/webpeer

go 1.27

require (
	github.com/zmuxio/zmux-go v1.6.17
	github.com/zmuxio/zmux-go/zmuxws v1.6.17
)

require (
	github.com/djylb/netx v0.0.0-20261223124817-da30d6c5faf1 // indirect
	github.com/djylb/timeshim v0.0.0-20261223124254-40ec49572577 // indirect
)

replace github.com/zmuxio/zmux-go => ../..

replace github.com/zmuxio/zmux-go/zmuxws => ../../zmuxws
