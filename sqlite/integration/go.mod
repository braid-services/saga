// The tests of braid.services/saga/sqlite, with the drivers that module
// does not require.
module braid.services/saga/sqlite/integration

go 1.27.1

replace (
	braid.services/saga => ../../
	braid.services/saga/sqlite => ../
)

require (
	braid.services/proc v0.7.0
	braid.services/saga v0.6.0
	braid.services/saga/sqlite v0.0.0
	github.com/mattn/go-sqlite3 v1.14.55
	google.golang.org/protobuf v1.36.12
	modernc.org/sqlite v1.64.0
)

require (
	github.com/dustin/go-humanize v1.1.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/ncruces/go-strftime v1.1.0 // indirect
	github.com/remyoudompheng/bigfft v0.0.0-20230129092748-24d4a6f8daec // indirect
	golang.org/x/net v0.57.0 // indirect
	golang.org/x/sys v0.49.0 // indirect
	golang.org/x/text v0.40.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260706201446-f0a921348800 // indirect
	google.golang.org/grpc v1.84.0 // indirect
	modernc.org/libc v1.80.1 // indirect
	modernc.org/mathutil v1.7.1 // indirect
	modernc.org/memory v1.12.1 // indirect
)
