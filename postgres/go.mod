// A module of its own, so saga itself depends on no database. It requires
// no driver: its tests, with the drivers and the embedded PostgreSQL they
// use, are the module in integration/.
module braid.services/saga/postgres

go 1.27.1

require braid.services/saga v0.6.0

require (
	braid.services/proc v0.6.0 // indirect
	golang.org/x/net v0.57.0 // indirect
	golang.org/x/sys v0.47.0 // indirect
	golang.org/x/text v0.40.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260706201446-f0a921348800 // indirect
	google.golang.org/grpc v1.84.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)

replace braid.services/saga => ../
