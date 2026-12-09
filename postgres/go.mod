// A module of its own, so saga itself depends on no database. It requires
// no driver: its tests, with the drivers and the embedded PostgreSQL they
// use, are the module in integration/. For work on it and saga at once, use
// a go.work (ignored by git).
module braid.services/saga/postgres

go 1.27.1
