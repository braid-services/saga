// Package saga runs sagas on braid.services/proc: work that spans services
// and outlasts a process, kept in a store, so that a crash, a restart or a
// lost node is followed by the run going on from where it was.
//
// It is being ported from floatdrop/grpcproc's saga package, and nothing
// is usable yet.
package saga
