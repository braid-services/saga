// Package saga runs sagas on braid.services/proc: work that spans services
// and outlasts a process. A run is a state of the saga's machine and a
// protobuf message, kept as one record in a Store, so a crash, a restart or
// a lost node is followed by the run going on from where it was.
//
// Sequence builds the saga of the textbooks, steps done in order, each with
// what undoes it, run last first when a later step fails for good. Define
// takes a machine of its own: Initial, and transitions From(s).On(ev).To(t)
// or Stay, between states of any comparable type, on events NewEvent makes.
// Do gives a state its Effect, which fires the event that moves the run on;
// Accept and AcceptSignal name the events a run takes from outside, which
// Signal and Notify send; After gives a state a timer. Under puts an effect
// under a Limit, which bounds how many runs are in such effects at once, of
// all the sagas and engines that share a store.
//
// Start runs sagas on a node, from a store. Engines on several nodes that
// share a store share the runs: each claims those that are due for a lease,
// the highest Priority first and then the one ready longest, and spawns a
// process, labelled saga:<name>, for each run it works on.
// Nothing is replayed: after a crash, the code that runs is the effect of
// the state the record is in. An effect runs at least once, every attempt of
// one visit to a state with the same Run.Key, which its ctx carries to every
// send and call it makes, with the fence; a participant reads them with
// KeyOf.
//
// Memory keeps the runs in memory; braid.services/saga/postgres keeps them
// in PostgreSQL, and braid.services/saga/sqlite in SQLite; sagatest.Store
// checks a Store of one's own. The README has the whole of it,
// docs/DESIGN.md why each part is as it is, and docs/INVARIANTS.md what the
// package promises.
package saga
