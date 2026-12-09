# saga

Sagas for [braid.services/proc](https://github.com/braid-services/proc),
package `saga`: durable workflows across services. A run is kept in a
store and goes on after a crash, a restart or a lost node, and the steps
already done are undone when a later one fails.

It is being ported from
[floatdrop/grpcproc](https://github.com/floatdrop/grpcproc)'s saga
package. Nothing here is usable yet; [PLAN.md](PLAN.md) says what comes
and in what order.
