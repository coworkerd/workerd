# Node callback routes

`COWORKERD_THREADED_BINDING_ADDRESSES` is a nonempty JSON array of callback
addresses. Index zero belongs to the node's control loop; each subsequent index
is the `nodeOwner` advertised by that forwarding loop's registered execution
session. The process reads the array once at startup. When it is absent,
`COWORKERD_THREADED_BINDING_ADDRESS` supplies the single callback address. A
single address serves every owner, including legacy sessions. With several
addresses, an unknown owner is an error rather than a fallback to another loop.

Each native event retains its registered session's owner separately from the
invocation descriptor. Binding, Durable Object and database calls select that
owner's address before waiting for subrequest capacity. An object's governing
event supplies the route even while other events run on the same home; work
without a live governing event uses index zero, including actor-owned work
after its event has answered. Keeping that event for budget accounting does
not keep its route. Local facet events inherit their
caller's route. Durable WebSocket management stays on the control address.

The address only routes the call. It supplies no authority: the node still
validates the process generation, invocation, parent and call tree. Outgoing
HTTP egress keeps its separate configured endpoint.
