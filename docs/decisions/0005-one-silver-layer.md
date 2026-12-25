# 0005: Batch and streaming share the same Silver tables

**Status:** accepted

**Context.** Historical orders arrive in files and live orders arrive as events.
Separate tables would force every consumer to combine them.

**Decision.** Both pipelines upsert into `silver.orders`, `silver.order_items` and
`silver.payments`. Column `_source` tells where a row came from. The streaming
side first stores each event in `silver.order_events`, then recomputes the state
of the affected orders from all their events.

**Consequences.**
- Gold needs no special handling: live orders appear at the next batch build.
- The result does not depend on the order in which events arrive, and repeating a
  micro-batch changes nothing.
- An update that arrives before its `order_created` event waits in
  `silver.order_events`, and is applied when the creation arrives.
- Each micro-batch looks through the event history of its orders. Clustering by
  `order_id` limits the cost, but a real high-volume system would need
  partitioning or a state store.
- The two pipelines sometimes conflict on a commit. The adapter retries.
