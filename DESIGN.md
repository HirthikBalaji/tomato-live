# Tomato Live — Architecture & Correctness Design

## 1. Preventing Double Assignment & Capacity Violations

All dispatch invariants are enforced inside PostgreSQL transactions, never by Redis or in-memory locks alone:

1. **At most one active `PENDING` offer per order**
   - Enforced at the schema level with a partial unique index:
     ```sql
     CREATE UNIQUE INDEX uq_offers_one_pending_per_order ON offers(order_id) WHERE status = 'PENDING';
     ```
   - Even if two BullMQ workers pick up a dispatch job for the same order concurrently, Postgres rejects the second insert (`23505`).

2. **Atomic capacity reservation (`riders.load`)**
   - `riders.load` tracks pending offers plus undelivered accepted orders, guarded by:
     ```sql
     CHECK (load >= 0 AND load <= capacity)
     ```
   - Capacity is reserved atomically in the same transaction that inserts the `PENDING` offer:
     ```sql
     UPDATE riders SET load = load + 1 WHERE id = $1 AND load < capacity RETURNING id;
     ```
   - If `rowCount === 0`, the worker skips to the next candidate rider.

3. **Atomic offer acceptance**
   - `POST /api/riders/:id/offers/:offerId/accept` executes in one transaction with conditional updates:
     - `offers`: `WHERE id = $1 AND rider_id = $2 AND status = 'PENDING' AND expires_at > now()`
     - `orders`: `WHERE id = $2 AND status = 'READY' AND rider_id IS NULL`
   - If either condition fails (e.g., order was cancelled or already assigned, or offer expired), the entire transaction rolls back and returns `409`.
   - If the winning rider retries (`offer.status === 'ACCEPTED' && order.rider_id === riderId`), the endpoint returns `200` idempotently.

4. **Exactly-once capacity release & Deadlock prevention**
   - Every transaction touching multiple core tables acquires row locks in a strict global order:
     **`orders` -> `offers` -> `riders`**.
   - `offers.capacity_released BOOLEAN` (checked under `FOR UPDATE` on the `offers` row) guarantees `load = load - 1` executes at most once across delivery, cancellation, and offer expiry.
   - All multi-row transactions run inside `withTxRetry`, which catches PostgreSQL serialization (`40001`) and deadlock (`40P01`) errors and retries with jittered backoff.

---

## 2. Late Accept & Expiry Lifecycle

1. When an offer is created (`expires_at = now() + 30s`), the worker schedules a BullMQ delayed job (`expire-offer`) for `OFFER_TTL_MS + 100ms`.
2. If a rider calls `/accept` after `expires_at <= now()`, the database query sees `expires_at <= now()` (or `status = 'EXPIRED'`), rolls back, and returns `409 OFFER_EXPIRED`.
3. When the delayed job fires (or the 2s recovery sweeper catches any overdue `PENDING` offer after a worker restart), `expireOffer`:
   - Locks `orders -> offers -> riders`.
   - Transitions `PENDING -> EXPIRED`, sets `capacity_released = true`, decrements `riders.load`.
   - Records `(order_id, rider_id)` in `dispatch_exclusions` with `excluded_until = now() + EXCLUSION_COOLDOWN_SECONDS`.
   - Immediately re-enqueues dispatch for the order so the next nearest eligible rider receives an offer.
4. Once all nearby riders have been tried and excluded, the order remains `READY`.

---

## 3. Bounded Retry Loop & Shortage Behaviour

Under a sustained rider shortage (e.g. `20` riders with capacity `2` and `60` `READY` orders), naive per-order backoff re-enqueues and per-ping wakeups cause exponential job amplification in Redis. To keep BullMQ queue depth and Redis commands/sec strictly bounded:

1. **Per-order BullMQ deduplication**: `enqueueOrderDispatch(orderId)` uses `jobId: "dispatch-" + orderId` with `removeOnComplete: true` and `removeOnFail: true`. At most one queued or active dispatch job can exist per order at any time.
2. **Single retry loop (periodic sweeper)**: When `dispatchOrder` finds no eligible free rider, it records `last_dispatch_at = now()` and **returns without self re-enqueuing**. The periodic sweeper (`runDispatchSweeperTick`, every 2s) is the sole retry loop, picking up `READY` unassigned orders whose `last_dispatch_at` is older than `3s` and no `PENDING` offer exists.
3. **Zero per-ping dispatch wakeups**: `POST /api/riders/:id/location` does not enqueue `capacity-freed` jobs. Instead, `capacity-freed` (deduplicated globally with `jobId: "capacity-freed"`) is only enqueued when capacity is actually freed (`DELIVERED`, `CANCELLED`, or offer `EXPIRED`). Delayed jobs in BullMQ are therefore strictly bounded by the number of active `PENDING` offers, and Redis `ops/sec` stays flat regardless of shortage duration.

---

## 4. Scaling Location Writes & SSE Tracking

### Rough Numbers (50,000 orders/day, one city)
- Peak load (~3x daily average during dinner rush): ~1.7–2.0 orders/sec created, ~6–10 status transitions/sec.
- Active fleet during peak: ~1,500–3,000 online riders pinging every 5s = **300–600 pings/sec**.
- SSE listeners during peak (~15 min active window per order): ~1,500–2,500 concurrent open SSE connections.

### Why It Scales Today
- **Zero Postgres writes per ping**: `POST /api/riders/:id/location` performs a single pipelined Redis `GEOADD` + `ZADD` (`riders:last_seen`), computes smoothed speed in a Redis hash, reads active order metadata from Redis (`rider:orders:<id>`, `order:trackmeta:<id>`), and publishes `location` events over Redis pub/sub.
- **Multiplexed SSE Broker**: `TrackingBroker` maintains **one** shared Redis pub/sub connection per API instance and fans messages out in-memory to connected HTTP responses, avoiding `maxclients` exhaustion on Redis.
- **Offline Sweeper & Dispatch Filter**: A periodic sweeper removes riders silent for >60s from Redis, and dispatch additionally filters `GEOSEARCH` results against `riders:last_seen` scores.

### Next Steps Beyond Single City / 50k Orders/Day
1. **Geo-partitioning by city / H3 cell**: Shard `riders:geo` and `riders:last_seen` keys per city or coarse H3 region (`riders:geo:<city>:<cell>`) so `GEOSEARCH` O(N+log M) stays bounded as fleet size grows 10x–100x.
2. **Read/Write Redis Topology & Edge SSE**: Offload `GEOSEARCH` reads to Redis read replicas or Redis Cluster hash-tagged by zone; terminate SSE connections at lightweight stateless edge/gateway workers subscribing to sharded pub/sub channels.
3. **Dedicated Worker Pool**: Split BullMQ dispatch workers into a separate process/replica group scaled independently from HTTP API pods.
4. **PostgreSQL Partitioning**: Range-partition `orders` and `order_events` monthly by `placed_at`/`created_at` to keep hot `READY` indexes compact in memory.
