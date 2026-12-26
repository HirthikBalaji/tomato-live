import { Worker, Job } from 'bullmq';
import { config, getOfferTtlMs } from '../../config';
import { pool, withTxRetry } from '../../db/pool';
import { createBullConnection, redis } from '../../redis/client';
import { sweepOfflineRiders } from '../riders/riders.service';
import { haversineMeters, LatLng } from '../tracking/eta.service';
import { RIDER_GEO_KEY, RIDER_LAST_SEEN_KEY } from '../tracking/pubsub';
import {
  CapacityFreedJob,
  DISPATCH_QUEUE_NAME,
  DispatchOrderJob,
  enqueueOfferExpiry,
  enqueueOrderDispatch,
  ExpireOfferJob,
} from './dispatch.queue';

const BATCH_MAX_PICKUP_METERS = 1500;
const BATCH_MAX_DROP_METERS = 2000;
const BATCH_MAX_DETOUR_METERS = 2500;

export function isBatchCompatible(
  existingPickup: LatLng,
  existingDrop: LatLng,
  newPickup: LatLng,
  newDrop: LatLng
): boolean {
  const pickupDist = haversineMeters(existingPickup, newPickup);
  const dropDist = haversineMeters(existingDrop, newDrop);
  if (pickupDist > BATCH_MAX_PICKUP_METERS || dropDist > BATCH_MAX_DROP_METERS) {
    return false;
  }

  // Compare direct routes vs batched route: existingPickup -> newPickup -> existingDrop -> newDrop
  const separateDist =
    haversineMeters(existingPickup, existingDrop) +
    haversineMeters(newPickup, newDrop);
  const batchedDist =
    pickupDist +
    haversineMeters(newPickup, existingDrop) +
    dropDist;
  const detour = batchedDist - separateDist;
  return detour <= BATCH_MAX_DETOUR_METERS;
}

export async function isSurgeCondition(onlineRiderIds: string[]): Promise<boolean> {
  const waitingRes = await pool.query<{ cnt: string }>(
    `SELECT count(*)::text AS cnt
     FROM orders o
     WHERE o.status = 'READY'
       AND o.rider_id IS NULL
       AND NOT EXISTS (
         SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'PENDING'
       )`
  );
  const waitingCount = Number(waitingRes.rows[0]?.cnt ?? 0);
  if (waitingCount === 0) return false;

  if (onlineRiderIds.length === 0) return true;

  const freeRes = await pool.query<{ cnt: string }>(
    `SELECT count(*)::text AS cnt
     FROM riders
     WHERE id = ANY($1::uuid[]) AND load < capacity`,
    [onlineRiderIds]
  );
  const freeRiders = Number(freeRes.rows[0]?.cnt ?? 0);
  return waitingCount > freeRiders;
}

async function rankCandidates(
  nearbyRiderIds: string[],
  orderPickup: LatLng,
  orderDrop: LatLng
): Promise<string[]> {
  if (nearbyRiderIds.length === 0) return [];

  const ridersRes = await pool.query<{
    id: string;
    load: number;
    capacity: number;
  }>(
    `SELECT id, load, capacity
     FROM riders
     WHERE id = ANY($1::uuid[]) AND load < capacity`,
    [nearbyRiderIds]
  );

  const riderMap = new Map(ridersRes.rows.map((r) => [r.id, r]));
  const loadedIds = ridersRes.rows.filter((r) => r.load > 0).map((r) => r.id);

  const activeByRider = new Map<
    string,
    Array<{ pickup: LatLng; drop: LatLng }>
  >();

  if (loadedIds.length > 0) {
    const activeRes = await pool.query<{
      rider_id: string;
      r_lat: number;
      r_lng: number;
      d_lat: number;
      d_lng: number;
    }>(
      `SELECT f.rider_id, rest.lat AS r_lat, rest.lng AS r_lng,
              o.delivery_lat AS d_lat, o.delivery_lng AS d_lng
       FROM offers f
       JOIN orders o ON o.id = f.order_id
       JOIN restaurants rest ON rest.id = o.restaurant_id
       WHERE f.rider_id = ANY($1::uuid[])
         AND (f.status = 'PENDING' OR (f.status = 'ACCEPTED' AND o.status IN ('READY', 'PICKED_UP')))`,
      [loadedIds]
    );

    for (const row of activeRes.rows) {
      const list = activeByRider.get(row.rider_id) ?? [];
      list.push({
        pickup: { lat: row.r_lat, lng: row.r_lng },
        drop: { lat: row.d_lat, lng: row.d_lng },
      });
      activeByRider.set(row.rider_id, list);
    }
  }

  const idleTier: string[] = [];
  const batchTier: string[] = [];

  for (const rid of nearbyRiderIds) {
    const rider = riderMap.get(rid);
    if (!rider) continue;
    if (rider.load === 0) {
      idleTier.push(rid);
      continue;
    }

    const activeOrders = activeByRider.get(rid) ?? [];
    const compatible =
      activeOrders.length > 0 &&
      activeOrders.every((ao) =>
        isBatchCompatible(ao.pickup, ao.drop, orderPickup, orderDrop)
      );
    if (compatible) {
      batchTier.push(rid);
    }
  }

  return [...idleTier, ...batchTier];
}

export async function findNearbyOnlineRiders(
  lat: number,
  lng: number,
  radiusMeters: number
): Promise<string[]> {
  const raw = (await redis.geosearch(
    RIDER_GEO_KEY,
    'FROMLONLAT',
    lng,
    lat,
    'BYRADIUS',
    radiusMeters,
    'm',
    'ASC',
    'WITHDIST'
  )) as Array<[string, string]>;

  if (!raw || raw.length === 0) return [];

  const cutoffMs = Date.now() - config.RIDER_OFFLINE_SECONDS * 1000;
  const pipeline = redis.pipeline();
  for (const [riderId] of raw) {
    pipeline.zscore(RIDER_LAST_SEEN_KEY, riderId);
  }
  const scores = await pipeline.exec();

  const onlineIds: string[] = [];
  for (let i = 0; i < raw.length; i++) {
    const riderId = raw[i][0];
    const scoreRes = scores?.[i];
    const scoreStr = scoreRes && !scoreRes[0] ? (scoreRes[1] as string | null) : null;
    if (scoreStr !== null && Number(scoreStr) >= cutoffMs) {
      onlineIds.push(riderId);
    }
  }
  return onlineIds;
}

export async function dispatchOrder(orderId: string): Promise<string | null> {
  const orderRes = await pool.query<{
    id: string;
    status: string;
    rider_id: string | null;
    dispatch_attempts: number;
    delivery_lat: number;
    delivery_lng: number;
    restaurant_lat: number;
    restaurant_lng: number;
  }>(
    `SELECT o.id, o.status, o.rider_id, o.dispatch_attempts,
            o.delivery_lat, o.delivery_lng,
            r.lat AS restaurant_lat, r.lng AS restaurant_lng
     FROM orders o
     JOIN restaurants r ON r.id = o.restaurant_id
     WHERE o.id = $1`,
    [orderId]
  );
  const orderInfo = orderRes.rows[0];
  if (!orderInfo || orderInfo.status !== 'READY' || orderInfo.rider_id !== null) {
    return null;
  }

  // Clear cooled-down exclusions first
  await pool.query(
    `DELETE FROM dispatch_exclusions WHERE order_id = $1 AND excluded_until <= now()`,
    [orderId]
  );

  const exclRes = await pool.query<{ rider_id: string }>(
    `SELECT rider_id FROM dispatch_exclusions WHERE order_id = $1 AND excluded_until > now()`,
    [orderId]
  );
  const excludedSet = new Set(exclRes.rows.map((r) => r.rider_id));

  // Normal search radius; widen to surge radius when waiting orders outnumber free riders
  const normalRiders = await findNearbyOnlineRiders(
    orderInfo.restaurant_lat,
    orderInfo.restaurant_lng,
    config.DISPATCH_RADIUS_METERS
  );
  const surge = await isSurgeCondition(normalRiders);
  const searchRadius = surge
    ? config.DISPATCH_SURGE_RADIUS_METERS
    : config.DISPATCH_RADIUS_METERS;

  const nearbyRiders =
    searchRadius === config.DISPATCH_RADIUS_METERS
      ? normalRiders
      : await findNearbyOnlineRiders(
          orderInfo.restaurant_lat,
          orderInfo.restaurant_lng,
          searchRadius
        );

  const unexcluded = nearbyRiders.filter((rid) => !excludedSet.has(rid));
  const candidates = await rankCandidates(
    unexcluded,
    { lat: orderInfo.restaurant_lat, lng: orderInfo.restaurant_lng },
    { lat: orderInfo.delivery_lat, lng: orderInfo.delivery_lng }
  );
  const ttlMs = getOfferTtlMs();
  const ttlSeconds = ttlMs / 1000;

  let createdOffer: { id: string; riderId: string } | null = null;
  let shouldRetry = false;

  if (candidates.length > 0) {
    try {
      const txOut = await withTxRetry(async (client) => {
        // Consistent lock order: orders -> offers -> riders
        const lockedOrderRes = await client.query<{
          id: string;
          status: string;
          rider_id: string | null;
        }>(
          `SELECT id, status, rider_id FROM orders WHERE id = $1 FOR UPDATE`,
          [orderId]
        );
        const lockedOrder = lockedOrderRes.rows[0];
        if (
          !lockedOrder ||
          lockedOrder.status !== 'READY' ||
          lockedOrder.rider_id !== null
        ) {
          return { offer: null, retry: false };
        }

        const pendingRes = await client.query(
          `SELECT 1 FROM offers WHERE order_id = $1 AND status = 'PENDING'`,
          [orderId]
        );
        if ((pendingRes.rowCount ?? 0) > 0) {
          return { offer: null, retry: false };
        }

        for (const riderId of candidates) {
          const reserveRes = await client.query<{ id: string }>(
            `UPDATE riders
             SET load = load + 1
             WHERE id = $1 AND load < capacity
             RETURNING id`,
            [riderId]
          );
          if (reserveRes.rowCount === 0) {
            continue;
          }

          const offerRes = await client.query<{ id: string }>(
            `INSERT INTO offers (order_id, rider_id, status, expires_at)
             VALUES ($1, $2, 'PENDING', now() + ($3 * interval '1 second'))
             RETURNING id`,
            [orderId, riderId, ttlSeconds]
          );
          await client.query(
            `UPDATE orders
             SET dispatch_attempts = dispatch_attempts + 1,
                 last_dispatch_at = now()
             WHERE id = $1`,
            [orderId]
          );
          return {
            offer: { id: offerRes.rows[0].id, riderId },
            retry: false,
          };
        }

        // All candidate riders were at full capacity
        await client.query(
          `UPDATE orders
           SET dispatch_attempts = dispatch_attempts + 1,
               last_dispatch_at = now()
           WHERE id = $1`,
          [orderId]
        );
        return { offer: null, retry: true };
      });

      createdOffer = txOut.offer;
      shouldRetry = txOut.retry;
    } catch (err: unknown) {
      // Partial unique index violation means another worker created a PENDING offer concurrently
      if (
        err &&
        typeof err === 'object' &&
        (err as { code?: string }).code === '23505'
      ) {
        return null;
      }
      throw err;
    }
  } else {
    await pool.query(
      `UPDATE orders
       SET dispatch_attempts = dispatch_attempts + 1,
           last_dispatch_at = now()
       WHERE id = $1 AND status = 'READY' AND rider_id IS NULL`,
      [orderId]
    );
    shouldRetry = true;
  }

  if (createdOffer) {
    await enqueueOfferExpiry(createdOffer.id, orderId, ttlMs + 100);
    return createdOffer.id;
  }

  if (shouldRetry) {
    await redis.set('dispatch:waiting_count', '1', 'EX', 30);
    const backoffMs = Math.min(
      10000,
      500 * Math.pow(2, Math.min(orderInfo.dispatch_attempts, 4))
    );
    await enqueueOrderDispatch(orderId, backoffMs);
  }

  return null;
}

export async function expireOffer(offerId: string): Promise<boolean> {
  const outcome = await withTxRetry(async (client) => {
    const lookup = await client.query<{ order_id: string }>(
      `SELECT order_id FROM offers WHERE id = $1`,
      [offerId]
    );
    if (lookup.rowCount === 0) return { expired: false, recheckMs: 0 };
    const orderId = lookup.rows[0].order_id;

    // Consistent lock order: orders -> offers -> riders
    const orderRes = await client.query<{
      id: string;
      status: string;
      rider_id: string | null;
    }>(`SELECT id, status, rider_id FROM orders WHERE id = $1 FOR UPDATE`, [
      orderId,
    ]);
    const order = orderRes.rows[0];

    const offerRes = await client.query<{
      id: string;
      rider_id: string;
      status: string;
      capacity_released: boolean;
      remaining_ms: number;
    }>(
      `SELECT id, rider_id, status, capacity_released,
              EXTRACT(EPOCH FROM (expires_at - now())) * 1000 AS remaining_ms
       FROM offers
       WHERE id = $1
       FOR UPDATE`,
      [offerId]
    );
    const offer = offerRes.rows[0];
    if (!offer || offer.status !== 'PENDING') {
      return { expired: false, recheckMs: 0 };
    }

    if (offer.remaining_ms > 50) {
      return { expired: false, recheckMs: Math.ceil(offer.remaining_ms) + 50 };
    }

    await client.query(
      `UPDATE offers
       SET status = 'EXPIRED',
           capacity_released = true,
           resolved_at = now()
       WHERE id = $1 AND status = 'PENDING'`,
      [offer.id]
    );

    if (!offer.capacity_released) {
      await client.query(`UPDATE riders SET load = load - 1 WHERE id = $1`, [
        offer.rider_id,
      ]);
    }

    await client.query(
      `INSERT INTO dispatch_exclusions (order_id, rider_id, excluded_until)
       VALUES ($1, $2, now() + ($3 * interval '1 second'))
       ON CONFLICT (order_id, rider_id)
       DO UPDATE SET excluded_until = EXCLUDED.excluded_until`,
      [orderId, offer.rider_id, config.EXCLUSION_COOLDOWN_SECONDS]
    );

    return {
      expired: true,
      recheckMs: 0,
      orderId,
      orderReady: Boolean(order && order.status === 'READY' && order.rider_id === null),
    };
  });

  if (outcome.recheckMs > 0) {
    await enqueueOfferExpiry(offerId, '', outcome.recheckMs).catch(() => {});
    return false;
  }

  if (outcome.expired && outcome.orderId && outcome.orderReady) {
    await enqueueOrderDispatch(outcome.orderId);
  }

  return outcome.expired;
}

export async function processCapacityFreed(): Promise<number> {
  const res = await pool.query<{ id: string }>(
    `SELECT o.id
     FROM orders o
     WHERE o.status = 'READY'
       AND o.rider_id IS NULL
       AND NOT EXISTS (
         SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'PENDING'
       )
     ORDER BY o.ready_at ASC NULLS LAST, o.placed_at ASC
     LIMIT 25`
  );

  if (res.rows.length === 0) {
    await redis.del('dispatch:waiting_count');
    return 0;
  }

  await redis.set('dispatch:waiting_count', String(res.rows.length), 'EX', 30);
  for (const row of res.rows) {
    await enqueueOrderDispatch(row.id);
  }
  return res.rows.length;
}

export async function runDispatchSweeperTick(): Promise<void> {
  // 1. Remove riders silent for > 60s
  await sweepOfflineRiders();

  // 2. Recover expired PENDING offers
  const expiredRes = await pool.query<{ id: string }>(
    `SELECT id
     FROM offers
     WHERE status = 'PENDING' AND expires_at <= now()
     LIMIT 100`
  );
  for (const row of expiredRes.rows) {
    await expireOffer(row.id);
  }

  // 3. Recover READY orders with no PENDING offer and no rider
  const readyRes = await pool.query<{ id: string }>(
    `SELECT o.id
     FROM orders o
     WHERE o.status = 'READY'
       AND o.rider_id IS NULL
       AND (o.last_dispatch_at IS NULL OR o.last_dispatch_at <= now() - interval '3 seconds')
       AND NOT EXISTS (
         SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'PENDING'
       )
     ORDER BY o.ready_at ASC NULLS LAST
     LIMIT 100`
  );

  if (readyRes.rows.length > 0) {
    await redis.set('dispatch:waiting_count', String(readyRes.rows.length), 'EX', 30);
    for (const row of readyRes.rows) {
      await enqueueOrderDispatch(row.id);
    }
  } else {
    await redis.del('dispatch:waiting_count');
  }
}

export interface DispatchRuntime {
  worker: Worker;
  stop: () => Promise<void>;
}

export function startDispatchWorker(options?: {
  sweeperIntervalMs?: number;
  concurrency?: number;
}): DispatchRuntime {
  const workerConn = createBullConnection();
  const worker = new Worker(
    DISPATCH_QUEUE_NAME,
    async (job: Job) => {
      if (job.name === 'dispatch-order') {
        const data = job.data as DispatchOrderJob;
        await dispatchOrder(data.orderId);
      } else if (job.name === 'expire-offer') {
        const data = job.data as ExpireOfferJob;
        await expireOffer(data.offerId);
      } else if (job.name === 'capacity-freed') {
        const _data = job.data as CapacityFreedJob;
        await processCapacityFreed();
      }
    },
    {
      connection: workerConn,
      concurrency: options?.concurrency ?? 10,
    }
  );

  const sweeperIntervalMs = options?.sweeperIntervalMs ?? 2000;
  let sweeping = false;
  const timer = setInterval(async () => {
    if (sweeping) return;
    sweeping = true;
    try {
      await runDispatchSweeperTick();
    } catch {
      // ignore transient sweeper errors
    } finally {
      sweeping = false;
    }
  }, sweeperIntervalMs);

  return {
    worker,
    stop: async () => {
      clearInterval(timer);
      await worker.close();
      await workerConn.quit().catch(() => {});
    },
  };
}
