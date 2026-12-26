import { Worker, Job } from 'bullmq';
import { config, getOfferTtlMs } from '../../config';
import { pool, withTxRetry } from '../../db/pool';
import { createBullConnection, redis } from '../../redis/client';
import {
  DispatchTraceCandidate,
  publishOpsEventAsync,
  recordDispatchTraceAsync,
} from '../ops/ops.events';
import { sweepOfflineRiders } from '../riders/riders.service';
import { haversineMeters, LatLng } from '../tracking/eta.service';
import {
  getNeighborGeoZoneKeys,
  getRiderGeoKey,
  getRiderLastSeenKey,
} from '../tracking/pubsub';
import {
  CapacityFreedJob,
  DISPATCH_QUEUE_NAME,
  DispatchOrderJob,
  enqueueOfferExpiry,
  enqueueOrderDispatch,
  ExpireOfferJob,
  JitReadyJob,
} from './dispatch.queue';
import { sweepUnpaidOrders, transitionOrderStatus } from '../orders/orders.service';

const BATCH_MAX_PICKUP_METERS = 1500;
const BATCH_MAX_DROP_METERS = 2000;
const BATCH_MAX_DETOUR_METERS = 2500;
const BATCH_MAX_FRESHNESS_ELAPSED_SECONDS = 1200;
const BATCH_MAX_SECOND_PICKUP_PREP_SECONDS = 600;

export interface BatchEvaluation {
  compatible: boolean;
  sequence: 'combined_pickup' | 'drop_then_pickup' | null;
  detourMeters: number;
  reason?: 'distance_exceeded' | 'detour_exceeded' | 'freshness_penalty';
}

export function evaluateBatchCandidate(
  existingPickup: LatLng,
  existingDrop: LatLng,
  newPickup: LatLng,
  newDrop: LatLng,
  options?: {
    existingPickedUp?: boolean;
    existingElapsedSeconds?: number;
    newPrepSeconds?: number;
  }
): BatchEvaluation {
  const pickupDist = haversineMeters(existingPickup, newPickup);
  const dropDist = haversineMeters(existingDrop, newDrop);
  if (pickupDist > BATCH_MAX_PICKUP_METERS || dropDist > BATCH_MAX_DROP_METERS) {
    return {
      compatible: false,
      sequence: null,
      detourMeters: Infinity,
      reason: 'distance_exceeded',
    };
  }

  if (
    options?.existingPickedUp &&
    ((options.existingElapsedSeconds ?? 0) > BATCH_MAX_FRESHNESS_ELAPSED_SECONDS ||
      (options.newPrepSeconds ?? 0) > BATCH_MAX_SECOND_PICKUP_PREP_SECONDS)
  ) {
    return {
      compatible: false,
      sequence: null,
      detourMeters: Infinity,
      reason: 'freshness_penalty',
    };
  }

  const directExisting = haversineMeters(existingPickup, existingDrop);
  const directNew = haversineMeters(newPickup, newDrop);
  const separateDist = directExisting + directNew;

  // Compare two valid multi-stop sequences:
  // 1) combined_pickup: P1 -> P2 -> D1 -> D2
  const seqCombined =
    pickupDist + haversineMeters(newPickup, existingDrop) + dropDist;
  // 2) drop_then_pickup: P1 -> D1 -> P2 -> D2
  const seqChained =
    directExisting + haversineMeters(existingDrop, newPickup) + directNew;

  const sequence = seqCombined <= seqChained ? 'combined_pickup' : 'drop_then_pickup';
  const bestDist = Math.min(seqCombined, seqChained);
  const detourMeters = Math.round(bestDist - separateDist);

  if (detourMeters > BATCH_MAX_DETOUR_METERS) {
    return {
      compatible: false,
      sequence,
      detourMeters,
      reason: 'detour_exceeded',
    };
  }

  return { compatible: true, sequence, detourMeters };
}

export function isBatchCompatible(
  existingPickup: LatLng,
  existingDrop: LatLng,
  newPickup: LatLng,
  newDrop: LatLng
): boolean {
  return evaluateBatchCandidate(existingPickup, existingDrop, newPickup, newDrop)
    .compatible;
}

export async function isSurgeCondition(
  onlineRiderIds: string[],
  isDemo = false
): Promise<boolean> {
  const waitingRes = await pool.query<{ cnt: string }>(
    `SELECT count(*)::text AS cnt
     FROM orders o
     WHERE o.status = 'READY'
       AND o.rider_id IS NULL
       AND o.is_demo = $1
       AND NOT EXISTS (
         SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'PENDING'
       )`,
    [isDemo]
  );
  const waitingCount = Number(waitingRes.rows[0]?.cnt ?? 0);
  if (waitingCount === 0) return false;

  if (onlineRiderIds.length === 0) return true;

  const freeRes = await pool.query<{ cnt: string }>(
    `SELECT count(*)::text AS cnt
     FROM riders
     WHERE id = ANY($1::uuid[]) AND is_demo = $2 AND load < capacity`,
    [onlineRiderIds, isDemo]
  );
  const freeRiders = Number(freeRes.rows[0]?.cnt ?? 0);
  return waitingCount > freeRiders;
}

interface NearbyGeoRider {
  riderId: string;
  distMeters: number;
  online: boolean;
}

export async function findNearbyRidersSharded(
  lat: number,
  lng: number,
  radiusMeters: number,
  isDemo = false
): Promise<Array<[string, string]>> {
  const zoneKeys = getNeighborGeoZoneKeys(lat, lng, radiusMeters, isDemo);
  const pipeline = redis.pipeline();
  for (const zk of zoneKeys) {
    pipeline.geosearch(
      zk,
      'FROMLONLAT',
      lng,
      lat,
      'BYRADIUS',
      radiusMeters,
      'm',
      'ASC',
      'WITHDIST'
    );
  }
  const results = await pipeline.exec();
  const seen = new Map<string, number>();
  if (results) {
    for (const entry of results) {
      if (entry[0] || !Array.isArray(entry[1])) continue;
      for (const item of entry[1] as Array<[string, string]>) {
        const id = item[0];
        const dist = Number(item[1]) || 0;
        const prev = seen.get(id);
        if (prev === undefined || dist < prev) {
          seen.set(id, dist);
        }
      }
    }
  }
  return Array.from(seen.entries())
    .sort((a, b) => a[1] - b[1])
    .map(([id, dist]) => [id, String(dist)]);
}

async function findNearbyRidersWithStatus(
  lat: number,
  lng: number,
  radiusMeters: number,
  isDemo = false
): Promise<NearbyGeoRider[]> {
  const geoKey = getRiderGeoKey(isDemo);
  const lastSeenKey = getRiderLastSeenKey(isDemo);
  const raw = config.DISPATCH_USE_ZONE_SHARDING
    ? await findNearbyRidersSharded(lat, lng, radiusMeters, isDemo)
    : ((await redis.geosearch(
        geoKey,
        'FROMLONLAT',
        lng,
        lat,
        'BYRADIUS',
        radiusMeters,
        'm',
        'ASC',
        'WITHDIST'
      )) as Array<[string, string]>);

  if (!raw || raw.length === 0) return [];

  const cutoffMs = Date.now() - config.RIDER_OFFLINE_SECONDS * 1000;
  const pipeline = redis.pipeline();
  for (const [riderId] of raw) {
    pipeline.zscore(lastSeenKey, riderId);
  }
  const scores = await pipeline.exec();

  const out: NearbyGeoRider[] = [];
  for (let i = 0; i < raw.length; i++) {
    const riderId = raw[i][0];
    const distMeters = Number(raw[i][1]) || 0;
    const scoreRes = scores?.[i];
    const scoreStr = scoreRes && !scoreRes[0] ? (scoreRes[1] as string | null) : null;
    const online = scoreStr !== null && Number(scoreStr) >= cutoffMs;
    out.push({ riderId, distMeters, online });
  }
  return out;
}

async function rankCandidatesWithTrace(
  nearbyRiders: NearbyGeoRider[],
  excludedSet: Set<string>,
  orderPickup: LatLng,
  orderDrop: LatLng,
  isDemo = false,
  newPrepSeconds = 0
): Promise<{
  candidates: string[];
  riderMetaMap: Map<string, { load: number; capacity: number }>;
  preSkipReasons: Map<string, DispatchTraceCandidate['reason']>;
}> {
  const preSkipReasons = new Map<string, DispatchTraceCandidate['reason']>();
  const eligibleGeoIds: string[] = [];

  for (const r of nearbyRiders) {
    if (!r.online) {
      preSkipReasons.set(r.riderId, 'offline');
      continue;
    }
    if (excludedSet.has(r.riderId)) {
      preSkipReasons.set(r.riderId, 'excluded');
      continue;
    }
    eligibleGeoIds.push(r.riderId);
  }

  if (eligibleGeoIds.length === 0) {
    return { candidates: [], riderMetaMap: new Map(), preSkipReasons };
  }

  const ridersRes = await pool.query<{
    id: string;
    load: number;
    capacity: number;
    availability: string;
  }>(
    `SELECT id, load, capacity, availability
     FROM riders
     WHERE id = ANY($1::uuid[]) AND is_demo = $2`,
    [eligibleGeoIds, isDemo]
  );

  const riderMetaMap = new Map(
    ridersRes.rows.map((r) => [
      r.id,
      { load: r.load, capacity: r.capacity, availability: r.availability },
    ])
  );
  const loadedIds = ridersRes.rows
    .filter((r) => r.load > 0 && r.load < r.capacity)
    .map((r) => r.id);

  const activeByRider = new Map<
    string,
    Array<{
      pickup: LatLng;
      drop: LatLng;
      pickedUp: boolean;
      elapsedSeconds: number;
    }>
  >();

  if (loadedIds.length > 0) {
    const activeRes = await pool.query<{
      rider_id: string;
      r_lat: number;
      r_lng: number;
      d_lat: number;
      d_lng: number;
      order_status: string;
      picked_up_at: Date | null;
      ready_at: Date | null;
    }>(
      `SELECT f.rider_id, rest.lat AS r_lat, rest.lng AS r_lng,
              o.delivery_lat AS d_lat, o.delivery_lng AS d_lng,
              o.status AS order_status, o.picked_up_at, o.ready_at
       FROM offers f
       JOIN orders o ON o.id = f.order_id
       JOIN restaurants rest ON rest.id = o.restaurant_id
       WHERE f.rider_id = ANY($1::uuid[])
         AND (f.status = 'PENDING' OR (f.status = 'ACCEPTED' AND o.status IN ('READY', 'PICKED_UP')))`,
      [loadedIds]
    );

    const nowMs = Date.now();
    for (const row of activeRes.rows) {
      const list = activeByRider.get(row.rider_id) ?? [];
      const refTime = row.picked_up_at ?? row.ready_at;
      const elapsedSeconds = refTime
        ? Math.max(0, (nowMs - refTime.getTime()) / 1000)
        : 0;
      list.push({
        pickup: { lat: row.r_lat, lng: row.r_lng },
        drop: { lat: row.d_lat, lng: row.d_lng },
        pickedUp: row.order_status === 'PICKED_UP',
        elapsedSeconds,
      });
      activeByRider.set(row.rider_id, list);
    }
  }

  const idleTier: string[] = [];
  const batchTierWithDetour: Array<{ riderId: string; detourMeters: number }> = [];

  for (const rid of eligibleGeoIds) {
    const rider = riderMetaMap.get(rid);
    if (!rider) {
      preSkipReasons.set(rid, 'offline');
      continue;
    }
    if (rider.availability === 'OFFLINE') {
      preSkipReasons.set(rid, 'offline');
      continue;
    }
    if (rider.availability === 'ON_BREAK') {
      preSkipReasons.set(rid, 'on_break');
      continue;
    }
    if (rider.load >= rider.capacity) {
      preSkipReasons.set(rid, 'at_capacity');
      continue;
    }
    if (rider.load === 0) {
      idleTier.push(rid);
      continue;
    }

    const activeOrders = activeByRider.get(rid) ?? [];
    if (activeOrders.length === 0) {
      preSkipReasons.set(rid, 'not_batch_compatible');
      continue;
    }

    let maxDetour = 0;
    let compatible = true;
    for (const ao of activeOrders) {
      const ev = evaluateBatchCandidate(ao.pickup, ao.drop, orderPickup, orderDrop, {
        existingPickedUp: ao.pickedUp,
        existingElapsedSeconds: ao.elapsedSeconds,
        newPrepSeconds,
      });
      if (!ev.compatible) {
        compatible = false;
        break;
      }
      maxDetour = Math.max(maxDetour, ev.detourMeters);
    }

    if (compatible) {
      batchTierWithDetour.push({ riderId: rid, detourMeters: maxDetour });
    } else {
      preSkipReasons.set(rid, 'not_batch_compatible');
    }
  }

  batchTierWithDetour.sort((a, b) => a.detourMeters - b.detourMeters);
  return {
    candidates: [...idleTier, ...batchTierWithDetour.map((b) => b.riderId)],
    riderMetaMap,
    preSkipReasons,
  };
}

export async function findNearbyOnlineRiders(
  lat: number,
  lng: number,
  radiusMeters: number,
  isDemo = false
): Promise<string[]> {
  const rows = await findNearbyRidersWithStatus(lat, lng, radiusMeters, isDemo);
  return rows.filter((r) => r.online).map((r) => r.riderId);
}

export async function dispatchOrder(orderId: string): Promise<string | null> {
  const orderRes = await pool.query<{
    id: string;
    status: string;
    rider_id: string | null;
    is_demo: boolean;
    dispatch_attempts: number;
    prep_seconds: number;
    delivery_lat: number;
    delivery_lng: number;
    restaurant_lat: number;
    restaurant_lng: number;
  }>(
    `SELECT o.id, o.status, o.rider_id, o.is_demo, o.dispatch_attempts, o.prep_seconds,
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

  const isDemo = orderInfo.is_demo;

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
  const normalRaw = await findNearbyRidersWithStatus(
    orderInfo.restaurant_lat,
    orderInfo.restaurant_lng,
    config.DISPATCH_RADIUS_METERS,
    isDemo
  );
  const normalOnlineIds = normalRaw.filter((r) => r.online).map((r) => r.riderId);
  const surge = await isSurgeCondition(normalOnlineIds, isDemo);
  const searchRadius = surge
    ? config.DISPATCH_SURGE_RADIUS_METERS
    : config.DISPATCH_RADIUS_METERS;

  const nearbyRaw =
    searchRadius === config.DISPATCH_RADIUS_METERS
      ? normalRaw
      : await findNearbyRidersWithStatus(
          orderInfo.restaurant_lat,
          orderInfo.restaurant_lng,
          searchRadius,
          isDemo
        );

  const { candidates, riderMetaMap, preSkipReasons } =
    await rankCandidatesWithTrace(
      nearbyRaw,
      excludedSet,
      { lat: orderInfo.restaurant_lat, lng: orderInfo.restaurant_lng },
      { lat: orderInfo.delivery_lat, lng: orderInfo.delivery_lng },
      isDemo,
      orderInfo.prep_seconds
    );
  const ttlMs = getOfferTtlMs();
  const ttlSeconds = ttlMs / 1000;

  let createdOffer: { id: string; riderId: string } | null = null;
  const raceSkippedIds = new Set<string>();
  let skippedTrace = false;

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
          return { offer: null, skippedAll: true };
        }

        const pendingRes = await client.query(
          `SELECT 1 FROM offers WHERE order_id = $1 AND status = 'PENDING'`,
          [orderId]
        );
        if ((pendingRes.rowCount ?? 0) > 0) {
          return { offer: null, skippedAll: true };
        }

        for (const riderId of candidates) {
          const reserveRes = await client.query<{ id: string }>(
            `UPDATE riders
             SET load = load + 1
             WHERE id = $1
               AND is_demo = $2
               AND load < capacity
               AND availability = 'AVAILABLE'
             RETURNING id`,
            [riderId, isDemo]
          );
          if (reserveRes.rowCount === 0) {
            raceSkippedIds.add(riderId);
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
            skippedAll: false,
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
        return { offer: null, skippedAll: false };
      });

      createdOffer = txOut.offer;
      skippedTrace = txOut.skippedAll;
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
  }

  if (!skippedTrace) {
    const traceCandidates: DispatchTraceCandidate[] = nearbyRaw
      .slice(0, 50)
      .map((geo) => {
        const meta = riderMetaMap.get(geo.riderId);
        if (createdOffer && createdOffer.riderId === geo.riderId) {
          return {
            rider_id: geo.riderId,
            distance_m: Math.round(geo.distMeters),
            load: meta?.load ?? null,
            capacity: meta?.capacity ?? null,
            outcome: 'chosen',
            reason: 'chosen',
          };
        }
        let reason: DispatchTraceCandidate['reason'] =
          preSkipReasons.get(geo.riderId) ?? 'lower_priority';
        if (raceSkippedIds.has(geo.riderId)) {
          reason = 'capacity_race';
        }
        return {
          rider_id: geo.riderId,
          distance_m: Math.round(geo.distMeters),
          load: meta?.load ?? null,
          capacity: meta?.capacity ?? null,
          outcome: 'skipped',
          reason,
        };
      });

    recordDispatchTraceAsync(orderId, {
      timestamp: new Date().toISOString(),
      surge,
      radius_m: searchRadius,
      chosen_rider_id: createdOffer?.riderId ?? null,
      offer_id: createdOffer?.id ?? null,
      candidates: traceCandidates,
    });
  }

  if (createdOffer) {
    publishOpsEventAsync({
      type: 'offer_event',
      kind: 'offer',
      offer_id: createdOffer.id,
      order_id: orderId,
      rider_id: createdOffer.riderId,
      timestamp: new Date().toISOString(),
    });
    await enqueueOfferExpiry(createdOffer.id, orderId, ttlMs + 100);
    return createdOffer.id;
  }

  // Sweeper is the sole retry loop when no rider is available; do not self re-enqueue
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
      riderId: offer.rider_id,
      orderReady: Boolean(order && order.status === 'READY' && order.rider_id === null),
    };
  });

  if (outcome.recheckMs > 0) {
    await enqueueOfferExpiry(offerId, '', outcome.recheckMs).catch(() => {});
    return false;
  }

  if (outcome.expired && outcome.orderId) {
    publishOpsEventAsync({
      type: 'offer_event',
      kind: 'expiry',
      offer_id: offerId,
      order_id: outcome.orderId,
      rider_id: outcome.riderId,
      timestamp: new Date().toISOString(),
    });
    if (outcome.orderReady) {
      await enqueueOrderDispatch(outcome.orderId);
    }
  }

  return outcome.expired;
}

export async function processCapacityFreed(riderId?: string): Promise<number> {
  let isDemoFilter: boolean | null = null;
  if (riderId) {
    const rRes = await pool.query<{ is_demo: boolean }>(
      `SELECT is_demo FROM riders WHERE id = $1`,
      [riderId]
    );
    if (rRes.rowCount && rRes.rowCount > 0) {
      isDemoFilter = rRes.rows[0].is_demo;
    }
  }

  const res = await pool.query<{ id: string }>(
    `SELECT o.id
     FROM orders o
     WHERE o.status = 'READY'
       AND o.rider_id IS NULL
       AND ($1::boolean IS NULL OR o.is_demo = $1)
       AND NOT EXISTS (
         SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'PENDING'
       )
     ORDER BY o.ready_at ASC NULLS LAST, o.placed_at ASC
     LIMIT 25`,
    [isDemoFilter]
  );

  for (const row of res.rows) {
    await enqueueOrderDispatch(row.id);
  }
  return res.rows.length;
}

export async function flushDispatchOutbox(): Promise<number> {
  const res = await pool.query<{ id: number; order_id: string }>(
    `SELECT ob.id, ob.order_id
     FROM dispatch_outbox ob
     JOIN orders o ON o.id = ob.order_id
     WHERE ob.dispatched_at IS NULL
       AND o.status = 'READY'
       AND o.rider_id IS NULL
     ORDER BY ob.id ASC
     LIMIT 100`
  );
  let flushed = 0;
  for (const row of res.rows) {
    await enqueueOrderDispatch(row.order_id);
    await pool.query(
      `UPDATE dispatch_outbox SET dispatched_at = now() WHERE id = $1`,
      [row.id]
    );
    flushed++;
  }
  return flushed;
}

export async function runDispatchSweeperTick(): Promise<void> {
  // 1. Remove riders silent for > 60s
  await sweepOfflineRiders();

  // 1b. Auto-cancel stale unpaid PLACED orders past TTL
  await sweepUnpaidOrders();

  // 1c. Flush any transactional outbox dispatch entries not yet acknowledged
  await flushDispatchOutbox();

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

  // 3. Recover READY orders with no PENDING offer and no rider (sole retry loop)
  const readyRes = await pool.query<{ id: string }>(
    `SELECT o.id
     FROM orders o
     WHERE o.status = 'READY'
       AND o.rider_id IS NULL
       AND (o.last_dispatch_at IS NULL OR o.last_dispatch_at <= now() - interval '3 seconds')
       AND NOT EXISTS (
         SELECT 1 FROM offers f WHERE f.order_id = o.id AND f.status = 'PENDING'
       )
     ORDER BY o.ready_at ASC NULLS LAST, o.placed_at ASC
     LIMIT 100`
  );

  for (const row of readyRes.rows) {
    await enqueueOrderDispatch(row.id);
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
        const data = job.data as CapacityFreedJob;
        await processCapacityFreed(data?.riderId);
      } else if (job.name === 'jit-ready') {
        const data = job.data as JitReadyJob;
        const rowRes = await pool.query<{ restaurant_id: string; status: string }>(
          `SELECT restaurant_id, status FROM orders WHERE id = $1`,
          [data.orderId]
        );
        const row = rowRes.rows[0];
        if (row && row.status === 'ACCEPTED') {
          await transitionOrderStatus({
            orderId: data.orderId,
            targetStatus: 'READY',
            actorId: row.restaurant_id,
            actorRole: 'restaurant',
            reason: 'jit_dispatch',
          }).catch(() => {});
        }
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
