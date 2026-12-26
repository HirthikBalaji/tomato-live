import { config } from '../../config';
import { pool, withTxRetry } from '../../db/pool';
import { AppError } from '../../errors';
import { redis } from '../../redis/client';
import {
  enqueueCapacityFreed,
  enqueueOfferExpiry,
  enqueueOrderDispatch,
} from '../dispatch/dispatch.queue';
import { publishOpsEventAsync } from '../ops/ops.events';
import {
  computeEtaSeconds,
  updateRiderSpeedAndGet,
} from '../tracking/eta.service';
import {
  getGeoCellCoords,
  getRiderActiveZonesSetKey,
  getRiderGeoKey,
  getRiderGeoPosition,
  getRiderLastSeenKey,
  getRiderZoneGeoKey,
  getRiderZoneMapKey,
  orderTrackMetaKey,
  publishTrackingEvent,
  RIDER_GEO_DEMO_KEY,
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_DEMO_KEY,
  RIDER_LAST_SEEN_KEY,
  riderOrdersKey,
  setRiderOrderTracking,
} from '../tracking/pubsub';

export async function pingRiderLocation(
  riderId: string,
  lat: number,
  lng: number,
  isDemo = false
): Promise<{ ok: true; timestamp: string }> {
  const nowMs = Date.now();
  const timestamp = new Date(nowMs).toISOString();
  const { cellId } = getGeoCellCoords(lat, lng);
  const zoneKey = getRiderZoneGeoKey(cellId, isDemo);
  const zoneMapKey = getRiderZoneMapKey(isDemo);
  const activeZonesKey = getRiderActiveZonesSetKey(isDemo);
  const prevCell = await redis.hget(zoneMapKey, riderId);

  // Write ONLY to Redis: global + sharded zone GEOADD + last-seen ZSET. Zero Postgres writes per ping.
  const pipeline = redis.pipeline();
  pipeline.geoadd(getRiderGeoKey(isDemo), lng, lat, riderId);
  pipeline.geoadd(zoneKey, lng, lat, riderId);
  pipeline.sadd(activeZonesKey, cellId);
  pipeline.hset(zoneMapKey, riderId, cellId);
  if (prevCell && prevCell !== cellId) {
    pipeline.zrem(getRiderZoneGeoKey(prevCell, isDemo), riderId);
  }
  pipeline.zadd(getRiderLastSeenKey(isDemo), nowMs, riderId);
  await pipeline.exec();

  const smoothedSpeed = await updateRiderSpeedAndGet(riderId, lat, lng, nowMs);

  publishOpsEventAsync({
    type: 'rider_location',
    rider_id: riderId,
    lat,
    lng,
    timestamp,
  });

  // Recompute ETA for any active orders tracked in Redis for this rider
  const activeOrderIds = await redis.smembers(riderOrdersKey(riderId));
  for (const orderId of activeOrderIds) {
    const meta = await redis.hgetall(orderTrackMetaKey(orderId));
    if (!meta || !meta.status) continue;
    if (meta.status === 'DELIVERED' || meta.status === 'CANCELLED') continue;

    const etaSeconds = computeEtaSeconds(
      {
        status: meta.status,
        restaurant: {
          lat: Number(meta.restaurant_lat),
          lng: Number(meta.restaurant_lng),
        },
        delivery: {
          lat: Number(meta.delivery_lat),
          lng: Number(meta.delivery_lng),
        },
        riderLocation: { lat, lng },
        riderSpeedKmh: smoothedSpeed,
        prepSeconds: Number(meta.prep_seconds) || 300,
        acceptedAt: meta.accepted_at || null,
      },
      nowMs
    );

    await publishTrackingEvent({
      type: 'location',
      order_id: orderId,
      status: meta.status,
      eta_seconds: etaSeconds,
      rider_id: riderId,
      location: { lat, lng },
      timestamp,
    });

    redis
      .pipeline()
      .rpush(
        `order:breadcrumbs:${orderId}`,
        JSON.stringify({ rider_id: riderId, lat, lng, eta_seconds: etaSeconds, timestamp })
      )
      .ltrim(`order:breadcrumbs:${orderId}`, -120, -1)
      .expire(`order:breadcrumbs:${orderId}`, 86400)
      .exec()
      .catch(() => {});
  }

  return { ok: true, timestamp };
}

export async function getPendingRiderOffers(riderId: string) {
  const res = await pool.query<{ offer_id: string; order_id: string }>(
    `SELECT id AS offer_id, order_id
     FROM offers
     WHERE rider_id = $1
       AND status = 'PENDING'
       AND expires_at > now()
     ORDER BY created_at ASC`,
    [riderId]
  );

  return { offers: res.rows };
}

export async function acceptRiderOffer(riderId: string, offerId: string) {
  let expiredOfferToResolve: { offerId: string; orderId: string } | null = null;

  try {
    const result = await withTxRetry(async (client) => {
      const lookupRes = await client.query<{ order_id: string }>(
        `SELECT order_id FROM offers WHERE id = $1`,
        [offerId]
      );
      if (lookupRes.rowCount === 0) {
        throw new AppError(404, 'OFFER_NOT_FOUND', 'Offer not found');
      }
      const orderId = lookupRes.rows[0].order_id;

      // Consistent lock order: orders -> offers -> riders
      const orderRes = await client.query<{
        id: string;
        status: string;
        rider_id: string | null;
        is_demo: boolean;
        delivery_lat: number;
        delivery_lng: number;
        prep_seconds: number;
        accepted_at: Date | null;
        restaurant_lat: number;
        restaurant_lng: number;
      }>(
        `SELECT o.id, o.status, o.rider_id, o.is_demo, o.delivery_lat, o.delivery_lng,
                o.prep_seconds, o.accepted_at, r.lat AS restaurant_lat, r.lng AS restaurant_lng
         FROM orders o
         JOIN restaurants r ON r.id = o.restaurant_id
         WHERE o.id = $1
         FOR UPDATE OF o`,
        [orderId]
      );
      const order = orderRes.rows[0];
      if (!order) {
        throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
      }

      const offerRes = await client.query<{
        id: string;
        order_id: string;
        rider_id: string;
        status: string;
        expires_at: Date;
        is_expired: boolean;
      }>(
        `SELECT id, order_id, rider_id, status, expires_at, (expires_at <= now()) AS is_expired
         FROM offers
         WHERE id = $1
         FOR UPDATE`,
        [offerId]
      );
      const offer = offerRes.rows[0];
      if (!offer) {
        throw new AppError(404, 'OFFER_NOT_FOUND', 'Offer not found');
      }

      if (offer.rider_id !== riderId) {
        throw new AppError(
          409,
          'OFFER_NOT_OWNED',
          'Offer does not belong to this rider'
        );
      }

      // Repeat accept by winner is idempotent and returns 200
      if (offer.status === 'ACCEPTED' && order.rider_id === riderId) {
        return {
          offer_id: offer.id,
          order_id: order.id,
          status: 'ACCEPTED' as const,
          rider_id: riderId,
          order,
          alreadyAccepted: true,
        };
      }

      if (offer.status === 'EXPIRED' || (offer.status === 'PENDING' && offer.is_expired)) {
        if (offer.status === 'PENDING') {
          expiredOfferToResolve = { offerId: offer.id, orderId: order.id };
        }
        throw new AppError(409, 'OFFER_EXPIRED', 'Offer has expired');
      }

      if (offer.status !== 'PENDING') {
        throw new AppError(
          409,
          'OFFER_NOT_PENDING',
          `Offer cannot be accepted in status ${offer.status}`
        );
      }

      if (order.status !== 'READY' || order.rider_id !== null) {
        throw new AppError(
          409,
          'ORDER_UNAVAILABLE',
          `Order is no longer available for assignment (status=${order.status})`
        );
      }

      const updOffer = await client.query<{ id: string }>(
        `UPDATE offers
         SET status = 'ACCEPTED', accepted_at = now()
         WHERE id = $1 AND rider_id = $2 AND status = 'PENDING' AND expires_at > now()
         RETURNING id`,
        [offer.id, riderId]
      );
      if (updOffer.rowCount === 0) {
        throw new AppError(409, 'OFFER_EXPIRED', 'Offer has expired or is no longer pending');
      }

      const updOrder = await client.query<{ id: string }>(
        `UPDATE orders
         SET rider_id = $1, assigned_at = now(), updated_at = now()
         WHERE id = $2 AND status = 'READY' AND rider_id IS NULL
         RETURNING id`,
        [riderId, order.id]
      );
      if (updOrder.rowCount === 0) {
        throw new AppError(
          409,
          'ORDER_UNAVAILABLE',
          'Order was already assigned or cancelled'
        );
      }

      await client.query(
        `INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, metadata)
         VALUES ($1, 'READY', 'READY', $2, 'rider', $3::jsonb)`,
        [
          order.id,
          riderId,
          JSON.stringify({ event: 'offer_accepted', offer_id: offer.id }),
        ]
      );

      return {
        offer_id: offer.id,
        order_id: order.id,
        status: 'ACCEPTED' as const,
        rider_id: riderId,
        order,
        alreadyAccepted: false,
      };
    });

    if (!result.alreadyAccepted) {
      const riderLoc = await getRiderGeoPosition(riderId, result.order.is_demo);

      const eta = computeEtaSeconds({
        status: 'READY',
        restaurant: {
          lat: result.order.restaurant_lat,
          lng: result.order.restaurant_lng,
        },
        delivery: {
          lat: result.order.delivery_lat,
          lng: result.order.delivery_lng,
        },
        riderLocation: riderLoc,
        prepSeconds: result.order.prep_seconds,
        acceptedAt: result.order.accepted_at,
      });

      await pool.query(`UPDATE orders SET eta_seconds = $1 WHERE id = $2`, [
        eta,
        result.order_id,
      ]);

      await setRiderOrderTracking(riderId, {
        order_id: result.order_id,
        status: 'READY',
        restaurant_lat: result.order.restaurant_lat,
        restaurant_lng: result.order.restaurant_lng,
        delivery_lat: result.order.delivery_lat,
        delivery_lng: result.order.delivery_lng,
        prep_seconds: result.order.prep_seconds,
        accepted_at: result.order.accepted_at
          ? result.order.accepted_at.toISOString()
          : new Date().toISOString(),
      });

      await publishTrackingEvent({
        type: 'status',
        order_id: result.order_id,
        status: 'READY',
        eta_seconds: eta,
        rider_id: riderId,
        location: riderLoc,
        timestamp: new Date().toISOString(),
      });

      const ts = new Date().toISOString();
      publishOpsEventAsync({
        type: 'offer_event',
        kind: 'accept',
        offer_id: result.offer_id,
        order_id: result.order_id,
        rider_id: riderId,
        timestamp: ts,
      });
      publishOpsEventAsync({
        type: 'order_status',
        order_id: result.order_id,
        status: 'READY',
        rider_id: riderId,
        restaurant_lat: result.order.restaurant_lat,
        restaurant_lng: result.order.restaurant_lng,
        delivery_lat: result.order.delivery_lat,
        delivery_lng: result.order.delivery_lng,
        eta_seconds: eta,
        timestamp: ts,
      });
    }

    return {
      offer_id: result.offer_id,
      order_id: result.order_id,
      status: result.status,
      rider_id: result.rider_id,
    };
  } catch (err) {
    const toResolve = expiredOfferToResolve as { offerId: string; orderId: string } | null;
    if (toResolve) {
      enqueueOfferExpiry(
        toResolve.offerId,
        toResolve.orderId,
        0
      ).catch(() => {});
    }
    throw err;
  }
}

export async function rejectRiderOffer(
  riderId: string,
  offerId: string,
  reason?: string
) {
  const result = await withTxRetry(async (client) => {
    const lookupRes = await client.query<{ order_id: string }>(
      `SELECT order_id FROM offers WHERE id = $1`,
      [offerId]
    );
    if (lookupRes.rowCount === 0) {
      throw new AppError(404, 'OFFER_NOT_FOUND', 'Offer not found');
    }
    const orderId = lookupRes.rows[0].order_id;

    // Consistent lock order: orders -> offers -> riders
    const orderRes = await client.query<{ id: string; status: string }>(
      `SELECT id, status FROM orders WHERE id = $1 FOR UPDATE`,
      [orderId]
    );
    if (orderRes.rowCount === 0) {
      throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
    }

    const offerRes = await client.query<{
      id: string;
      order_id: string;
      rider_id: string;
      status: string;
      capacity_released: boolean;
      is_expired: boolean;
    }>(
      `SELECT id, order_id, rider_id, status, capacity_released, (expires_at <= now()) AS is_expired
       FROM offers
       WHERE id = $1
       FOR UPDATE`,
      [offerId]
    );
    const offer = offerRes.rows[0];
    if (!offer) {
      throw new AppError(404, 'OFFER_NOT_FOUND', 'Offer not found');
    }
    if (offer.rider_id !== riderId) {
      throw new AppError(
        409,
        'OFFER_NOT_OWNED',
        'Offer does not belong to this rider'
      );
    }
    if (offer.status === 'EXPIRED' || (offer.status === 'PENDING' && offer.is_expired)) {
      throw new AppError(409, 'OFFER_EXPIRED', 'Offer has expired');
    }
    if (offer.status !== 'PENDING') {
      throw new AppError(
        409,
        'OFFER_NOT_PENDING',
        `Offer cannot be rejected in status ${offer.status}`
      );
    }

    await client.query(
      `UPDATE offers
       SET status = 'EXPIRED',
           capacity_released = true,
           resolved_at = COALESCE(resolved_at, now())
       WHERE id = $1`,
      [offer.id]
    );

    if (!offer.capacity_released) {
      await client.query(
        `UPDATE riders SET load = load - 1 WHERE id = $1`,
        [riderId]
      );
    }

    await client.query(
      `INSERT INTO dispatch_exclusions (order_id, rider_id, excluded_until)
       VALUES ($1, $2, now() + ($3 * interval '1 second'))
       ON CONFLICT (order_id, rider_id)
       DO UPDATE SET excluded_until = EXCLUDED.excluded_until`,
      [orderId, riderId, config.EXCLUSION_COOLDOWN_SECONDS]
    );

    await client.query(
      `INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, metadata)
       VALUES ($1, $2, $2, $3, 'rider', $4::jsonb)`,
      [
        orderId,
        orderRes.rows[0].status,
        riderId,
        JSON.stringify({
          event: 'offer_rejected',
          offer_id: offer.id,
          reason: reason ?? null,
        }),
      ]
    );

    return {
      ok: true as const,
      offer_id: offer.id,
      order_id: orderId,
      status: 'EXPIRED' as const,
      releasedCapacity: !offer.capacity_released,
    };
  });

  publishOpsEventAsync({
    type: 'offer_event',
    kind: 'expiry',
    rejected: true,
    offer_id: result.offer_id,
    order_id: result.order_id,
    rider_id: riderId,
    timestamp: new Date().toISOString(),
  });

  await enqueueOrderDispatch(result.order_id);
  if (result.releasedCapacity) {
    await enqueueCapacityFreed(riderId);
  }

  return {
    ok: result.ok,
    offer_id: result.offer_id,
    order_id: result.order_id,
    status: result.status,
  };
}

export type RiderAvailability = 'AVAILABLE' | 'ON_BREAK' | 'OFFLINE';

export async function setRiderAvailability(
  riderId: string,
  availability: RiderAvailability,
  isDemo = false
): Promise<{
  rider_id: string;
  availability: RiderAvailability;
  load: number;
  capacity: number;
}> {
  const res = await pool.query<{
    id: string;
    availability: RiderAvailability;
    load: number;
    capacity: number;
  }>(
    `UPDATE riders
     SET availability = $1
     WHERE id = $2
     RETURNING id, availability, load, capacity`,
    [availability, riderId]
  );

  if (res.rowCount === 0) {
    throw new AppError(404, 'RIDER_NOT_FOUND', 'Rider not found');
  }

  const row = res.rows[0];
  if (availability === 'OFFLINE') {
    const zoneMapKey = getRiderZoneMapKey(isDemo);
    const prevCell = await redis.hget(zoneMapKey, riderId);
    const pipeline = redis.pipeline();
    pipeline.zrem(getRiderGeoKey(isDemo), riderId);
    pipeline.zrem(getRiderLastSeenKey(isDemo), riderId);
    pipeline.hdel(zoneMapKey, riderId);
    if (prevCell) {
      pipeline.zrem(getRiderZoneGeoKey(prevCell, isDemo), riderId);
    }
    await pipeline.exec();
  } else if (availability === 'AVAILABLE' && row.load < row.capacity) {
    await enqueueCapacityFreed(riderId);
  }

  publishOpsEventAsync({
    type: 'rider_availability',
    rider_id: riderId,
    availability,
    timestamp: new Date().toISOString(),
  });

  return {
    rider_id: row.id,
    availability: row.availability,
    load: row.load,
    capacity: row.capacity,
  };
}

async function sweepKeyPair(
  geoKey: string,
  lastSeenKey: string,
  cutoff: number,
  isDemo: boolean
): Promise<number> {
  const staleRiders = await redis.zrangebyscore(lastSeenKey, '-inf', cutoff);
  if (staleRiders.length === 0) return 0;

  const zoneMapKey = getRiderZoneMapKey(isDemo);
  const cells = await redis.hmget(zoneMapKey, ...staleRiders);

  const pipeline = redis.pipeline();
  pipeline.zrem(geoKey, ...staleRiders);
  pipeline.zrem(lastSeenKey, ...staleRiders);
  pipeline.hdel(zoneMapKey, ...staleRiders);
  for (let i = 0; i < staleRiders.length; i++) {
    const c = cells[i];
    if (c) {
      pipeline.zrem(getRiderZoneGeoKey(c, isDemo), staleRiders[i]);
    }
  }
  await pipeline.exec();
  return staleRiders.length;
}

export async function sweepOfflineRiders(): Promise<number> {
  const cutoff = Date.now() - config.RIDER_OFFLINE_SECONDS * 1000;
  const [realCount, demoCount] = await Promise.all([
    sweepKeyPair(RIDER_GEO_KEY, RIDER_LAST_SEEN_KEY, cutoff, false),
    sweepKeyPair(RIDER_GEO_DEMO_KEY, RIDER_LAST_SEEN_DEMO_KEY, cutoff, true),
  ]);
  return realCount + demoCount;
}
