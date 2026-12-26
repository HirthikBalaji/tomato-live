import crypto from 'node:crypto';
import { PoolClient } from 'pg';
import { config } from '../../config';
import { pool, withTxRetry } from '../../db/pool';
import { AppError } from '../../errors';
import { UserRole } from '../auth/auth.service';
import { enqueueCapacityFreed, enqueueJitReady, enqueueOrderDispatch } from '../dispatch/dispatch.queue';
import { publishOpsEventAsync } from '../ops/ops.events';
import { computeEtaSeconds, getRiderSpeedKmh } from '../tracking/eta.service';
import {
  clearRiderOrderTracking,
  getCachedOrderEta,
  getRiderGeoPosition,
  publishTrackingEvent,
  setRiderOrderTracking,
} from '../tracking/pubsub';

export type OrderStatus =
  | 'PLACED'
  | 'ACCEPTED'
  | 'READY'
  | 'PICKED_UP'
  | 'DELIVERED'
  | 'CANCELLED';

export interface OrderItem {
  name: string;
  quantity: number;
  unit_price: number;
}

export interface OrderRow {
  id: string;
  customer_id: string;
  restaurant_id: string;
  rider_id: string | null;
  is_demo: boolean;
  status: OrderStatus;
  payment_status: 'PENDING' | 'SUCCEEDED' | 'FAILED' | 'REFUNDED';
  items: OrderItem[];
  total: number;
  delivery_lat: number;
  delivery_lng: number;
  prep_seconds: number;
  jit_lead_seconds: number | null;
  jit_dispatch_at: Date | null;
  eta_seconds: number | null;
  placed_at: Date;
  paid_at: Date | null;
  accepted_at: Date | null;
  ready_at: Date | null;
  assigned_at: Date | null;
  picked_up_at: Date | null;
  delivered_at: Date | null;
  cancelled_at: Date | null;
  cancel_reason: string | null;
  updated_at: Date;
  restaurant_lat?: number;
  restaurant_lng?: number;
}

export function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((v) => canonicalJson(v)).join(',')}]`;
  }
  const obj = value as Record<string, unknown>;
  const keys = Object.keys(obj).sort();
  return `{${keys
    .filter((k) => obj[k] !== undefined)
    .map((k) => `${JSON.stringify(k)}:${canonicalJson(obj[k])}`)
    .join(',')}}`;
}

export function hashRequestBody(body: unknown): string {
  return crypto.createHash('sha256').update(canonicalJson(body)).digest('hex');
}

export function formatOrderResponse(row: OrderRow, liveEta?: number | null) {
  return {
    id: row.id,
    customer_id: row.customer_id,
    restaurant_id: row.restaurant_id,
    rider_id: row.rider_id,
    status: row.status,
    payment_status: row.payment_status,
    items: row.items,
    total: row.total,
    delivery_location: {
      lat: row.delivery_lat,
      lng: row.delivery_lng,
    },
    prep_seconds: row.prep_seconds,
    jit_lead_seconds: row.jit_lead_seconds ?? null,
    jit_dispatch_at: row.jit_dispatch_at ? row.jit_dispatch_at.toISOString() : null,
    eta_seconds: liveEta !== undefined ? liveEta : row.eta_seconds,
    placed_at: row.placed_at.toISOString(),
    paid_at: row.paid_at ? row.paid_at.toISOString() : null,
    accepted_at: row.accepted_at ? row.accepted_at.toISOString() : null,
    ready_at: row.ready_at ? row.ready_at.toISOString() : null,
    assigned_at: row.assigned_at ? row.assigned_at.toISOString() : null,
    picked_up_at: row.picked_up_at ? row.picked_up_at.toISOString() : null,
    delivered_at: row.delivered_at ? row.delivered_at.toISOString() : null,
    cancelled_at: row.cancelled_at ? row.cancelled_at.toISOString() : null,
    cancel_reason: row.cancel_reason,
  };
}

async function fetchOrderWithRestaurant(
  client: PoolClient,
  orderId: string,
  forUpdate = false
): Promise<OrderRow | null> {
  const lockClause = forUpdate ? 'FOR UPDATE OF o' : '';
  const res = await client.query<OrderRow>(
    `SELECT o.*, r.lat AS restaurant_lat, r.lng AS restaurant_lng
     FROM orders o
     JOIN restaurants r ON r.id = o.restaurant_id
     WHERE o.id = $1
     ${lockClause}`,
    [orderId]
  );
  return res.rows[0] ?? null;
}

export async function createOrderIdempotent(params: {
  customerId: string;
  idempotencyKey: string;
  rawBodyForHash: unknown;
  restaurantId: string;
  items: OrderItem[];
  deliveryLocation: { lat: number; lng: number };
  prepSeconds?: number;
  jitLeadSeconds?: number;
}) {
  const requestHash = hashRequestBody(params.rawBodyForHash);

  const txResult = await withTxRetry(async (client) => {
    const insIdem = await client.query<{ key: string }>(
      `INSERT INTO idempotency_keys (customer_id, key, request_hash)
       VALUES ($1, $2, $3)
       ON CONFLICT (customer_id, key) DO NOTHING
       RETURNING key`,
      [params.customerId, params.idempotencyKey, requestHash]
    );

    if (insIdem.rowCount === 0) {
      const existingRes = await client.query<{
        request_hash: string;
        order_id: string | null;
      }>(
        `SELECT request_hash, order_id
         FROM idempotency_keys
         WHERE customer_id = $1 AND key = $2`,
        [params.customerId, params.idempotencyKey]
      );
      const existing = existingRes.rows[0];
      if (!existing || existing.request_hash !== requestHash) {
        throw new AppError(
          409,
          'IDEMPOTENCY_CONFLICT',
          'Idempotency-Key was already used with a different request payload'
        );
      }
      if (!existing.order_id) {
        throw new AppError(
          409,
          'IDEMPOTENCY_CONFLICT',
          'Concurrent order creation did not complete'
        );
      }
      const existingOrder = await fetchOrderWithRestaurant(client, existing.order_id);
      if (!existingOrder) {
        throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
      }
      return { order: existingOrder, created: false };
    }

    const custRes = await client.query<{ is_demo: boolean }>(
      `SELECT is_demo FROM users WHERE id = $1`,
      [params.customerId]
    );
    const customerIsDemo = custRes.rows[0]?.is_demo ?? false;

    const restRes = await client.query<{
      id: string;
      lat: number;
      lng: number;
      default_prep_seconds: number;
      is_demo: boolean;
    }>(
      `SELECT r.id, r.lat, r.lng, r.default_prep_seconds, u.is_demo
       FROM restaurants r
       JOIN users u ON u.id = r.id
       WHERE r.id = $1`,
      [params.restaurantId]
    );
    const restaurant = restRes.rows[0];
    if (!restaurant) {
      throw new AppError(404, 'RESTAURANT_NOT_FOUND', 'Restaurant not found');
    }
    if (restaurant.is_demo !== customerIsDemo) {
      throw new AppError(
        403,
        'DEMO_ISOLATION_VIOLATION',
        'Demo actors and real actors cannot mix on an order'
      );
    }

    const total = params.items.reduce(
      (acc, item) => acc + item.quantity * item.unit_price,
      0
    );
    const prepSeconds = params.prepSeconds ?? restaurant.default_prep_seconds;
    const initialEta = computeEtaSeconds({
      status: 'PLACED',
      restaurant: { lat: restaurant.lat, lng: restaurant.lng },
      delivery: params.deliveryLocation,
      prepSeconds,
    });

    const insertOrder = await client.query<OrderRow>(
      `INSERT INTO orders (
         customer_id, restaurant_id, is_demo, status, payment_status,
         items, total, delivery_lat, delivery_lng, prep_seconds, jit_lead_seconds, eta_seconds
       )
       VALUES ($1, $2, $3, 'PLACED', 'PENDING', $4::jsonb, $5, $6, $7, $8, $9, $10)
       RETURNING *`,
      [
        params.customerId,
        params.restaurantId,
        customerIsDemo,
        JSON.stringify(params.items),
        total,
        params.deliveryLocation.lat,
        params.deliveryLocation.lng,
        prepSeconds,
        params.jitLeadSeconds ?? null,
        initialEta,
      ]
    );
    const createdOrder = insertOrder.rows[0];
    createdOrder.restaurant_lat = restaurant.lat;
    createdOrder.restaurant_lng = restaurant.lng;

    await client.query(
      `UPDATE idempotency_keys SET order_id = $1 WHERE customer_id = $2 AND key = $3`,
      [createdOrder.id, params.customerId, params.idempotencyKey]
    );

    await client.query(
      `INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, metadata)
       VALUES ($1, NULL, 'PLACED', $2, 'customer', $3::jsonb)`,
      [
        createdOrder.id,
        params.customerId,
        JSON.stringify({ total, item_count: params.items.length }),
      ]
    );

    return { order: createdOrder, created: true };
  });

  if (txResult.created) {
    const ts = new Date().toISOString();
    await publishTrackingEvent({
      type: 'status',
      order_id: txResult.order.id,
      status: txResult.order.status,
      eta_seconds: txResult.order.eta_seconds,
      rider_id: null,
      timestamp: ts,
    });
    publishOpsEventAsync({
      type: 'order_status',
      order_id: txResult.order.id,
      status: txResult.order.status,
      restaurant_id: txResult.order.restaurant_id,
      rider_id: null,
      restaurant_lat: txResult.order.restaurant_lat,
      restaurant_lng: txResult.order.restaurant_lng,
      delivery_lat: txResult.order.delivery_lat,
      delivery_lng: txResult.order.delivery_lng,
      eta_seconds: txResult.order.eta_seconds,
      total: txResult.order.total,
      timestamp: ts,
    });
  }

  return txResult;
}

export async function getOrderForActor(
  orderId: string,
  actorId: string,
  actorRole: UserRole
) {
  const res = await pool.query<OrderRow>(
    `SELECT o.*, r.lat AS restaurant_lat, r.lng AS restaurant_lng
     FROM orders o
     JOIN restaurants r ON r.id = o.restaurant_id
     WHERE o.id = $1`,
    [orderId]
  );
  const order = res.rows[0];
  if (!order) {
    throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  }

  if (actorRole === 'customer' && order.customer_id !== actorId) {
    throw new AppError(403, 'FORBIDDEN', 'You do not own this order');
  }
  if (actorRole === 'restaurant' && order.restaurant_id !== actorId) {
    throw new AppError(403, 'FORBIDDEN', 'Order belongs to another restaurant');
  }
  if (actorRole === 'rider' && order.rider_id !== actorId) {
    throw new AppError(403, 'FORBIDDEN', 'Order is not assigned to you');
  }

  const cachedEta = await getCachedOrderEta(order.id);
  const liveEta =
    order.status === 'DELIVERED' || order.status === 'CANCELLED'
      ? order.eta_seconds
      : cachedEta ?? order.eta_seconds;

  return formatOrderResponse(order, liveEta);
}

export async function transitionOrderStatus(params: {
  orderId: string;
  targetStatus: 'ACCEPTED' | 'READY' | 'PICKED_UP' | 'DELIVERED' | 'CANCELLED';
  actorId: string;
  actorRole: UserRole;
  reason?: string;
}) {
  let releasedRiderId: string | null = null;
  let shouldEnqueueDispatch = false;
  let outboxId: number | null = null;
  let jitDelayMs: number | null = null;

  const updatedOrder = await withTxRetry(async (client) => {
    const order = await fetchOrderWithRestaurant(client, params.orderId, true);
    if (!order) {
      throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
    }

    // Ownership checks
    if (params.actorRole === 'customer' && order.customer_id !== params.actorId) {
      throw new AppError(403, 'FORBIDDEN', 'Customer does not own this order');
    }
    if (params.actorRole === 'restaurant' && order.restaurant_id !== params.actorId) {
      throw new AppError(403, 'FORBIDDEN', 'Restaurant does not own this order');
    }
    if (
      params.actorRole === 'rider' &&
      order.rider_id !== null &&
      order.rider_id !== params.actorId
    ) {
      throw new AppError(403, 'FORBIDDEN', 'Order is assigned to a different rider');
    }

    const from = order.status;
    const to = params.targetStatus;

    if (to === 'ACCEPTED') {
      if (params.actorRole !== 'restaurant') {
        throw new AppError(403, 'FORBIDDEN', 'Only the restaurant can accept an order');
      }
      if (from !== 'PLACED') {
        throw new AppError(
          409,
          'ILLEGAL_TRANSITION',
          `Cannot transition order from ${from} to ACCEPTED`
        );
      }
      if (order.payment_status !== 'SUCCEEDED') {
        throw new AppError(
          409,
          'PAYMENT_REQUIRED',
          'Order cannot be accepted before payment has succeeded'
        );
      }
    } else if (to === 'READY') {
      if (params.actorRole !== 'restaurant') {
        throw new AppError(403, 'FORBIDDEN', 'Only the restaurant can mark an order READY');
      }
      if (from !== 'ACCEPTED') {
        throw new AppError(
          409,
          'ILLEGAL_TRANSITION',
          `Cannot transition order from ${from} to READY`
        );
      }
      shouldEnqueueDispatch = true;
    } else if (to === 'PICKED_UP') {
      if (params.actorRole !== 'rider') {
        throw new AppError(403, 'FORBIDDEN', 'Only the assigned rider can set PICKED_UP');
      }
      if (from !== 'READY') {
        throw new AppError(
          409,
          'ILLEGAL_TRANSITION',
          `Cannot transition order from ${from} to PICKED_UP`
        );
      }
      if (order.rider_id !== params.actorId) {
        throw new AppError(
          409,
          'RIDER_NOT_ASSIGNED',
          'Order is not assigned to this rider'
        );
      }
    } else if (to === 'DELIVERED') {
      if (params.actorRole !== 'rider') {
        throw new AppError(403, 'FORBIDDEN', 'Only the assigned rider can set DELIVERED');
      }
      if (from !== 'PICKED_UP') {
        throw new AppError(
          409,
          'ILLEGAL_TRANSITION',
          `Cannot transition order from ${from} to DELIVERED`
        );
      }
      if (order.rider_id !== params.actorId) {
        throw new AppError(
          409,
          'RIDER_NOT_ASSIGNED',
          'Order is not assigned to this rider'
        );
      }
    } else if (to === 'CANCELLED') {
      if (params.actorRole === 'rider') {
        throw new AppError(403, 'FORBIDDEN', 'Riders cannot cancel orders');
      }
      if (params.actorRole === 'customer') {
        if (from !== 'PLACED' && from !== 'ACCEPTED') {
          throw new AppError(
            409,
            'ILLEGAL_TRANSITION',
            `Customer cannot cancel order in status ${from}`
          );
        }
      } else if (params.actorRole === 'restaurant' || params.actorRole === 'admin') {
        if (from !== 'PLACED' && from !== 'ACCEPTED' && from !== 'READY') {
          throw new AppError(
            409,
            'ILLEGAL_TRANSITION',
            `Cannot cancel order in status ${from}`
          );
        }
      }
    }

    const riderLoc = order.rider_id
      ? await getRiderGeoPosition(order.rider_id, order.is_demo)
      : null;
    const riderSpeed = order.rider_id
      ? await getRiderSpeedKmh(order.rider_id)
      : null;

    const now = new Date();
    const newEta = computeEtaSeconds(
      {
        status: to,
        restaurant: { lat: order.restaurant_lat!, lng: order.restaurant_lng! },
        delivery: { lat: order.delivery_lat, lng: order.delivery_lng },
        riderLocation: riderLoc,
        riderSpeedKmh: riderSpeed,
        prepSeconds: order.prep_seconds,
        acceptedAt: to === 'ACCEPTED' ? now : order.accepted_at,
      },
      now.getTime()
    );

    const updRes = await client.query<OrderRow>(
      `UPDATE orders
       SET status = $1,
           eta_seconds = $2,
           accepted_at = CASE WHEN $1 = 'ACCEPTED' THEN now() ELSE accepted_at END,
           jit_dispatch_at = CASE
             WHEN $1 = 'ACCEPTED' AND jit_lead_seconds IS NOT NULL
               THEN now() + (GREATEST(0, prep_seconds - jit_lead_seconds) * interval '1 second')
             ELSE jit_dispatch_at
           END,
           ready_at = CASE WHEN $1 = 'READY' THEN now() ELSE ready_at END,
           picked_up_at = CASE WHEN $1 = 'PICKED_UP' THEN now() ELSE picked_up_at END,
           delivered_at = CASE WHEN $1 = 'DELIVERED' THEN now() ELSE delivered_at END,
           cancelled_at = CASE WHEN $1 = 'CANCELLED' THEN now() ELSE cancelled_at END,
           cancel_reason = CASE WHEN $1 = 'CANCELLED' THEN COALESCE($3, cancel_reason) ELSE cancel_reason END,
           updated_at = now()
       WHERE id = $4 AND status = $5
       RETURNING *`,
      [to, newEta, params.reason ?? null, order.id, from]
    );

    if (updRes.rowCount === 0) {
      throw new AppError(
        409,
        'ILLEGAL_TRANSITION',
        `Concurrent status modification prevented transition from ${from} to ${to}`
      );
    }

    const updated = updRes.rows[0];
    updated.restaurant_lat = order.restaurant_lat;
    updated.restaurant_lng = order.restaurant_lng;
    if (to === 'ACCEPTED' && updated.jit_lead_seconds !== null) {
      jitDelayMs = Math.max(
        0,
        (updated.prep_seconds - updated.jit_lead_seconds) * 1000
      );
    }

    // Lock order -> offers -> riders to release capacity exactly once on DELIVERED or CANCELLED
    if (to === 'DELIVERED' || to === 'CANCELLED') {
      const offerRes = await client.query<{
        id: string;
        rider_id: string;
        status: string;
        capacity_released: boolean;
      }>(
        `SELECT id, rider_id, status, capacity_released
         FROM offers
         WHERE order_id = $1 AND status IN ('PENDING', 'ACCEPTED')
         FOR UPDATE`,
        [order.id]
      );

      for (const offer of offerRes.rows) {
        if (!offer.capacity_released) {
          await client.query(
            `UPDATE offers
             SET status = CASE WHEN status = 'PENDING' AND $1 = 'CANCELLED' THEN 'CANCELLED' ELSE status END,
                 capacity_released = true,
                 resolved_at = COALESCE(resolved_at, now())
             WHERE id = $2`,
            [to, offer.id]
          );
          await client.query(
            `UPDATE riders SET load = load - 1 WHERE id = $1`,
            [offer.rider_id]
          );
          releasedRiderId = offer.rider_id;
        }
      }
    }

    if (to === 'READY') {
      const obRes = await client.query<{ id: number }>(
        `INSERT INTO dispatch_outbox (order_id, event_type)
         VALUES ($1, 'dispatch_ready')
         RETURNING id`,
        [order.id]
      );
      outboxId = obRes.rows[0]?.id ?? null;
    }

    await client.query(
      `INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, metadata)
       VALUES ($1, $2, $3, $4, $5, $6::jsonb)`,
      [
        order.id,
        from,
        to,
        params.actorId,
        params.actorRole,
        JSON.stringify(params.reason ? { reason: params.reason } : {}),
      ]
    );

    return updated;
  });

  // Update Redis tracking state and pub/sub after commit
  if (updatedOrder.status === 'DELIVERED' || updatedOrder.status === 'CANCELLED') {
    await clearRiderOrderTracking(updatedOrder.rider_id, updatedOrder.id);
  } else if (updatedOrder.rider_id) {
    await setRiderOrderTracking(updatedOrder.rider_id, {
      order_id: updatedOrder.id,
      status: updatedOrder.status,
      restaurant_lat: updatedOrder.restaurant_lat!,
      restaurant_lng: updatedOrder.restaurant_lng!,
      delivery_lat: updatedOrder.delivery_lat,
      delivery_lng: updatedOrder.delivery_lng,
      prep_seconds: updatedOrder.prep_seconds,
      accepted_at: updatedOrder.accepted_at
        ? updatedOrder.accepted_at.toISOString()
        : new Date().toISOString(),
    });
  }

  const riderPos = updatedOrder.rider_id
    ? await getRiderGeoPosition(updatedOrder.rider_id, updatedOrder.is_demo)
    : null;

  const statusTs = new Date().toISOString();
  await publishTrackingEvent({
    type: 'status',
    order_id: updatedOrder.id,
    status: updatedOrder.status,
    eta_seconds: updatedOrder.eta_seconds,
    rider_id: updatedOrder.rider_id,
    location: riderPos,
    timestamp: statusTs,
  });

  publishOpsEventAsync({
    type: 'order_status',
    order_id: updatedOrder.id,
    status: updatedOrder.status,
    restaurant_id: updatedOrder.restaurant_id,
    rider_id: updatedOrder.rider_id,
    restaurant_lat: updatedOrder.restaurant_lat,
    restaurant_lng: updatedOrder.restaurant_lng,
    delivery_lat: updatedOrder.delivery_lat,
    delivery_lng: updatedOrder.delivery_lng,
    eta_seconds: updatedOrder.eta_seconds,
    total: updatedOrder.total,
    timestamp: statusTs,
  });

  if (shouldEnqueueDispatch) {
    try {
      await enqueueOrderDispatch(updatedOrder.id);
      if (outboxId !== null) {
        await pool
          .query(`UPDATE dispatch_outbox SET dispatched_at = now() WHERE id = $1`, [
            outboxId,
          ])
          .catch(() => {});
      }
    } catch {
      // Outbox row stays pending (dispatched_at IS NULL) for sweeper recovery
    }
  }
  if (jitDelayMs !== null) {
    await enqueueJitReady(updatedOrder.id, jitDelayMs);
  }

  if (releasedRiderId) {
    await enqueueCapacityFreed(releasedRiderId);
  }

  return formatOrderResponse(updatedOrder);
}

export async function updateOrderPrepTime(params: {
  orderId: string;
  prepSeconds: number;
  actorId: string;
  actorRole: UserRole;
}) {
  if (params.actorRole !== 'restaurant' && params.actorRole !== 'admin') {
    throw new AppError(
      403,
      'FORBIDDEN',
      'Only the restaurant or admin can adjust prep time'
    );
  }

  const updatedOrder = await withTxRetry(async (client) => {
    const orderRes = await client.query<OrderRow>(
      `SELECT o.*, r.lat AS restaurant_lat, r.lng AS restaurant_lng
       FROM orders o
       JOIN restaurants r ON r.id = o.restaurant_id
       WHERE o.id = $1
       FOR UPDATE OF o`,
      [params.orderId]
    );
    const order = orderRes.rows[0];
    if (!order) {
      throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
    }
    if (
      params.actorRole === 'restaurant' &&
      order.restaurant_id !== params.actorId
    ) {
      throw new AppError(403, 'FORBIDDEN', 'Order belongs to another restaurant');
    }
    if (
      order.status !== 'PLACED' &&
      order.status !== 'ACCEPTED' &&
      order.status !== 'READY'
    ) {
      throw new AppError(
        409,
        'ILLEGAL_TRANSITION',
        `Cannot adjust prep time in status ${order.status}`
      );
    }

    const riderLoc = order.rider_id
      ? await getRiderGeoPosition(order.rider_id, order.is_demo)
      : null;
    const riderSpeed = order.rider_id
      ? await getRiderSpeedKmh(order.rider_id)
      : null;

    const newEta = computeEtaSeconds({
      status: order.status,
      restaurant: { lat: order.restaurant_lat!, lng: order.restaurant_lng! },
      delivery: { lat: order.delivery_lat, lng: order.delivery_lng },
      riderLocation: riderLoc,
      riderSpeedKmh: riderSpeed,
      prepSeconds: params.prepSeconds,
      acceptedAt: order.accepted_at,
    });

    const upd = await client.query<OrderRow>(
      `UPDATE orders
       SET prep_seconds = $1,
           eta_seconds = $2,
           updated_at = now()
       WHERE id = $3
       RETURNING *`,
      [params.prepSeconds, newEta, order.id]
    );
    const row = upd.rows[0];
    row.restaurant_lat = order.restaurant_lat;
    row.restaurant_lng = order.restaurant_lng;

    await client.query(
      `INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, metadata)
       VALUES ($1, $2, $2, $3, $4, $5::jsonb)`,
      [
        order.id,
        order.status,
        params.actorId,
        params.actorRole,
        JSON.stringify({
          event: 'prep_time_updated',
          previous_prep_seconds: order.prep_seconds,
          prep_seconds: params.prepSeconds,
        }),
      ]
    );

    return row;
  });

  if (updatedOrder.rider_id) {
    await setRiderOrderTracking(updatedOrder.rider_id, {
      order_id: updatedOrder.id,
      status: updatedOrder.status,
      restaurant_lat: updatedOrder.restaurant_lat!,
      restaurant_lng: updatedOrder.restaurant_lng!,
      delivery_lat: updatedOrder.delivery_lat,
      delivery_lng: updatedOrder.delivery_lng,
      prep_seconds: updatedOrder.prep_seconds,
      accepted_at: updatedOrder.accepted_at
        ? updatedOrder.accepted_at.toISOString()
        : new Date().toISOString(),
    });
  }

  const riderPos = updatedOrder.rider_id
    ? await getRiderGeoPosition(updatedOrder.rider_id, updatedOrder.is_demo)
    : null;

  await publishTrackingEvent({
    type: 'status',
    order_id: updatedOrder.id,
    status: updatedOrder.status,
    eta_seconds: updatedOrder.eta_seconds,
    rider_id: updatedOrder.rider_id,
    location: riderPos,
    timestamp: new Date().toISOString(),
  });

  return formatOrderResponse(updatedOrder);
}

export async function sweepUnpaidOrders(
  ttlSeconds = config.UNPAID_ORDER_TTL_SECONDS
): Promise<number> {
  const staleRes = await pool.query<{ id: string }>(
    `SELECT id
     FROM orders
     WHERE status = 'PLACED'
       AND payment_status = 'PENDING'
       AND placed_at <= now() - ($1 * interval '1 second')
     ORDER BY placed_at ASC
     LIMIT 100`,
    [ttlSeconds]
  );

  let expiredCount = 0;
  for (const row of staleRes.rows) {
    const cancelled = await withTxRetry(async (client) => {
      const upd = await client.query<OrderRow>(
        `UPDATE orders
         SET status = 'CANCELLED',
             cancelled_at = now(),
             cancel_reason = COALESCE(cancel_reason, 'PAYMENT_TIMEOUT'),
             updated_at = now()
         WHERE id = $1
           AND status = 'PLACED'
           AND payment_status = 'PENDING'
         RETURNING *`,
        [row.id]
      );
      if (upd.rowCount === 0) return null;

      await client.query(
        `INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, metadata)
         VALUES ($1, 'PLACED', 'CANCELLED', NULL, 'system', $2::jsonb)`,
        [row.id, JSON.stringify({ event: 'unpaid_timeout', ttl_seconds: ttlSeconds })]
      );

      const restRes = await client.query<{ lat: number; lng: number }>(
        `SELECT lat, lng FROM restaurants WHERE id = $1`,
        [upd.rows[0].restaurant_id]
      );
      const orderRow = upd.rows[0];
      orderRow.restaurant_lat = restRes.rows[0]?.lat;
      orderRow.restaurant_lng = restRes.rows[0]?.lng;
      return orderRow;
    });

    if (cancelled) {
      expiredCount++;
      const ts = new Date().toISOString();
      await publishTrackingEvent({
        type: 'status',
        order_id: cancelled.id,
        status: 'CANCELLED',
        eta_seconds: cancelled.eta_seconds,
        rider_id: null,
        timestamp: ts,
      });
      publishOpsEventAsync({
        type: 'order_status',
        order_id: cancelled.id,
        status: 'CANCELLED',
        restaurant_id: cancelled.restaurant_id,
        rider_id: null,
        restaurant_lat: cancelled.restaurant_lat,
        restaurant_lng: cancelled.restaurant_lng,
        delivery_lat: cancelled.delivery_lat,
        delivery_lng: cancelled.delivery_lng,
        eta_seconds: cancelled.eta_seconds,
        total: cancelled.total,
        timestamp: ts,
      });
    }
  }

  return expiredCount;
}
