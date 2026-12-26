import crypto from 'node:crypto';
import { setMaxListeners } from 'node:events';
import { FastifyInstance } from 'fastify';
import { config } from '../../config';
import { pool, withTx } from '../../db/pool';
import { AppError } from '../../errors';
import { redis } from '../../redis/client';
import { signToken } from '../auth/auth.service';
import { enqueueOrderDispatch } from '../dispatch/dispatch.queue';
import { acceptRiderOffer, setRiderAvailability } from '../riders/riders.service';
import { RIDER_LAST_SEEN_DEMO_KEY } from '../tracking/pubsub';
import { publishOpsEventAsync } from './ops.events';
import { getAdminMetrics } from './ops.service';

export interface DemoStatus {
  running: boolean;
  run_id: string | null;
  started_at: string | null;
  completed_at: string | null;
  total_riders: number;
  total_orders: number;
  orders_created: number;
  orders_delivered: number;
  error: string | null;
}

const demoState: DemoStatus = {
  running: false,
  run_id: null,
  started_at: null,
  completed_at: null,
  total_riders: 20,
  total_orders: 30,
  orders_created: 0,
  orders_delivered: 0,
  error: null,
};

let abortController: AbortController | null = null;
let activePromise: Promise<void> | null = null;

function signWebhook(rawBody: string): string {
  const t = Math.floor(Date.now() / 1000);
  const v1 = crypto
    .createHmac('sha256', config.PAYMENT_WEBHOOK_SECRET)
    .update(`${t}.`)
    .update(rawBody)
    .digest('hex');
  return `t=${t},v1=${v1}`;
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  if (signal.aborted) return Promise.resolve();
  return new Promise((resolve) => {
    const t = setTimeout(() => {
      signal.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(t);
      resolve();
    };
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

export function getDemoStatus(): DemoStatus {
  return { ...demoState };
}

export async function stopDemoRun(): Promise<void> {
  if (abortController) {
    abortController.abort();
  }
  if (activePromise) {
    await activePromise.catch(() => {});
  }
}

export type ChaosAction = 'blackout_riders' | 'surge_burst' | 'accept_race';

export async function triggerDemoChaos(action: ChaosAction) {
  if (action === 'blackout_riders') {
    const demoRiderIds = await redis.zrange(RIDER_LAST_SEEN_DEMO_KEY, 0, -1);
    const dbDemoRiders =
      demoRiderIds.length > 0
        ? demoRiderIds
        : (
            await pool.query<{ id: string }>(
              `SELECT id FROM riders WHERE is_demo = true AND availability = 'AVAILABLE' LIMIT 20`
            )
          ).rows.map((r) => r.id);

    const targetIds = dbDemoRiders.slice(
      0,
      dbDemoRiders.length > 0 ? Math.max(1, Math.floor(dbDemoRiders.length / 2)) : 0
    );
    for (const rid of targetIds) {
      await setRiderAvailability(rid, 'OFFLINE', true).catch(() => {});
    }
    publishOpsEventAsync({
      type: 'chaos_event',
      action,
      affected: targetIds.length,
      timestamp: new Date().toISOString(),
    });
    return {
      ok: true,
      action,
      affected_riders: targetIds.length,
      message: `Silenced ${targetIds.length} demo rider(s) to OFFLINE`,
    };
  }

  // Ensure a demo customer + demo restaurant exist for surge_burst / accept_race
  const actors = await withTx(async (client) => {
    const restRes = await client.query<{ id: string; lat: number; lng: number }>(
      `SELECT r.id, r.lat, r.lng
       FROM restaurants r
       JOIN users u ON u.id = r.id
       WHERE u.is_demo = true
       ORDER BY r.created_at DESC
       LIMIT 1`
    );
    let restaurant = restRes.rows[0];
    if (!restaurant) {
      const uidRes = await client.query<{ id: string }>(
        `INSERT INTO users (role, name, is_demo) VALUES ('restaurant', 'Chaos Kitchen', true) RETURNING id`
      );
      const rid = uidRes.rows[0].id;
      await client.query(
        `INSERT INTO restaurants (id, name, lat, lng, default_prep_seconds)
         VALUES ($1, 'Chaos Kitchen', 12.9716, 77.5946, 60)`,
        [rid]
      );
      restaurant = { id: rid, lat: 12.9716, lng: 77.5946 };
    }

    const custRes = await client.query<{ id: string }>(
      `SELECT id FROM users WHERE role = 'customer' AND is_demo = true LIMIT 1`
    );
    let customerId = custRes.rows[0]?.id;
    if (!customerId) {
      const cidRes = await client.query<{ id: string }>(
        `INSERT INTO users (role, name, is_demo) VALUES ('customer', 'Chaos Customer', true) RETURNING id`
      );
      customerId = cidRes.rows[0].id;
    }

    return { restaurant, customerId };
  });

  if (action === 'surge_burst') {
    const createdIds: string[] = [];
    for (let i = 0; i < 8; i++) {
      const dLat = actors.restaurant.lat + ((i % 4) - 1.5) * 0.004;
      const dLng = actors.restaurant.lng + (Math.floor(i / 4) - 0.5) * 0.004;
      const ins = await pool.query<{ id: string }>(
        `INSERT INTO orders (
           customer_id, restaurant_id, is_demo, status, payment_status,
           items, total, delivery_lat, delivery_lng, prep_seconds, ready_at, paid_at, accepted_at
         )
         VALUES ($1, $2, true, 'READY', 'SUCCEEDED', '[{"name":"Surge Meal","quantity":1,"unit_price":250}]'::jsonb, 250, $3, $4, 30, now(), now(), now())
         RETURNING id`,
        [actors.customerId, actors.restaurant.id, dLat, dLng]
      );
      const oid = ins.rows[0].id;
      createdIds.push(oid);
      publishOpsEventAsync({
        type: 'order_status',
        order_id: oid,
        status: 'READY',
        restaurant_id: actors.restaurant.id,
        rider_id: null,
        restaurant_lat: actors.restaurant.lat,
        restaurant_lng: actors.restaurant.lng,
        delivery_lat: dLat,
        delivery_lng: dLng,
        timestamp: new Date().toISOString(),
      });
      await enqueueOrderDispatch(oid);
    }
    return {
      ok: true,
      action,
      orders_created: createdIds.length,
      message: `Injected ${createdIds.length} READY demo surge orders`,
    };
  }

  // accept_race: verify concurrent accepts against one demo offer produce <= 1 winner & 0 invariant violations
  let riderRow = (
    await pool.query<{ id: string }>(
      `SELECT id FROM riders WHERE is_demo = true AND availability = 'AVAILABLE' AND load < capacity LIMIT 1`
    )
  ).rows[0];
  if (!riderRow) {
    const uidRes = await pool.query<{ id: string }>(
      `INSERT INTO users (role, name, is_demo) VALUES ('rider', 'Chaos Rider', true) RETURNING id`
    );
    const rid = uidRes.rows[0].id;
    await pool.query(
      `INSERT INTO riders (id, name, capacity, load, is_demo) VALUES ($1, 'Chaos Rider', 2, 0, true)`,
      [rid]
    );
    riderRow = { id: rid };
  }

  const raceData = await withTx(async (client) => {
    const ordRes = await client.query<{ id: string }>(
      `INSERT INTO orders (
         customer_id, restaurant_id, is_demo, status, payment_status,
         items, total, delivery_lat, delivery_lng, prep_seconds, ready_at, paid_at, accepted_at
       )
       VALUES ($1, $2, true, 'READY', 'SUCCEEDED', '[{"name":"Race Order","quantity":1,"unit_price":300}]'::jsonb, 300, $3, $4, 30, now(), now(), now())
       RETURNING id`,
      [actors.customerId, actors.restaurant.id, actors.restaurant.lat + 0.004, actors.restaurant.lng + 0.004]
    );
    const orderId = ordRes.rows[0].id;
    await client.query(`UPDATE riders SET load = load + 1 WHERE id = $1 AND load < capacity`, [
      riderRow.id,
    ]);
    const offRes = await client.query<{ id: string }>(
      `INSERT INTO offers (order_id, rider_id, status, expires_at)
       VALUES ($1, $2, 'PENDING', now() + interval '30 seconds')
       RETURNING id`,
      [orderId, riderRow.id]
    );
    return { orderId, offerId: offRes.rows[0].id };
  });

  const outcomes = await Promise.allSettled([
    acceptRiderOffer(riderRow.id, raceData.offerId),
    acceptRiderOffer(riderRow.id, raceData.offerId),
    acceptRiderOffer(riderRow.id, raceData.offerId),
    enqueueOrderDispatch(raceData.orderId),
  ]);
  const fulfilled = outcomes.filter((o) => o.status === 'fulfilled').length;
  const metrics = await getAdminMetrics();

  return {
    ok: true,
    action,
    order_id: raceData.orderId,
    offer_id: raceData.offerId,
    concurrent_calls: outcomes.length,
    fulfilled,
    double_assignments: metrics.double_assignments,
    capacity_violations: metrics.capacity_violations,
  };
}

export async function startDemoRun(app: FastifyInstance): Promise<DemoStatus> {
  if (demoState.running) {
    throw new AppError(
      409,
      'DEMO_ALREADY_RUNNING',
      'A demo run is already in progress'
    );
  }

  const addr = app.server.address();
  const port = typeof addr === 'object' && addr ? addr.port : config.PORT;
  const baseUrl = `http://127.0.0.1:${port}`;
  const runId = crypto.randomUUID();

  demoState.running = true;
  demoState.run_id = runId;
  demoState.started_at = new Date().toISOString();
  demoState.completed_at = null;
  demoState.total_riders = 20;
  demoState.total_orders = 30;
  demoState.orders_created = 0;
  demoState.orders_delivered = 0;
  demoState.error = null;

  abortController = new AbortController();
  setMaxListeners(100, abortController.signal);
  const signal = abortController.signal;

  publishOpsEventAsync({ type: 'demo_status', ...demoState });

  activePromise = runDemoLoop(baseUrl, runId, signal)
    .catch((err) => {
      demoState.error = err instanceof Error ? err.message : 'Demo failed';
    })
    .finally(() => {
      demoState.running = false;
      demoState.completed_at = new Date().toISOString();
      publishOpsEventAsync({ type: 'demo_status', ...demoState });
    });

  return getDemoStatus();
}

async function runDemoLoop(
  baseUrl: string,
  runId: string,
  signal: AbortSignal
): Promise<void> {
  const center = { lat: 12.9716, lng: 77.5946 };

  const seeded = await withTx(async (client) => {
    const riders: Array<{ id: string; token: string }> = [];
    const restaurants: Array<{
      id: string;
      token: string;
      name: string;
      lat: number;
      lng: number;
    }> = [];
    const customers: Array<{ id: string; token: string }> = [];

    for (let i = 0; i < 20; i++) {
      const u = await client.query<{ id: string }>(
        `INSERT INTO users (role, name, is_demo) VALUES ('rider', $1, true) RETURNING id`,
        [`demo-${runId.slice(0, 4)}-rider-${i + 1}`]
      );
      const id = u.rows[0].id;
      await client.query(
        `INSERT INTO riders (id, name, capacity, load, is_demo) VALUES ($1, $2, 2, 0, true)`,
        [id, `demo-rider-${i + 1}`]
      );
      riders.push({ id, token: signToken({ sub: id, role: 'rider', is_demo: true }) });
    }

    for (let i = 0; i < 5; i++) {
      const name = `Demo Kitchen ${i + 1}`;
      const u = await client.query<{ id: string }>(
        `INSERT INTO users (role, name, is_demo) VALUES ('restaurant', $1, true) RETURNING id`,
        [name]
      );
      const id = u.rows[0].id;
      const lat = center.lat + (Math.random() - 0.5) * 0.016;
      const lng = center.lng + (Math.random() - 0.5) * 0.016;
      await client.query(
        `INSERT INTO restaurants (id, name, lat, lng) VALUES ($1, $2, $3, $4)`,
        [id, name, lat, lng]
      );
      restaurants.push({
        id,
        name,
        lat,
        lng,
        token: signToken({ sub: id, role: 'restaurant', is_demo: true }),
      });
    }

    for (let i = 0; i < 15; i++) {
      const u = await client.query<{ id: string }>(
        `INSERT INTO users (role, name, is_demo) VALUES ('customer', $1, true) RETURNING id`,
        [`demo-cust-${i + 1}`]
      );
      const id = u.rows[0].id;
      customers.push({
        id,
        token: signToken({ sub: id, role: 'customer', is_demo: true }),
      });
    }

    return { riders, restaurants, customers };
  });

  for (const r of seeded.restaurants) {
    publishOpsEventAsync({
      type: 'restaurant_added',
      restaurant: { id: r.id, name: r.name, lat: r.lat, lng: r.lng },
      timestamp: new Date().toISOString(),
    });
  }

  let loopRunning = true;
  const deliveredSet = new Set<string>();
  const riderLoops = seeded.riders.map(async (rider, idx) => {
    let lat = center.lat + ((idx % 5) - 2) * 0.004;
    let lng = center.lng + (Math.floor(idx / 5) - 1.5) * 0.004;
    const inFlight = new Set<string>();

    const ping = async () => {
      lat += (Math.random() - 0.5) * 0.0015;
      lng += (Math.random() - 0.5) * 0.0015;
      await fetch(`${baseUrl}/api/riders/${rider.id}/location`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${rider.token}`,
        },
        body: JSON.stringify({ lat, lng }),
      }).catch(() => {});
    };

    await sleep((idx % 10) * 30, signal);
    await ping();

    const pingTask = (async () => {
      while (loopRunning && !signal.aborted) {
        await sleep(2500, signal);
        if (!loopRunning || signal.aborted) break;
        await ping();
      }
    })();

    const offerTask = (async () => {
      while (loopRunning && !signal.aborted) {
        try {
          const res = await fetch(`${baseUrl}/api/riders/${rider.id}/offers`, {
            headers: { Authorization: `Bearer ${rider.token}` },
          });
          if (res.ok) {
            const { offers } = (await res.json()) as {
              offers: Array<{ offer_id: string; order_id: string }>;
            };
            for (const offer of offers) {
              if (inFlight.has(offer.order_id)) continue;
              inFlight.add(offer.order_id);

              const acc = await fetch(
                `${baseUrl}/api/riders/${rider.id}/offers/${offer.offer_id}/accept`,
                {
                  method: 'POST',
                  headers: { Authorization: `Bearer ${rider.token}` },
                }
              );
              if (acc.ok) {
                (async () => {
                  try {
                    await sleep(900 + Math.floor(Math.random() * 800), signal);
                    if (!loopRunning || signal.aborted) return;
                    const pick = await fetch(
                      `${baseUrl}/api/orders/${offer.order_id}/status`,
                      {
                        method: 'POST',
                        headers: {
                          'Content-Type': 'application/json',
                          Authorization: `Bearer ${rider.token}`,
                        },
                        body: JSON.stringify({ status: 'PICKED_UP' }),
                      }
                    );
                    if (!pick.ok) return;

                    await sleep(1400 + Math.floor(Math.random() * 1400), signal);
                    if (!loopRunning || signal.aborted) return;
                    const del = await fetch(
                      `${baseUrl}/api/orders/${offer.order_id}/status`,
                      {
                        method: 'POST',
                        headers: {
                          'Content-Type': 'application/json',
                          Authorization: `Bearer ${rider.token}`,
                        },
                        body: JSON.stringify({ status: 'DELIVERED' }),
                      }
                    );
                    if (del.ok) {
                      deliveredSet.add(offer.order_id);
                      demoState.orders_delivered = deliveredSet.size;
                    }
                  } catch {
                    // ignore shutdown
                  }
                })();
              } else {
                inFlight.delete(offer.order_id);
              }
            }
          }
        } catch {
          // ignore transient errors
        }
        await sleep(350, signal);
      }
    })();

    await Promise.all([pingTask, offerTask]);
  });

  await sleep(400, signal);

  const orderTasks: Array<Promise<void>> = [];
  for (let i = 0; i < 30; i++) {
    if (signal.aborted) break;
    const customer = seeded.customers[i % seeded.customers.length];
    const rest = seeded.restaurants[i % seeded.restaurants.length];

    const task = (async () => {
      const oRes = await fetch(`${baseUrl}/api/orders`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${customer.token}`,
          'Idempotency-Key': `demo-${runId}-${i}`,
        },
        body: JSON.stringify({
          restaurant_id: rest.id,
          items: [{ name: 'Demo Meal', quantity: 1, unit_price: 25000 }],
          delivery_location: {
            lat: center.lat + (Math.random() - 0.5) * 0.022,
            lng: center.lng + (Math.random() - 0.5) * 0.022,
          },
          prep_seconds: 1,
        }),
      });
      if (!oRes.ok) return;
      const o = (await oRes.json()) as { id: string; total: number };
      demoState.orders_created++;

      const payBody = JSON.stringify({
        id: `demo_pay_${runId}_${i}`,
        type: 'payment.succeeded',
        data: { order_id: o.id, amount: o.total },
      });
      await fetch(`${baseUrl}/api/payments/webhook`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Signature': signWebhook(payBody),
        },
        body: payBody,
      });

      await fetch(`${baseUrl}/api/orders/${o.id}/status`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${rest.token}`,
        },
        body: JSON.stringify({ status: 'ACCEPTED' }),
      });

      await sleep(500 + Math.floor(Math.random() * 600), signal);
      if (signal.aborted) return;

      await fetch(`${baseUrl}/api/orders/${o.id}/status`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${rest.token}`,
        },
        body: JSON.stringify({ status: 'READY' }),
      });
    })();

    orderTasks.push(task);
    await sleep(450, signal);
  }

  await Promise.all(orderTasks);

  const deadline = Date.now() + 60_000;
  while (
    deliveredSet.size < demoState.orders_created &&
    Date.now() < deadline &&
    !signal.aborted
  ) {
    await sleep(500, signal);
  }

  loopRunning = false;
  await Promise.all(riderLoops);
}
