import crypto from 'node:crypto';
import { buildApp } from '../app';
import { config } from '../config';
import { runMigrations } from '../db/migrate';
import { pool } from '../db/pool';
import { closeDispatchQueue } from '../modules/dispatch/dispatch.queue';
import { startDispatchWorker } from '../modules/dispatch/dispatch.worker';
import { trackingBroker } from '../modules/tracking/tracking.routes';
import { redis } from '../redis/client';

function signWebhook(rawBody: string): string {
  const t = Math.floor(Date.now() / 1000);
  const v1 = crypto
    .createHmac('sha256', config.PAYMENT_WEBHOOK_SECRET)
    .update(`${t}.`)
    .update(rawBody)
    .digest('hex');
  return `t=${t},v1=${v1}`;
}

function percentile(sorted: number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(
    sorted.length - 1,
    Math.max(0, Math.ceil((p / 100) * sorted.length) - 1)
  );
  return sorted[idx];
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

async function fetchWithRetry(
  url: string,
  init: RequestInit,
  retries = 3
): Promise<Response> {
  let lastErr: unknown;
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      return await fetch(url, init);
    } catch (err) {
      lastErr = err;
      if (attempt < retries) {
        await sleep(150 * attempt);
      }
    }
  }
  throw lastErr;
}

async function main() {
  const totalOrders = Number(process.env.SIM_ORDERS ?? 300);
  const numRiders = Number(process.env.SIM_RIDERS ?? 100);
  const durationMs = Number(process.env.SIM_DURATION_MS ?? 120_000);
  const spawnWindowMs = Math.min(durationMs - 15_000, Math.floor(durationMs * 0.75));
  const externalBaseUrl = process.env.SIM_BASE_URL;
  const runTag = crypto.randomBytes(4).toString('hex');

  let baseUrl = externalBaseUrl ?? '';
  let localStop: (() => Promise<void>) | null = null;

  if (!externalBaseUrl) {
    await runMigrations();
    await pool.query(`
      TRUNCATE TABLE
        dispatch_exclusions, offers, payment_events, order_events,
        idempotency_keys, orders, riders, restaurants, users
      RESTART IDENTITY CASCADE
    `);
    await redis.flushdb();

    process.env.ENABLE_EVAL_HOOKS = 'true';
    const app = await buildApp({ logger: false });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const addr = app.server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 3000;
    baseUrl = `http://127.0.0.1:${port}`;

    const worker = startDispatchWorker({ sweeperIntervalMs: 1500, concurrency: 20 });
    localStop = async () => {
      await worker.stop();
      await closeDispatchQueue();
      await trackingBroker.close();
      app.server.closeAllConnections();
      await app.close();
      await redis.quit();
      await pool.end();
    };
  }

  console.log(
    `Starting simulator: ${numRiders} riders, ${totalOrders} orders, window=${durationMs}ms, target=${baseUrl}`
  );

  const simStart = Date.now();
  const actorsRes = await fetch(`${baseUrl}/api/eval/actors`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({
      riders: numRiders,
      restaurants: 15,
      customers: 60,
      near: { lat: 12.9716, lng: 77.5946 },
      rider_capacity: 2,
    }),
  });
  if (!actorsRes.ok) {
    throw new Error(`Failed to seed actors: ${actorsRes.status} ${await actorsRes.text()}`);
  }
  const actors = (await actorsRes.json()) as {
    riders: Array<{ id: string; token: string; capacity: number }>;
    restaurants: Array<{ id: string; token: string }>;
    customers: Array<{ id: string; token: string }>;
  };

  const center = { lat: 12.9716, lng: 77.5946 };
  const readyAtByOrder = new Map<string, number>();
  const firstOfferLatencyByOrder = new Map<string, number>();
  const assignedRidersByOrder = new Map<string, Set<string>>();
  const deliveredOrders = new Set<string>();
  const createdOrders: string[] = [];

  let doubleAssignmentsApi = 0;
  let capacityViolationsApi = 0;
  let running = true;

  // Initialize rider state and loops (ping every 5s, poll offers every 400ms)
  const riderLoops = actors.riders.map(async (rider, idx) => {
    let lat = center.lat + ((idx % 10) - 4.5) * 0.0025;
    let lng = center.lng + (Math.floor(idx / 10) - 4.5) * 0.0025;
    const activeOrderIds = new Set<string>();
    const inFlightOrders = new Set<string>();
    const deliveringPromises = new Set<Promise<void>>();

    const pingOnce = async () => {
      lat += (Math.random() - 0.5) * 0.0012;
      lng += (Math.random() - 0.5) * 0.0012;
      await fetch(`${baseUrl}/api/riders/${rider.id}/location`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${rider.token}`,
        },
        body: JSON.stringify({ lat, lng }),
      }).catch(() => {});
    };

    // Initial ping so rider comes online immediately
    await sleep((idx % 20) * 20);
    await pingOnce();

    const pingLoop = (async () => {
      while (running) {
        await sleep(5000);
        if (!running) break;
        await pingOnce();
      }
    })();

    const offerLoop = (async () => {
      while (running) {
        try {
          const res = await fetch(`${baseUrl}/api/riders/${rider.id}/offers`, {
            headers: { Authorization: `Bearer ${rider.token}` },
          });
          if (res.ok) {
            const body = (await res.json()) as {
              offers: Array<{ offer_id: string; order_id: string }>;
            };
            const countPendingAndActive = () =>
              new Set([
                ...activeOrderIds,
                ...body.offers.map((o) => o.order_id),
              ]).size;

            if (countPendingAndActive() > rider.capacity) {
              // Wait for any in-flight DELIVERED HTTP responses so a server-committed delivery
              // that triggered a new offer isn't double-counted on the client before its reply arrives.
              if (deliveringPromises.size > 0) {
                await Promise.allSettled([...deliveringPromises]);
              }
              if (countPendingAndActive() > rider.capacity) {
                capacityViolationsApi++;
              }
            }

            for (const offer of body.offers) {
              if (!firstOfferLatencyByOrder.has(offer.order_id)) {
                const readyAt = readyAtByOrder.get(offer.order_id);
                if (readyAt) {
                  firstOfferLatencyByOrder.set(
                    offer.order_id,
                    Math.max(0, Date.now() - readyAt)
                  );
                }
              }

              if (inFlightOrders.has(offer.order_id)) continue;
              inFlightOrders.add(offer.order_id);

              const acceptRes = await fetchWithRetry(
                `${baseUrl}/api/riders/${rider.id}/offers/${offer.offer_id}/accept`,
                {
                  method: 'POST',
                  headers: { Authorization: `Bearer ${rider.token}` },
                }
              );

              if (acceptRes.ok) {
                activeOrderIds.add(offer.order_id);
                if (activeOrderIds.size > rider.capacity && deliveringPromises.size > 0) {
                  await Promise.allSettled([...deliveringPromises]);
                }
                if (activeOrderIds.size > rider.capacity) {
                  capacityViolationsApi++;
                }

                const set = assignedRidersByOrder.get(offer.order_id) ?? new Set<string>();
                set.add(rider.id);
                assignedRidersByOrder.set(offer.order_id, set);
                if (set.size > 1) {
                  doubleAssignmentsApi++;
                }

                // Simulate pickup + delivery asynchronously so rider can accept batched orders concurrently
                (async () => {
                  try {
                    await sleep(400 + Math.floor(Math.random() * 600));
                    const pickRes = await fetchWithRetry(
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
                    if (!pickRes.ok) return;

                    await sleep(800 + Math.floor(Math.random() * 1200));
                    const deliverPromise = (async () => {
                      const delRes = await fetchWithRetry(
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
                      if (delRes.ok) {
                        activeOrderIds.delete(offer.order_id);
                        deliveredOrders.add(offer.order_id);
                      }
                    })();
                    deliveringPromises.add(deliverPromise);
                    try {
                      await deliverPromise;
                    } finally {
                      deliveringPromises.delete(deliverPromise);
                    }
                  } catch {
                    // ignore transient shutdown errors
                  }
                })();
              } else {
                inFlightOrders.delete(offer.order_id);
              }
            }
          }
        } catch {
          // ignore transient network errors
        }
        await sleep(350);
      }
    })();

    await Promise.all([pingLoop, offerLoop]);
  });

  // Allow all riders' initial pings to settle
  await sleep(700);

  // Spawn 300 orders over the spawn window
  const intervalMs = Math.max(10, Math.floor(spawnWindowMs / totalOrders));
  const orderTasks: Array<Promise<void>> = [];

  for (let i = 0; i < totalOrders; i++) {
    const customer = actors.customers[i % actors.customers.length];
    const restaurant = actors.restaurants[i % actors.restaurants.length];

    const task = (async () => {
      const orderRes = await fetchWithRetry(`${baseUrl}/api/orders`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${customer.token}`,
          'Idempotency-Key': `sim-${runTag}-order-${i}`,
        },
        body: JSON.stringify({
          restaurant_id: restaurant.id,
          items: [
            { name: 'Combo Meal', quantity: 1, unit_price: 250 + (i % 5) * 50 },
          ],
          delivery_location: {
            lat: center.lat + (Math.random() - 0.5) * 0.02,
            lng: center.lng + (Math.random() - 0.5) * 0.02,
          },
          prep_seconds: 1,
        }),
      });
      if (!orderRes.ok) return;
      const order = (await orderRes.json()) as { id: string; total: number };
      createdOrders.push(order.id);

      const payBody = JSON.stringify({
        id: `sim_pay_${runTag}_${i}`,
        type: 'payment.succeeded',
        data: { order_id: order.id, amount: order.total },
      });
      await fetchWithRetry(`${baseUrl}/api/payments/webhook`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Signature': signWebhook(payBody),
        },
        body: payBody,
      });

      await fetchWithRetry(`${baseUrl}/api/orders/${order.id}/status`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${restaurant.token}`,
        },
        body: JSON.stringify({ status: 'ACCEPTED' }),
      });

      await sleep(250 + Math.floor(Math.random() * 500));
      readyAtByOrder.set(order.id, Date.now());
      await fetchWithRetry(`${baseUrl}/api/orders/${order.id}/status`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${restaurant.token}`,
        },
        body: JSON.stringify({ status: 'READY' }),
      });
    })();

    orderTasks.push(task);
    await sleep(intervalMs);
  }

  await Promise.all(orderTasks);

  // Wait for remaining deliveries until all delivered or durationMs elapses
  while (
    deliveredOrders.size < createdOrders.length &&
    Date.now() - simStart < durationMs
  ) {
    await sleep(500);
  }

  running = false;
  await Promise.all(riderLoops);

  // Verify DB invariants when running against local DB
  let dbDoubleAssignments = 0;
  let dbCapacityViolations = 0;
  let dbUndelivered = createdOrders.length - deliveredOrders.size;

  if (!externalBaseUrl) {
    const dupRes = await pool.query<{ cnt: string }>(
      `SELECT count(*)::text AS cnt
       FROM (
         SELECT order_id
         FROM offers
         WHERE status IN ('PENDING', 'ACCEPTED')
         GROUP BY order_id
         HAVING count(*) > 1
       ) sub`
    );
    dbDoubleAssignments = Number(dupRes.rows[0]?.cnt ?? 0);

    const capRes = await pool.query<{ cnt: string }>(
      `SELECT count(*)::text AS cnt
       FROM riders
       WHERE load < 0 OR load > capacity`
    );
    dbCapacityViolations = Number(capRes.rows[0]?.cnt ?? 0);

    const undelRes = await pool.query<{ cnt: string }>(
      `SELECT count(*)::text AS cnt FROM orders WHERE status != 'DELIVERED'`
    );
    dbUndelivered = Number(undelRes.rows[0]?.cnt ?? 0);
  }

  const doubleAssignments = Math.max(doubleAssignmentsApi, dbDoubleAssignments);
  const capacityViolations = Math.max(capacityViolationsApi, dbCapacityViolations);
  const latencies = Array.from(firstOfferLatencyByOrder.values()).sort((a, b) => a - b);
  const p50 = percentile(latencies, 50);
  const p95 = percentile(latencies, 95);

  console.log('\n=== Tomato Live Simulator Report ===');
  console.log(`Elapsed ms:           ${Date.now() - simStart}`);
  console.log(`Orders created:       ${createdOrders.length}`);
  console.log(`Orders delivered:     ${createdOrders.length - dbUndelivered}`);
  console.log(`Undelivered orders:   ${dbUndelivered}`);
  console.log(`Double assignments:   ${doubleAssignments}`);
  console.log(`Capacity violations:  ${capacityViolations}`);
  console.log(`Time-to-offer p50:    ${p50} ms`);
  console.log(`Time-to-offer p95:    ${p95} ms`);

  if (localStop) {
    await localStop();
  }

  if (doubleAssignments > 0 || capacityViolations > 0) {
    process.exit(1);
  }
  process.exit(0);
}

main().catch((err) => {
  console.error('Simulator failed:', err);
  process.exit(1);
});
