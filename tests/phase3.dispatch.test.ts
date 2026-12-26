import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FastifyInstance } from 'fastify';
import { buildApp } from '../src/app';
import { pool } from '../src/db/pool';
import { closeDispatchQueue } from '../src/modules/dispatch/dispatch.queue';
import {
  DispatchRuntime,
  runDispatchSweeperTick,
  startDispatchWorker,
} from '../src/modules/dispatch/dispatch.worker';
import { trackingBroker } from '../src/modules/tracking/tracking.routes';
import { redis } from '../src/redis/client';
import { resetTestState, signWebhook } from './helpers';

async function waitFor(
  fn: () => Promise<boolean>,
  timeoutMs = 10000,
  intervalMs = 100
): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe('Phase 3: Rider Locations & Postgres-Backed Dispatch', () => {
  let app: FastifyInstance;
  let baseUrl: string;
  let runtime: DispatchRuntime;

  beforeAll(async () => {
    app = await buildApp({ logger: false });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const addr = app.server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 3000;
    baseUrl = `http://127.0.0.1:${port}`;
    runtime = startDispatchWorker({ sweeperIntervalMs: 500, concurrency: 10 });
  });

  beforeEach(async () => {
    await resetTestState();
  });

  afterAll(async () => {
    await runtime.stop();
    await closeDispatchQueue();
    await trackingBroker.close();
    await app.close();
    await redis.quit();
    await pool.end();
  });

  async function seedActors(opts: {
    riders: number;
    restaurants: number;
    customers: number;
    capacity?: number;
  }) {
    const res = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: opts.riders,
        restaurants: opts.restaurants,
        customers: opts.customers,
        near: { lat: 12.9716, lng: 77.5946 },
        rider_capacity: opts.capacity ?? 2,
      }),
    });
    expect(res.status).toBe(201);
    return (await res.json()) as {
      riders: Array<{ id: string; token: string; capacity: number }>;
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };
  }

  async function createPaidReadyOrder(
    customerToken: string,
    restaurantId: string,
    restaurantToken: string,
    key: string
  ) {
    const createRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${customerToken}`,
        'Idempotency-Key': key,
      },
      body: JSON.stringify({
        restaurant_id: restaurantId,
        items: [{ name: 'Meal', quantity: 1, unit_price: 250 }],
        delivery_location: { lat: 12.978, lng: 77.602 },
      }),
    });
    const order = (await createRes.json()) as { id: string; total: number };

    const rawPay = JSON.stringify({
      id: `evt_${key}`,
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(rawPay),
      },
      body: rawPay,
    });

    await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${restaurantToken}`,
      },
      body: JSON.stringify({ status: 'ACCEPTED' }),
    });

    await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${restaurantToken}`,
      },
      body: JSON.stringify({ status: 'READY' }),
    });

    return order.id;
  }

  async function pingRider(riderId: string, token: string, lat = 12.9716, lng = 77.5946) {
    const res = await fetch(`${baseUrl}/api/riders/${riderId}/location`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${token}`,
      },
      body: JSON.stringify({ lat, lng }),
    });
    expect(res.status).toBe(200);
  }

  it('keeps riders offline until first ping, writes zero Postgres queries per ping, and sweeps silent riders', async () => {
    const actors = await seedActors({ riders: 2, restaurants: 1, customers: 1 });
    const [d1, d2] = actors.riders;

    // Riders start offline
    expect(await redis.zscore('riders:last_seen', d1.id)).toBeNull();
    expect(await redis.geopos('riders:geo', d1.id)).toEqual([null]);

    // Spy on pool.query during location ping -> 0 Postgres queries
    const querySpy = vi.spyOn(pool, 'query');
    await pingRider(d1.id, d1.token);
    expect(querySpy).not.toHaveBeenCalled();
    querySpy.mockRestore();

    expect(await redis.zscore('riders:last_seen', d1.id)).not.toBeNull();

    // Mark d1 stale (>60s ago) and keep d2 fresh
    await pingRider(d2.id, d2.token);
    await redis.zadd('riders:last_seen', Date.now() - 65_000, d1.id);

    await runDispatchSweeperTick();
    expect(await redis.zscore('riders:last_seen', d1.id)).toBeNull();
    expect(await redis.geopos('riders:geo', d1.id)).toEqual([null]);
    expect(await redis.zscore('riders:last_seen', d2.id)).not.toBeNull();
  });

  it('parallel dispatch never double-assigns or exceeds rider capacity, and frees capacity on delivery', async () => {
    // 5 riders * capacity 2 = 10 max concurrent orders; 16 orders dispatched in parallel
    const actors = await seedActors({
      riders: 5,
      restaurants: 1,
      customers: 1,
      capacity: 2,
    });
    const c1 = actors.customers[0];
    const r1 = actors.restaurants[0];

    await Promise.all(
      actors.riders.map((d, idx) =>
        pingRider(d.id, d.token, 12.9716 + idx * 0.001, 77.5946 + idx * 0.001)
      )
    );

    const t0 = Date.now();
    const orderIds = await Promise.all(
      Array.from({ length: 16 }, (_, i) =>
        createPaidReadyOrder(c1.token, r1.id, r1.token, `par-${i}`)
      )
    );

    // Wait until all 10 capacity slots are filled with PENDING offers
    await waitFor(async () => {
      const res = await pool.query<{ cnt: string }>(
        `SELECT count(*)::text AS cnt FROM offers WHERE status = 'PENDING'`
      );
      return Number(res.rows[0].cnt) === 10;
    });
    expect(Date.now() - t0).toBeLessThan(3000);

    // Verify invariants: no rider load > capacity, no order has >1 active offer
    const ridersState = await pool.query<{ id: string; load: number; capacity: number }>(
      `SELECT id, load, capacity FROM riders`
    );
    for (const r of ridersState.rows) {
      expect(r.load).toBeGreaterThanOrEqual(0);
      expect(r.load).toBeLessThanOrEqual(r.capacity);
    }
    const totalLoad = ridersState.rows.reduce((s, r) => s + r.load, 0);
    expect(totalLoad).toBe(10);

    const dupOffers = await pool.query<{ order_id: string }>(
      `SELECT order_id FROM offers WHERE status IN ('PENDING','ACCEPTED') GROUP BY order_id HAVING count(*) > 1`
    );
    expect(dupOffers.rowCount).toBe(0);

    // Accept, pick up, and deliver the 10 active offers, then verify remaining 6 get dispatched & delivered
    const deliveredSet = new Set<string>();
    await waitFor(async () => {
      for (const rider of actors.riders) {
        const offRes = await fetch(`${baseUrl}/api/riders/${rider.id}/offers`, {
          headers: { Authorization: `Bearer ${rider.token}` },
        });
        const { offers } = (await offRes.json()) as {
          offers: Array<{ offer_id: string; order_id: string }>;
        };
        for (const off of offers) {
          const acc = await fetch(
            `${baseUrl}/api/riders/${rider.id}/offers/${off.offer_id}/accept`,
            {
              method: 'POST',
              headers: { Authorization: `Bearer ${rider.token}` },
            }
          );
          if (acc.status === 200) {
            await fetch(`${baseUrl}/api/orders/${off.order_id}/status`, {
              method: 'POST',
              headers: {
                'Content-Type': 'application/json',
                Authorization: `Bearer ${rider.token}`,
              },
              body: JSON.stringify({ status: 'PICKED_UP' }),
            });
            await fetch(`${baseUrl}/api/orders/${off.order_id}/status`, {
              method: 'POST',
              headers: {
                'Content-Type': 'application/json',
                Authorization: `Bearer ${rider.token}`,
              },
              body: JSON.stringify({ status: 'DELIVERED' }),
            });
            deliveredSet.add(off.order_id);
          }
        }
      }
      return deliveredSet.size === orderIds.length;
    }, 15000, 150);

    const finalRiders = await pool.query<{ load: number }>(`SELECT load FROM riders`);
    for (const r of finalRiders.rows) {
      expect(r.load).toBe(0);
    }
  });

  it('handles concurrent accepts of one offer idempotently for winner and rejects others with 409', async () => {
    const actors = await seedActors({ riders: 2, restaurants: 1, customers: 1 });
    const [d1, d2] = actors.riders;
    await pingRider(d1.id, d1.token, 12.9716, 77.5946);

    const orderId = await createPaidReadyOrder(
      actors.customers[0].token,
      actors.restaurants[0].id,
      actors.restaurants[0].token,
      'conc-accept-1'
    );

    let offerId = '';
    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const body = (await res.json()) as {
        offers: Array<{ offer_id: string; order_id: string }>;
      };
      if (body.offers.length > 0) {
        offerId = body.offers[0].offer_id;
        return true;
      }
      return false;
    });

    // 8 concurrent accepts by winner + 2 attempts by d2 (not owner)
    const results = await Promise.all([
      ...Array.from({ length: 8 }, () =>
        fetch(`${baseUrl}/api/riders/${d1.id}/offers/${offerId}/accept`, {
          method: 'POST',
          headers: { Authorization: `Bearer ${d1.token}` },
        })
      ),
      fetch(`${baseUrl}/api/riders/${d2.id}/offers/${offerId}/accept`, {
        method: 'POST',
        headers: { Authorization: `Bearer ${d2.token}` },
      }),
    ]);

    for (let i = 0; i < 8; i++) {
      expect(results[i].status).toBe(200);
    }
    expect(results[8].status).toBe(409);

    const riderRow = await pool.query<{ load: number }>(
      `SELECT load FROM riders WHERE id = $1`,
      [d1.id]
    );
    expect(riderRow.rows[0].load).toBe(1);

    const ordRow = await pool.query<{ rider_id: string }>(
      `SELECT rider_id FROM orders WHERE id = $1`,
      [orderId]
    );
    expect(ordRow.rows[0].rider_id).toBe(d1.id);
  });

  it('expires offers after timeout, rejects late accept with 409 OFFER_EXPIRED, and offers to next rider', async () => {
    const actors = await seedActors({ riders: 2, restaurants: 1, customers: 1 });
    const [d1, d2] = actors.riders;
    // d1 is closer to restaurant than d2
    await pingRider(d1.id, d1.token, 12.9716, 77.5946);
    await pingRider(d2.id, d2.token, 12.975, 77.598);

    const orderId = await createPaidReadyOrder(
      actors.customers[0].token,
      actors.restaurants[0].id,
      actors.restaurants[0].token,
      'expire-1'
    );

    let d1OfferId = '';
    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const body = (await res.json()) as {
        offers: Array<{ offer_id: string; order_id: string }>;
      };
      if (body.offers.length === 1) {
        d1OfferId = body.offers[0].offer_id;
        return true;
      }
      return false;
    });

    // Fast-forward expiry timestamp in DB so sweeper/expiry catches it without waiting 30s
    await pool.query(
      `UPDATE offers SET expires_at = now() - interval '1 second' WHERE id = $1`,
      [d1OfferId]
    );

    // Late accept must return 409 OFFER_EXPIRED
    const lateAcceptRes = await fetch(
      `${baseUrl}/api/riders/${d1.id}/offers/${d1OfferId}/accept`,
      {
        method: 'POST',
        headers: { Authorization: `Bearer ${d1.token}` },
      }
    );
    expect(lateAcceptRes.status).toBe(409);
    const lateJson = (await lateAcceptRes.json()) as { error: { code: string } };
    expect(lateJson.error.code).toBe('OFFER_EXPIRED');

    // Sweeper / expiry releases d1 capacity and dispatches to d2
    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/riders/${d2.id}/offers`, {
        headers: { Authorization: `Bearer ${d2.token}` },
      });
      const body = (await res.json()) as {
        offers: Array<{ offer_id: string; order_id: string }>;
      };
      return body.offers.some((o) => o.order_id === orderId);
    });

    const d1Load = await pool.query<{ load: number }>(
      `SELECT load FROM riders WHERE id = $1`,
      [d1.id]
    );
    expect(d1Load.rows[0].load).toBe(0);
  });

  it('handles accept racing cancellation cleanly and releases capacity exactly once', async () => {
    const actors = await seedActors({ riders: 1, restaurants: 1, customers: 1 });
    const d1 = actors.riders[0];
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    await pingRider(d1.id, d1.token);

    for (let i = 0; i < 5; i++) {
      const orderId = await createPaidReadyOrder(
        c1.token,
        r1.id,
        r1.token,
        `race-cancel-${i}`
      );

      let offerId = '';
      await waitFor(async () => {
        const res = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
          headers: { Authorization: `Bearer ${d1.token}` },
        });
        const body = (await res.json()) as {
          offers: Array<{ offer_id: string; order_id: string }>;
        };
        const found = body.offers.find((o) => o.order_id === orderId);
        if (found) {
          offerId = found.offer_id;
          return true;
        }
        return false;
      });

      const [acceptRes, cancelRes] = await Promise.all([
        fetch(`${baseUrl}/api/riders/${d1.id}/offers/${offerId}/accept`, {
          method: 'POST',
          headers: { Authorization: `Bearer ${d1.token}` },
        }),
        fetch(`${baseUrl}/api/orders/${orderId}/status`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${r1.token}`,
          },
          body: JSON.stringify({ status: 'CANCELLED', reason: 'out of stock' }),
        }),
      ]);

      expect(cancelRes.status).toBe(200);
      expect([200, 409]).toContain(acceptRes.status);

      const riderRes = await pool.query<{ load: number }>(
        `SELECT load FROM riders WHERE id = $1`,
        [d1.id]
      );
      expect(riderRes.rows[0].load).toBe(0);

      const ordRes = await pool.query<{ status: string }>(
        `SELECT status FROM orders WHERE id = $1`,
        [orderId]
      );
      expect(ordRes.rows[0].status).toBe('CANCELLED');
    }
  });
});
