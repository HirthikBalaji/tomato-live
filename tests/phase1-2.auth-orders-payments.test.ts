import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FastifyInstance } from 'fastify';
import { buildApp } from '../src/app';
import { pool } from '../src/db/pool';
import { closeDispatchQueue } from '../src/modules/dispatch/dispatch.queue';
import { trackingBroker } from '../src/modules/tracking/tracking.routes';
import { redis } from '../src/redis/client';
import { createAdminActor, resetTestState, signWebhook } from './helpers';

describe('Phase 1 & 2: Auth, Eval, Orders, Idempotency, State Machine, Webhooks', () => {
  let app: FastifyInstance;
  let baseUrl: string;

  beforeAll(async () => {
    app = await buildApp({ logger: false });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const addr = app.server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 3000;
    baseUrl = `http://127.0.0.1:${port}`;
  });

  beforeEach(async () => {
    await resetTestState();
  });

  afterAll(async () => {
    await closeDispatchQueue();
    await trackingBroker.close();
    await app.close();
    await redis.quit();
    await pool.end();
  });

  async function seedActors() {
    const resp = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: 2,
        restaurants: 2,
        customers: 2,
        near: { lat: 12.9716, lng: 77.5946 },
        rider_capacity: 2,
      }),
    });
    expect(resp.status).toBe(201);
    return (await resp.json()) as {
      riders: Array<{ id: string; token: string; capacity: number }>;
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };
  }

  it('serves OpenAPI docs at /docs and returns standardized error format on 404 and validation errors', async () => {
    const docsRes = await fetch(`${baseUrl}/docs`);
    expect(docsRes.status).toBe(200);

    const notFoundRes = await fetch(`${baseUrl}/api/does-not-exist`);
    expect(notFoundRes.status).toBe(404);
    const nfJson = (await notFoundRes.json()) as {
      error: { code: string; message: string; details: unknown };
    };
    expect(nfJson.error.code).toBe('NOT_FOUND');
    expect(typeof nfJson.error.message).toBe('string');

    const actors = await seedActors();
    const badBodyRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${actors.customers[0].token}`,
        'Idempotency-Key': 'bad-body-1',
      },
      body: JSON.stringify({ restaurant_id: 'not-a-uuid', items: [] }),
    });
    expect(badBodyRes.status).toBe(400);
    const badJson = (await badBodyRes.json()) as {
      error: { code: string; message: string; details: unknown };
    };
    expect(badJson.error.code).toBe('VALIDATION_ERROR');
    expect(badJson.error.details).toBeTruthy();
  });

  it('enforces ownership across customers, restaurants, and riders', async () => {
    const actors = await seedActors();
    const [c1, c2] = actors.customers;
    const [r1, r2] = actors.restaurants;
    const [d1, d2] = actors.riders;

    const createRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'own-1',
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Dosa', quantity: 2, unit_price: 150 }],
        delivery_location: { lat: 12.975, lng: 77.6 },
      }),
    });
    expect(createRes.status).toBe(201);
    const order = (await createRes.json()) as { id: string; total: number };
    expect(order.total).toBe(300);

    // c2 cannot read c1's order
    const c2Get = await fetch(`${baseUrl}/api/orders/${order.id}`, {
      headers: { Authorization: `Bearer ${c2.token}` },
    });
    expect(c2Get.status).toBe(403);

    // r2 cannot transition r1's order
    const r2Accept = await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${r2.token}`,
      },
      body: JSON.stringify({ status: 'ACCEPTED' }),
    });
    expect(r2Accept.status).toBe(403);

    // d1 cannot ping location for d2
    const d1PingD2 = await fetch(`${baseUrl}/api/riders/${d2.id}/location`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${d1.token}`,
      },
      body: JSON.stringify({ lat: 12.97, lng: 77.59 }),
    });
    expect(d1PingD2.status).toBe(403);

    // d1 cannot read d2 offers
    const d1OffersD2 = await fetch(`${baseUrl}/api/riders/${d2.id}/offers`, {
      headers: { Authorization: `Bearer ${d1.token}` },
    });
    expect(d1OffersD2.status).toBe(403);
  });

  it('handles parallel Idempotency-Key safely and rejects reused key with different body', async () => {
    const actors = await seedActors();
    const c1 = actors.customers[0];
    const r1 = actors.restaurants[0];

    const payload = {
      restaurant_id: r1.id,
      items: [
        { name: 'Idli', quantity: 3, unit_price: 100 },
        { name: 'Coffee', quantity: 1, unit_price: 50 },
      ],
      delivery_location: { lat: 12.975, lng: 77.6 },
    };

    const responses = await Promise.all(
      Array.from({ length: 10 }, () =>
        fetch(`${baseUrl}/api/orders`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${c1.token}`,
            'Idempotency-Key': 'parallel-key-1',
          },
          body: JSON.stringify(payload),
        })
      )
    );

    const bodies = await Promise.all(
      responses.map(async (r) => {
        expect([200, 201]).toContain(r.status);
        return (await r.json()) as { id: string; total: number };
      })
    );

    const uniqueIds = new Set(bodies.map((b) => b.id));
    expect(uniqueIds.size).toBe(1);
    expect(bodies[0].total).toBe(350);

    const dbCount = await pool.query<{ cnt: string }>(
      `SELECT count(*)::text AS cnt FROM orders`
    );
    expect(dbCount.rows[0].cnt).toBe('1');

    // Different body with same key -> 409
    const conflictRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'parallel-key-1',
      },
      body: JSON.stringify({
        ...payload,
        items: [{ name: 'Idli', quantity: 4, unit_price: 100 }],
      }),
    });
    expect(conflictRes.status).toBe(409);
  });

  it('verifies payment webhooks: forged, stale, wrong amount, valid, and replay', async () => {
    const actors = await seedActors();
    const c1 = actors.customers[0];
    const r1 = actors.restaurants[0];

    const orderRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'pay-1',
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Biryani', quantity: 1, unit_price: 450 }],
        delivery_location: { lat: 12.975, lng: 77.6 },
      }),
    });
    const order = (await orderRes.json()) as { id: string; total: number };

    // Forged signature
    const rawValid = JSON.stringify({
      id: 'evt_forged',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    const forgedRes = await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': `t=${Math.floor(Date.now() / 1000)},v1=${'0'.repeat(64)}`,
      },
      body: rawValid,
    });
    expect(forgedRes.status).toBe(401);

    // Stale timestamp (>300s old)
    const staleTs = Math.floor(Date.now() / 1000) - 350;
    const staleRes = await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(rawValid, staleTs),
      },
      body: rawValid,
    });
    expect(staleRes.status).toBe(401);

    // Wrong amount
    const wrongAmtBody = JSON.stringify({
      id: 'evt_wrong_amt',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total + 1 },
    });
    const wrongAmtRes = await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(wrongAmtBody),
      },
      body: wrongAmtBody,
    });
    expect(wrongAmtRes.status).toBe(400);

    // Valid webhook
    const okBody = JSON.stringify({
      id: 'evt_ok_1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    const okRes = await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(okBody),
      },
      body: okBody,
    });
    expect(okRes.status).toBe(200);
    const okJson = (await okRes.json()) as { duplicate: boolean };
    expect(okJson.duplicate).toBe(false);

    // Replay same event id -> 200 duplicate:true
    const replayRes = await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(okBody),
      },
      body: okBody,
    });
    expect(replayRes.status).toBe(200);
    const replayJson = (await replayRes.json()) as { duplicate: boolean };
    expect(replayJson.duplicate).toBe(true);
  });

  it('rejects every illegal state transition with 409 and logs valid transitions', async () => {
    const actors = await seedActors();
    const admin = await createAdminActor();
    const c1 = actors.customers[0];
    const r1 = actors.restaurants[0];
    const d1 = actors.riders[0];

    const createOrder = async (key: string) => {
      const res = await fetch(`${baseUrl}/api/orders`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${c1.token}`,
          'Idempotency-Key': key,
        },
        body: JSON.stringify({
          restaurant_id: r1.id,
          items: [{ name: 'Roll', quantity: 1, unit_price: 200 }],
          delivery_location: { lat: 12.98, lng: 77.61 },
        }),
      });
      return (await res.json()) as { id: string; total: number };
    };

    const payOrder = async (orderId: string, total: number, evtId: string) => {
      const raw = JSON.stringify({
        id: evtId,
        type: 'payment.succeeded',
        data: { order_id: orderId, amount: total },
      });
      const res = await fetch(`${baseUrl}/api/payments/webhook`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Signature': signWebhook(raw),
        },
        body: raw,
      });
      expect(res.status).toBe(200);
    };

    const setStatus = (orderId: string, token: string, status: string) =>
      fetch(`${baseUrl}/api/orders/${orderId}/status`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${token}`,
        },
        body: JSON.stringify({ status }),
      });

    // 1. Cannot ACCEPT before payment succeeds
    const o1 = await createOrder('sm-1');
    expect((await setStatus(o1.id, r1.token, 'ACCEPTED')).status).toBe(409);

    // 2. Illegal transitions from PLACED
    await payOrder(o1.id, o1.total, 'evt_sm_1');
    expect((await setStatus(o1.id, r1.token, 'READY')).status).toBe(409);
    expect((await setStatus(o1.id, d1.token, 'PICKED_UP')).status).toBe(409);
    expect((await setStatus(o1.id, d1.token, 'DELIVERED')).status).toBe(409);

    // PLACED -> ACCEPTED
    expect((await setStatus(o1.id, r1.token, 'ACCEPTED')).status).toBe(200);
    expect((await setStatus(o1.id, r1.token, 'ACCEPTED')).status).toBe(409);
    expect((await setStatus(o1.id, d1.token, 'PICKED_UP')).status).toBe(409);
    expect((await setStatus(o1.id, d1.token, 'DELIVERED')).status).toBe(409);

    // ACCEPTED -> READY
    expect((await setStatus(o1.id, r1.token, 'READY')).status).toBe(200);
    expect((await setStatus(o1.id, r1.token, 'ACCEPTED')).status).toBe(409);
    expect((await setStatus(o1.id, r1.token, 'READY')).status).toBe(409);
    expect((await setStatus(o1.id, d1.token, 'DELIVERED')).status).toBe(409);
    // Customer cannot cancel from READY
    expect((await setStatus(o1.id, c1.token, 'CANCELLED')).status).toBe(409);

    // Assign rider directly for state machine test, then PICKED_UP -> DELIVERED
    await pool.query(`UPDATE orders SET rider_id = $1 WHERE id = $2`, [d1.id, o1.id]);
    expect((await setStatus(o1.id, d1.token, 'DELIVERED')).status).toBe(409);
    expect((await setStatus(o1.id, d1.token, 'PICKED_UP')).status).toBe(200);
    // Cannot cancel after PICKED_UP (even admin/restaurant)
    expect((await setStatus(o1.id, r1.token, 'CANCELLED')).status).toBe(409);
    expect((await setStatus(o1.id, admin.token, 'CANCELLED')).status).toBe(409);
    expect((await setStatus(o1.id, r1.token, 'READY')).status).toBe(409);

    // PICKED_UP -> DELIVERED
    expect((await setStatus(o1.id, d1.token, 'DELIVERED')).status).toBe(200);
    for (const [tok, st] of [
      [r1.token, 'ACCEPTED'],
      [r1.token, 'READY'],
      [d1.token, 'PICKED_UP'],
      [admin.token, 'CANCELLED'],
    ] as const) {
      expect((await setStatus(o1.id, tok, st)).status).toBe(409);
    }

    // Check order_events log
    const events = await pool.query<{ to_status: string }>(
      `SELECT to_status FROM order_events WHERE order_id = $1 ORDER BY id ASC`,
      [o1.id]
    );
    expect(events.rows.map((e) => e.to_status)).toEqual([
      'PLACED',
      'PLACED', // payment_webhook event
      'ACCEPTED',
      'READY',
      'PICKED_UP',
      'DELIVERED',
    ]);

    // Customer can cancel from PLACED or ACCEPTED; restaurant/admin can cancel from READY
    const o2 = await createOrder('sm-2');
    expect((await setStatus(o2.id, c1.token, 'CANCELLED')).status).toBe(200);
    expect((await setStatus(o2.id, r1.token, 'ACCEPTED')).status).toBe(409);

    const o3 = await createOrder('sm-3');
    await payOrder(o3.id, o3.total, 'evt_sm_3');
    expect((await setStatus(o3.id, r1.token, 'ACCEPTED')).status).toBe(200);
    expect((await setStatus(o3.id, r1.token, 'READY')).status).toBe(200);
    expect((await setStatus(o3.id, admin.token, 'CANCELLED')).status).toBe(200);
  });

  it('GET / redirects to /docs and GET /health returns 200', async () => {
    const rootRes = await fetch(`${baseUrl}/`, { redirect: 'manual' });
    expect(rootRes.status).toBe(302);
    expect(rootRes.headers.get('location')).toBe('/docs');

    const healthRes = await fetch(`${baseUrl}/health`);
    expect(healthRes.status).toBe(200);
    expect(await healthRes.json()).toEqual({ ok: true });
  });
});
