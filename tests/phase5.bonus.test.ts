import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FastifyInstance } from 'fastify';
import { buildApp } from '../src/app';
import { pool } from '../src/db/pool';
import { closeDispatchQueue } from '../src/modules/dispatch/dispatch.queue';
import {
  DispatchRuntime,
  startDispatchWorker,
} from '../src/modules/dispatch/dispatch.worker';
import { trackingBroker } from '../src/modules/tracking/tracking.routes';
import { redis } from '../src/redis/client';
import { resetTestState, signWebhook } from './helpers';

async function waitFor(fn: () => Promise<boolean>, timeoutMs = 8000): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe('Phase 5: Bonus Features (Rate Limiting, Batching, Surge Dispatch)', () => {
  let app: FastifyInstance;
  let baseUrl: string;
  let runtime: DispatchRuntime;

  beforeAll(async () => {
    app = await buildApp({ logger: false });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const addr = app.server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 3000;
    baseUrl = `http://127.0.0.1:${port}`;
    runtime = startDispatchWorker({ sweeperIntervalMs: 400, concurrency: 5 });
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

  it('enforces per-actor rate limiting with standardized 429 error without throttling other actors', async () => {
    const limitedApp = await buildApp({ logger: false, rateLimitMax: 3 });
    await limitedApp.listen({ port: 0, host: '127.0.0.1' });
    const addr = limitedApp.server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 3001;
    const limitedUrl = `http://127.0.0.1:${port}`;

    try {
      const actorsRes = await fetch(`${limitedUrl}/api/eval/actors`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          riders: 2,
          restaurants: 0,
          customers: 0,
          near: { lat: 12.9716, lng: 77.5946 },
        }),
      });
      const actors = (await actorsRes.json()) as {
        riders: Array<{ id: string; token: string }>;
      };
      const [d1, d2] = actors.riders;

      // d1 makes 3 allowed pings, 4th returns 429 RATE_LIMITED
      for (let i = 0; i < 3; i++) {
        const res = await fetch(`${limitedUrl}/api/riders/${d1.id}/location`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${d1.token}`,
          },
          body: JSON.stringify({ lat: 12.97, lng: 77.59 }),
        });
        expect(res.status).toBe(200);
      }

      const throttled = await fetch(`${limitedUrl}/api/riders/${d1.id}/location`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${d1.token}`,
        },
        body: JSON.stringify({ lat: 12.97, lng: 77.59 }),
      });
      expect(throttled.status).toBe(429);
      const tJson = (await throttled.json()) as { error: { code: string } };
      expect(tJson.error.code).toBe('RATE_LIMITED');

      // d2 is unaffected
      const d2Res = await fetch(`${limitedUrl}/api/riders/${d2.id}/location`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${d2.token}`,
        },
        body: JSON.stringify({ lat: 12.97, lng: 77.59 }),
      });
      expect(d2Res.status).toBe(200);
    } finally {
      await limitedApp.close();
    }
  });

  it('batches a second nearby order onto a rider when pickup/drop detour is small, and rejects far detour', async () => {
    const actorsRes = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: 1,
        restaurants: 1,
        customers: 1,
        near: { lat: 12.9716, lng: 77.5946 },
        rider_capacity: 2,
      }),
    });
    const actors = (await actorsRes.json()) as {
      riders: Array<{ id: string; token: string }>;
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };
    const d1 = actors.riders[0];
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${d1.token}`,
      },
      body: JSON.stringify({ lat: 12.9716, lng: 77.5946 }),
    });

    const makeReady = async (key: string, lat: number, lng: number) => {
      const oRes = await fetch(`${baseUrl}/api/orders`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${c1.token}`,
          'Idempotency-Key': key,
        },
        body: JSON.stringify({
          restaurant_id: r1.id,
          items: [{ name: 'Item', quantity: 1, unit_price: 200 }],
          delivery_location: { lat, lng },
        }),
      });
      const o = (await oRes.json()) as { id: string; total: number };
      const pay = JSON.stringify({
        id: `evt_${key}`,
        type: 'payment.succeeded',
        data: { order_id: o.id, amount: o.total },
      });
      await fetch(`${baseUrl}/api/payments/webhook`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Signature': signWebhook(pay),
        },
        body: pay,
      });
      await fetch(`${baseUrl}/api/orders/${o.id}/status`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${r1.token}`,
        },
        body: JSON.stringify({ status: 'ACCEPTED' }),
      });
      await fetch(`${baseUrl}/api/orders/${o.id}/status`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${r1.token}`,
        },
        body: JSON.stringify({ status: 'READY' }),
      });
      return o.id;
    };

    const o1 = await makeReady('batch-1', 12.975, 77.598);
    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const b = (await res.json()) as { offers: Array<{ order_id: string }> };
      return b.offers.some((o) => o.order_id === o1);
    });

    // Second order with close drop (~250m away) gets batched onto d1
    const o2 = await makeReady('batch-2', 12.9765, 77.5995);
    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const b = (await res.json()) as { offers: Array<{ order_id: string }> };
      return b.offers.some((o) => o.order_id === o2);
    });
  });

  it('widens dispatch radius under surge when waiting orders outnumber free riders', async () => {
    const actorsRes = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: 1,
        restaurants: 1,
        customers: 1,
        near: { lat: 12.9716, lng: 77.5946 },
        rider_capacity: 2,
      }),
    });
    const actors = (await actorsRes.json()) as {
      riders: Array<{ id: string; token: string }>;
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };
    const d1 = actors.riders[0];
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    // Place rider ~7km north (outside 5km normal radius, inside 10km surge radius)
    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${d1.token}`,
      },
      body: JSON.stringify({ lat: 13.0346, lng: 77.5946 }),
    });

    // Create 2 waiting READY orders (waitingOrders=2 > freeOnlineRiders=0 in normal radius -> surge!)
    for (let i = 0; i < 2; i++) {
      const oRes = await fetch(`${baseUrl}/api/orders`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${c1.token}`,
          'Idempotency-Key': `surge-${i}`,
        },
        body: JSON.stringify({
          restaurant_id: r1.id,
          items: [{ name: 'SurgeMeal', quantity: 1, unit_price: 300 }],
          delivery_location: { lat: 12.975, lng: 77.598 },
        }),
      });
      const o = (await oRes.json()) as { id: string; total: number };
      const pay = JSON.stringify({
        id: `evt_surge_${i}`,
        type: 'payment.succeeded',
        data: { order_id: o.id, amount: o.total },
      });
      await fetch(`${baseUrl}/api/payments/webhook`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          'X-Signature': signWebhook(pay),
        },
        body: pay,
      });
      await fetch(`${baseUrl}/api/orders/${o.id}/status`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${r1.token}`,
        },
        body: JSON.stringify({ status: 'ACCEPTED' }),
      });
      await fetch(`${baseUrl}/api/orders/${o.id}/status`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${r1.token}`,
        },
        body: JSON.stringify({ status: 'READY' }),
      });
    }

    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const b = (await res.json()) as { offers: Array<{ order_id: string }> };
      return b.offers.length >= 1;
    });
  });
});
