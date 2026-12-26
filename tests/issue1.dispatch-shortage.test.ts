import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FastifyInstance } from 'fastify';
import { buildApp } from '../src/app';
import { pool } from '../src/db/pool';
import {
  closeDispatchQueue,
  getDispatchQueue,
} from '../src/modules/dispatch/dispatch.queue';
import {
  DispatchRuntime,
  startDispatchWorker,
} from '../src/modules/dispatch/dispatch.worker';
import { trackingBroker } from '../src/modules/tracking/tracking.routes';
import { redis } from '../src/redis/client';
import { resetTestState, signWebhook } from './helpers';

async function getTotalRedisCommands(): Promise<number> {
  const info = await redis.info('stats');
  const match = info.match(/total_commands_processed:(\d+)/);
  return match ? Number(match[1]) : 0;
}

describe('Issue 1: Bounded dispatch retries under 90s rider shortage', () => {
  let app: FastifyInstance;
  let baseUrl: string;
  let runtime: DispatchRuntime;

  beforeAll(async () => {
    app = await buildApp({ logger: false });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const addr = app.server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 3000;
    baseUrl = `http://127.0.0.1:${port}`;
    runtime = startDispatchWorker({ sweeperIntervalMs: 2000, concurrency: 10 });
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

  it('keeps delayed jobs and Redis commands/s flat over 90s with 20 riders and 60 READY orders, then offers within 5s once capacity frees', async () => {
    const actorsRes = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: 20,
        restaurants: 1,
        customers: 5,
        near: { lat: 12.9716, lng: 77.5946 },
        rider_capacity: 2,
      }),
    });
    expect(actorsRes.status).toBe(201);
    const actors = (await actorsRes.json()) as {
      riders: Array<{ id: string; token: string; capacity: number }>;
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };

    const r1 = actors.restaurants[0];

    // Ping all 20 riders online and keep them pinging every 5s
    let keepPinging = true;
    await Promise.all(
      actors.riders.map((rider, i) =>
        fetch(`${baseUrl}/api/riders/${rider.id}/location`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${rider.token}`,
          },
          body: JSON.stringify({
            lat: 12.9716 + (i % 5) * 0.001,
            lng: 77.5946 + Math.floor(i / 5) * 0.001,
          }),
        })
      )
    );

    const pinger = (async () => {
      while (keepPinging) {
        await new Promise((r) => setTimeout(r, 5000));
        if (!keepPinging) break;
        await Promise.all(
          actors.riders.map((rider, i) =>
            fetch(`${baseUrl}/api/riders/${rider.id}/location`, {
              method: 'POST',
              headers: {
                'Content-Type': 'application/json',
                Authorization: `Bearer ${rider.token}`,
              },
              body: JSON.stringify({
                lat: 12.9716 + (i % 5) * 0.001,
                lng: 77.5946 + Math.floor(i / 5) * 0.001,
              }),
            }).catch(() => {})
          )
        );
      }
    })();

    // Create 60 READY orders (total rider capacity = 40 -> 20 orders stay waiting)
    const orderIds = await Promise.all(
      Array.from({ length: 60 }, async (_, i) => {
        const cust = actors.customers[i % actors.customers.length];
        const oRes = await fetch(`${baseUrl}/api/orders`, {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${cust.token}`,
            'Idempotency-Key': `shortage-${i}`,
          },
          body: JSON.stringify({
            restaurant_id: r1.id,
            items: [{ name: 'Item', quantity: 1, unit_price: 200 }],
            delivery_location: { lat: 12.975, lng: 77.598 },
          }),
        });
        const o = (await oRes.json()) as { id: string; total: number };
        const payBody = JSON.stringify({
          id: `evt_shortage_${i}`,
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
      })
    );
    expect(orderIds.length).toBe(60);

    // Wait 3s for initial 40 offers to settle
    await new Promise((r) => setTimeout(r, 3000));

    const queue = getDispatchQueue();
    const samples: Array<{ tSec: number; delayed: number; opsPerSec: number }> = [];
    let prevCmds = await getTotalRedisCommands();
    let prevTime = Date.now();

    // Sample for 90s every 15s
    for (let step = 1; step <= 6; step++) {
      await new Promise((r) => setTimeout(r, 15000));
      const nowTime = Date.now();
      const nowCmds = await getTotalRedisCommands();
      const delayed = await queue.getDelayedCount();
      const opsPerSec = Math.round(((nowCmds - prevCmds) * 1000) / (nowTime - prevTime));
      samples.push({ tSec: step * 15, delayed, opsPerSec });
      prevCmds = nowCmds;
      prevTime = nowTime;
    }

    console.log('Shortage 90s samples:', samples);

    // Delayed jobs must never grow past active offers (<= 40), and ops/sec must remain flat and low
    for (const s of samples) {
      expect(s.delayed).toBeLessThanOrEqual(45);
      expect(s.opsPerSec).toBeLessThan(2000);
    }
    const firstWindowOps = samples[0].opsPerSec;
    const lastWindowOps = samples[samples.length - 1].opsPerSec;
    expect(lastWindowOps).toBeLessThanOrEqual(Math.max(firstWindowOps * 2, 1000));

    // Accept & deliver 20 active offers to free 20 slots; waiting orders must be offered within 5s
    let freedCount = 0;
    const freeStart = Date.now();
    for (const rider of actors.riders) {
      if (freedCount >= 20) break;
      const offRes = await fetch(`${baseUrl}/api/riders/${rider.id}/offers`, {
        headers: { Authorization: `Bearer ${rider.token}` },
      });
      const { offers } = (await offRes.json()) as {
        offers: Array<{ offer_id: string; order_id: string }>;
      };
      for (const off of offers) {
        if (freedCount >= 20) break;
        const accRes = await fetch(
          `${baseUrl}/api/riders/${rider.id}/offers/${off.offer_id}/accept`,
          {
            method: 'POST',
            headers: { Authorization: `Bearer ${rider.token}` },
          }
        );
        if (accRes.status === 200) {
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
          freedCount++;
        }
      }
    }
    expect(freedCount).toBe(20);

    // Wait up to 5s from freeing capacity for all remaining 20 waiting orders to get PENDING offers
    let allOffered = false;
    while (Date.now() - freeStart < 5000) {
      const res = await pool.query<{ cnt: string }>(
        `SELECT count(*)::text AS cnt FROM offers WHERE status = 'PENDING'`
      );
      if (Number(res.rows[0].cnt) === 40) {
        allOffered = true;
        break;
      }
      await new Promise((r) => setTimeout(r, 150));
    }

    keepPinging = false;
    await pinger;
    expect(allOffered).toBe(true);
  }, 140_000);
});
