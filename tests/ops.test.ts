import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FastifyInstance } from 'fastify';
import { buildApp } from '../src/app';
import { pool } from '../src/db/pool';
import { closeDispatchQueue } from '../src/modules/dispatch/dispatch.queue';
import {
  DispatchRuntime,
  startDispatchWorker,
} from '../src/modules/dispatch/dispatch.worker';
import { stopDemoRun } from '../src/modules/ops/demo.service';
import { trackingBroker } from '../src/modules/tracking/tracking.routes';
import { redis } from '../src/redis/client';
import { createAdminActor, resetTestState, signWebhook } from './helpers';

async function waitFor(fn: () => Promise<boolean>, timeoutMs = 10000): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe('Ops Dashboard, Dispatch Trace, Metrics & Demo Runner', () => {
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
    await stopDemoRun();
    await resetTestState();
  });

  afterAll(async () => {
    await stopDemoRun();
    await runtime.stop();
    await closeDispatchQueue();
    await trackingBroker.close();
    await app.close();
    await redis.quit();
    await pool.end();
  });

  async function seedActors(riders = 3) {
    const res = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders,
        restaurants: 1,
        customers: 1,
        near: { lat: 12.9716, lng: 77.5946 },
        rider_capacity: 1,
      }),
    });
    return (await res.json()) as {
      riders: Array<{ id: string; token: string; capacity: number }>;
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };
  }

  it('serves static Leaflet /ops page without a build step', async () => {
    const res = await fetch(`${baseUrl}/ops`);
    expect(res.status).toBe(200);
    expect(res.headers.get('content-type')).toContain('text/html');
    const html = await res.text();
    expect(html).toContain('leaflet');
    expect(html).toContain('openstreetmap.org');
    expect(html).toContain('Run demo');
    expect(html).toContain('/api/admin/ops/stream');
  });

  it('enforces admin auth on every new ops/admin route', async () => {
    const actors = await seedActors(1);
    const admin = await createAdminActor();
    const fakeOrderId = '00000000-0000-0000-0000-000000000001';
    const nonAdminTokens = [
      actors.customers[0].token,
      actors.restaurants[0].token,
      actors.riders[0].token,
    ];

    const protectedRoutes: Array<{ method: string; path: string }> = [
      { method: 'GET', path: '/api/admin/metrics' },
      { method: 'GET', path: `/api/admin/orders/${fakeOrderId}/dispatch-trace` },
      { method: 'GET', path: '/api/admin/ops/stream' },
      { method: 'POST', path: '/api/admin/demo/start' },
      { method: 'GET', path: '/api/admin/demo/status' },
    ];

    for (const r of protectedRoutes) {
      const unauth = await fetch(`${baseUrl}${r.path}`, { method: r.method });
      expect(unauth.status).toBe(401);

      for (const tok of nonAdminTokens) {
        const forbidden = await fetch(`${baseUrl}${r.path}`, {
          method: r.method,
          headers: { Authorization: `Bearer ${tok}` },
        });
        expect(forbidden.status).toBe(403);
      }
    }

    // Admin gets 200 on metrics, demo status, 404 on non-existent order trace
    const mRes = await fetch(`${baseUrl}/api/admin/metrics`, {
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(mRes.status).toBe(200);

    const dsRes = await fetch(`${baseUrl}/api/admin/demo/status`, {
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(dsRes.status).toBe(200);

    const trRes = await fetch(
      `${baseUrl}/api/admin/orders/${fakeOrderId}/dispatch-trace`,
      { headers: { Authorization: `Bearer ${admin.token}` } }
    );
    expect(trRes.status).toBe(404);
  });

  it('records dispatch-trace with skip/chosen reasons and computes SQL admin metrics & SSE ops events', async () => {
    const actors = await seedActors(3);
    const admin = await createAdminActor();
    const [dOffline, dFull, dFree] = actors.riders;
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    // Connect admin SSE stream
    const sseCtrl = new AbortController();
    const sseRes = await fetch(
      `${baseUrl}/api/admin/ops/stream?token=${admin.token}`,
      { signal: sseCtrl.signal }
    );
    expect(sseRes.status).toBe(200);
    expect(sseRes.headers.get('content-type')).toContain('text/event-stream');

    const sseReader = sseRes.body!.getReader();
    const decoder = new TextDecoder();
    const sseEvents: Array<{ event: string; data: Record<string, unknown> }> = [];
    let buf = '';
    const pump = (async () => {
      try {
        while (true) {
          const { value, done } = await sseReader.read();
          if (done) break;
          buf += decoder.decode(value, { stream: true });
          const frames = buf.split('\n\n');
          buf = frames.pop() ?? '';
          for (const frame of frames) {
            const lines = frame.split('\n');
            const evLine = lines.find((l) => l.startsWith('event: '));
            const dataLine = lines.find((l) => l.startsWith('data: '));
            if (evLine && dataLine) {
              sseEvents.push({
                event: evLine.slice(7).trim(),
                data: JSON.parse(dataLine.slice(6)),
              });
            }
          }
        }
      } catch {
        // aborted
      }
    })();

    // dOffline: ping then make stale > 60s
    await fetch(`${baseUrl}/api/riders/${dOffline.id}/location`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${dOffline.token}`,
      },
      body: JSON.stringify({ lat: 12.9716, lng: 77.5946 }),
    });
    await redis.zadd('riders:last_seen', Date.now() - 75_000, dOffline.id);

    // dFull: online, at capacity (load = 1, capacity = 1)
    await fetch(`${baseUrl}/api/riders/${dFull.id}/location`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${dFull.token}`,
      },
      body: JSON.stringify({ lat: 12.9717, lng: 77.5947 }),
    });
    await pool.query(`UPDATE riders SET load = 1 WHERE id = $1`, [dFull.id]);

    // dFree: online, free capacity
    await fetch(`${baseUrl}/api/riders/${dFree.id}/location`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${dFree.token}`,
      },
      body: JSON.stringify({ lat: 12.972, lng: 77.595 }),
    });

    // Create, pay, accept, and mark READY
    const oRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'trace-1',
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Curry', quantity: 1, unit_price: 300 }],
        delivery_location: { lat: 12.976, lng: 77.599 },
      }),
    });
    const order = (await oRes.json()) as { id: string; total: number };

    const pay = JSON.stringify({
      id: 'evt_trace_1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(pay),
      },
      body: pay,
    });
    await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${r1.token}`,
      },
      body: JSON.stringify({ status: 'ACCEPTED' }),
    });
    await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${r1.token}`,
      },
      body: JSON.stringify({ status: 'READY' }),
    });

    let offerId = '';
    await waitFor(async () => {
      const r = await fetch(`${baseUrl}/api/riders/${dFree.id}/offers`, {
        headers: { Authorization: `Bearer ${dFree.token}` },
      });
      const b = (await r.json()) as {
        offers: Array<{ offer_id: string; order_id: string }>;
      };
      if (b.offers.length > 0) {
        offerId = b.offers[0].offer_id;
        return true;
      }
      return false;
    });

    await fetch(`${baseUrl}/api/riders/${dFree.id}/offers/${offerId}/accept`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${dFree.token}` },
    });

    // Check dispatch trace
    await waitFor(async () => {
      const tr = await fetch(
        `${baseUrl}/api/admin/orders/${order.id}/dispatch-trace`,
        { headers: { Authorization: `Bearer ${admin.token}` } }
      );
      const b = (await tr.json()) as { rounds: Array<unknown> };
      return b.rounds.length >= 1;
    });

    const traceRes = await fetch(
      `${baseUrl}/api/admin/orders/${order.id}/dispatch-trace`,
      { headers: { Authorization: `Bearer ${admin.token}` } }
    );
    expect(traceRes.status).toBe(200);
    const trace = (await traceRes.json()) as {
      order_id: string;
      rounds: Array<{
        round: number;
        chosen_rider_id: string;
        candidates: Array<{
          rider_id: string;
          distance_m: number;
          load: number | null;
          outcome: string;
          reason: string;
        }>;
      }>;
    };
    const r0 = trace.rounds[0];
    expect(r0.chosen_rider_id).toBe(dFree.id);
    const byId = new Map(r0.candidates.map((c) => [c.rider_id, c]));
    expect(byId.get(dOffline.id)?.reason).toBe('offline');
    expect(byId.get(dFull.id)?.reason).toBe('at_capacity');
    expect(byId.get(dFree.id)?.outcome).toBe('chosen');
    expect(byId.get(dFree.id)?.reason).toBe('chosen');

    // Check admin metrics
    const mRes = await fetch(`${baseUrl}/api/admin/metrics`, {
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(mRes.status).toBe(200);
    const metrics = (await mRes.json()) as {
      orders_by_status: Record<string, number>;
      online_riders: number;
      queue_depth: { total: number };
      time_to_offer: { p50_ms: number; p95_ms: number; sample_count: number };
      double_assignments: number;
      capacity_violations: number;
    };
    expect(metrics.orders_by_status.READY).toBe(1);
    expect(metrics.online_riders).toBe(2);
    expect(metrics.double_assignments).toBe(0);
    expect(metrics.capacity_violations).toBe(0);
    expect(metrics.time_to_offer.sample_count).toBe(1);

    // Verify SSE received snapshot + offer + accept + location + order_status
    await new Promise((r) => setTimeout(r, 200));
    sseCtrl.abort();
    await pump;

    expect(sseEvents[0]?.event).toBe('snapshot');
    expect(
      sseEvents.some((e) => e.event === 'offer_event' && e.data.kind === 'offer')
    ).toBe(true);
    expect(
      sseEvents.some((e) => e.event === 'offer_event' && e.data.kind === 'accept')
    ).toBe(true);
  });

  it('starts a single admin demo run and rejects concurrent second start with 409', async () => {
    const admin = await createAdminActor();

    const start1 = await fetch(`${baseUrl}/api/admin/demo/start`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(start1.status).toBe(202);
    const body1 = (await start1.json()) as {
      running: boolean;
      total_riders: number;
      total_orders: number;
    };
    expect(body1.running).toBe(true);
    expect(body1.total_riders).toBe(20);
    expect(body1.total_orders).toBe(30);

    const start2 = await fetch(`${baseUrl}/api/admin/demo/start`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(start2.status).toBe(409);

    await stopDemoRun();
    const statusAfter = await fetch(`${baseUrl}/api/admin/demo/status`, {
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    const statusJson = (await statusAfter.json()) as { running: boolean };
    expect(statusJson.running).toBe(false);
  });
});
