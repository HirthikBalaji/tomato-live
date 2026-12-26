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
import { createAdminActor, resetTestState, signWebhook } from './helpers';

describe('Ops Console Wow Features Integration Suite', () => {
  let app: FastifyInstance;
  let baseUrl: string;
  let runtime: DispatchRuntime;

  beforeAll(async () => {
    app = await buildApp({ logger: false });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const addr = app.server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 3000;
    baseUrl = `http://127.0.0.1:${port}`;
    runtime = startDispatchWorker({ sweeperIntervalMs: 500, concurrency: 5 });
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

  async function seedOrderInReady() {
    const res = await fetch(`${baseUrl}/api/eval/actors`, {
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
    const actors = (await res.json()) as {
      riders: Array<{ id: string; token: string }>;
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };
    const c1 = actors.customers[0];
    const r1 = actors.restaurants[0];

    const oRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': `ops-wow-${Date.now()}`,
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Curry', quantity: 1, unit_price: 250 }],
        delivery_location: { lat: 12.978, lng: 77.602 },
      }),
    });
    const order = (await oRes.json()) as { id: string; total: number };
    const payBody = JSON.stringify({
      id: `evt_opswow_${order.id}`,
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signWebhook(payBody) },
      body: payBody,
    });
    await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${r1.token}` },
      body: JSON.stringify({ status: 'ACCEPTED' }),
    });
    await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${r1.token}` },
      body: JSON.stringify({ status: 'READY' }),
    });
    return { actors, order };
  }

  it('supports admin delayed-order triage panel and manual redispatch endpoint with strict auth', async () => {
    const admin = await createAdminActor();
    const { actors, order } = await seedOrderInReady();

    // Non-admin rejected
    const forbidden = await fetch(`${baseUrl}/api/admin/orders/${order.id}/redispatch`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${actors.customers[0].token}` },
    });
    expect(forbidden.status).toBe(403);

    // Admin can redispatch unassigned READY order
    const okRes = await fetch(`${baseUrl}/api/admin/orders/${order.id}/redispatch`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(okRes.status).toBe(200);
    expect((await okRes.json()) as { ok: boolean }).toEqual({
      ok: true,
      order_id: order.id,
    });

    // ops.html serves delayed triage controls safely
    const html = await (await fetch(`${baseUrl}/ops`)).text();
    expect(html).toContain('Delayed Order Triage');
    expect(html).toContain('delay-filter');
  });

  it('includes live system_health telemetry in metrics and SVG sparklines in /ops', async () => {
    const admin = await createAdminActor();
    const res = await fetch(`${baseUrl}/api/admin/metrics`, {
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(res.status).toBe(200);
    const body = (await res.json()) as {
      system_health: {
        redis_ops_per_sec: number;
        tx_retries: number;
        sse_connections: number;
      };
    };
    expect(typeof body.system_health.redis_ops_per_sec).toBe('number');
    expect(typeof body.system_health.tx_retries).toBe('number');
    expect(typeof body.system_health.sse_connections).toBe('number');

    const html = await (await fetch(`${baseUrl}/ops`)).text();
    expect(html).toContain('spark-redis');
    expect(html).toContain('spark-queue');
    expect(html).toContain('spark-tx');
  });

  it('computes spatial supply-vs-demand heatmap cells and surge status in /api/admin/heatmap', async () => {
    const admin = await createAdminActor();
    await seedOrderInReady();

    // Non-admin forbidden
    const unauth = await fetch(`${baseUrl}/api/admin/heatmap`);
    expect(unauth.status).toBe(401);

    const res = await fetch(`${baseUrl}/api/admin/heatmap`, {
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(res.status).toBe(200);
    const body = (await res.json()) as {
      global_surge: boolean;
      active_radius_m: number;
      cells: Array<{ waiting_orders: number; free_capacity: number; level: string; surge: boolean }>;
      surge_restaurants: Array<{ waiting_count: number }>;
    };
    expect(body.global_surge).toBe(true);
    expect(body.active_radius_m).toBe(10000);
    expect(body.cells.some((c) => c.waiting_orders >= 1 && c.level === 'red')).toBe(true);
    expect(body.surge_restaurants.length).toBeGreaterThanOrEqual(1);
  });

  it('returns unified chronological replay timeline with order events, dispatch rounds, and rider breadcrumbs', async () => {
    const admin = await createAdminActor();
    const { actors, order } = await seedOrderInReady();
    const d1 = actors.riders[0];

    // Ping rider near restaurant so dispatch assigns d1 and records breadcrumbs after accept
    const restRow = await pool.query<{ lat: number; lng: number }>(
      `SELECT r.lat, r.lng FROM orders o JOIN restaurants r ON r.id = o.restaurant_id WHERE o.id = $1`,
      [order.id]
    );
    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ lat: restRow.rows[0].lat, lng: restRow.rows[0].lng }),
    });

    await fetch(`${baseUrl}/api/admin/orders/${order.id}/redispatch`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${admin.token}` },
    });

    let offerId = '';
    for (let i = 0; i < 40; i++) {
      const oRes = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const oBody = (await oRes.json()) as { offers: Array<{ offer_id: string }> };
      if (oBody.offers.length > 0) {
        offerId = oBody.offers[0].offer_id;
        break;
      }
      await new Promise((r) => setTimeout(r, 100));
    }
    expect(offerId).toBeTruthy();

    await fetch(`${baseUrl}/api/riders/${d1.id}/offers/${offerId}/accept`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${d1.token}` },
    });

    // Send GPS breadcrumb while assigned
    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ lat: 12.974, lng: 77.597 }),
    });

    const replayRes = await fetch(`${baseUrl}/api/admin/orders/${order.id}/replay`, {
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(replayRes.status).toBe(200);
    const replay = (await replayRes.json()) as {
      order: { id: string };
      rounds: unknown[];
      breadcrumbs: Array<{ lat: number; lng: number }>;
      timeline: Array<{ kind: string }>;
    };
    expect(replay.order.id).toBe(order.id);
    expect(replay.rounds.length).toBeGreaterThanOrEqual(1);
    expect(replay.breadcrumbs.length).toBeGreaterThanOrEqual(1);
    expect(replay.timeline.some((s) => s.kind === 'order_event')).toBe(true);
    expect(replay.timeline.some((s) => s.kind === 'dispatch_round')).toBe(true);
    expect(replay.timeline.some((s) => s.kind === 'location')).toBe(true);
  });

  it('provides grounded Ops Copilot diagnosis via POST /api/admin/ask (admin-only)', async () => {
    const admin = await createAdminActor();
    const { actors, order } = await seedOrderInReady();

    // Customer cannot call /api/admin/ask
    const custForbidden = await fetch(`${baseUrl}/api/admin/ask`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${actors.customers[0].token}`,
      },
      body: JSON.stringify({ question: 'Why is this delayed?', order_id: order.id }),
    });
    expect(custForbidden.status).toBe(403);

    const askRes = await fetch(`${baseUrl}/api/admin/ask`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${admin.token}`,
      },
      body: JSON.stringify({
        question: 'Summarize fleet status and this order',
        order_id: order.id,
      }),
    });
    expect(askRes.status).toBe(200);
    const body = (await askRes.json()) as {
      answer: string;
      source: string;
      referenced_order_ids: string[];
      metrics_snapshot: { double_assignments: number };
    };
    expect(body.answer.length).toBeGreaterThan(10);
    expect(['llm', 'template']).toContain(body.source);
    expect(body.referenced_order_ids).toContain(order.id);
    expect(body.metrics_snapshot.double_assignments).toBe(0);
  });

  it('isolates Chaos Switchboard actions to demo actors/orders and maintains 0 violations', async () => {
    const admin = await createAdminActor();
    // Create a REAL order and rider to prove chaos does not touch real actors
    const realActorsRes = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: 1,
        restaurants: 0,
        customers: 0,
        near: { lat: 12.9716, lng: 77.5946 },
        rider_capacity: 2,
      }),
    });
    const realRider = ((await realActorsRes.json()) as { riders: Array<{ id: string; token: string }> })
      .riders[0];
    await fetch(`${baseUrl}/api/riders/${realRider.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${realRider.token}` },
      body: JSON.stringify({ lat: 12.9716, lng: 77.5946 }),
    });

    const surgeRes = await fetch(`${baseUrl}/api/admin/demo/chaos`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${admin.token}` },
      body: JSON.stringify({ action: 'surge_burst' }),
    });
    expect(surgeRes.status).toBe(200);
    expect((await surgeRes.json() as { orders_created: number }).orders_created).toBe(8);

    const raceRes = await fetch(`${baseUrl}/api/admin/demo/chaos`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${admin.token}` },
      body: JSON.stringify({ action: 'accept_race' }),
    });
    expect(raceRes.status).toBe(200);
    const raceBody = (await raceRes.json()) as {
      double_assignments: number;
      capacity_violations: number;
    };
    expect(raceBody.double_assignments).toBe(0);
    expect(raceBody.capacity_violations).toBe(0);

    const blackoutRes = await fetch(`${baseUrl}/api/admin/demo/chaos`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${admin.token}` },
      body: JSON.stringify({ action: 'blackout_riders' }),
    });
    expect(blackoutRes.status).toBe(200);

    // Real rider was untouched by demo chaos
    const realScore = await redis.zscore('riders:last_seen', realRider.id);
    expect(realScore).not.toBeNull();
  });
});
