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
});
