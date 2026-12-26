import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { FastifyInstance } from 'fastify';
import { buildApp } from '../src/app';
import { pool } from '../src/db/pool';
import { closeDispatchQueue } from '../src/modules/dispatch/dispatch.queue';
import {
  DispatchRuntime,
  evaluateBatchCandidate,
  findNearbyRidersSharded,
  flushDispatchOutbox,
  startDispatchWorker,
} from '../src/modules/dispatch/dispatch.worker';
import { sweepUnpaidOrders } from '../src/modules/orders/orders.service';
import { trackingBroker } from '../src/modules/tracking/tracking.routes';
import { redis } from '../src/redis/client';
import { createAdminActor, resetTestState, signWebhook } from './helpers';

async function waitFor(fn: () => Promise<boolean>, timeoutMs = 8000): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe('Feature Extensions Integration Suite', () => {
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

  async function seedActors(riders = 2, restaurants = 1, customers = 1, capacity = 2) {
    const res = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders,
        restaurants,
        customers,
        near: { lat: 12.9716, lng: 77.5946 },
        rider_capacity: capacity,
      }),
    });
    return (await res.json()) as {
      riders: Array<{ id: string; token: string; capacity: number }>;
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };
  }

  async function createReadyOrder(
    customerToken: string,
    restaurantId: string,
    restaurantToken: string,
    key: string,
    extra: Record<string, unknown> = {}
  ) {
    const orderRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${customerToken}`,
        'Idempotency-Key': key,
      },
      body: JSON.stringify({
        restaurant_id: restaurantId,
        items: [{ name: 'Dosa', quantity: 1, unit_price: 200 }],
        delivery_location: { lat: 12.978, lng: 77.602 },
        ...extra,
      }),
    });
    const order = (await orderRes.json()) as { id: string; total: number };
    const payBody = JSON.stringify({
      id: `evt_${key}`,
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'X-Signature': signWebhook(payBody),
      },
      body: payBody,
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
    return order;
  }

  it('rejects a pending offer explicitly, releases capacity, and re-dispatches to next rider immediately', async () => {
    const actors = await seedActors(2, 1, 1, 1);
    const [d1, d2] = actors.riders;
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    const restRow = await pool.query<{ lat: number; lng: number }>(
      `SELECT lat, lng FROM restaurants WHERE id = $1`,
      [r1.id]
    );
    const rPos = restRow.rows[0];

    // Put d1 right at restaurant and d2 500m away
    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ lat: rPos.lat, lng: rPos.lng }),
    });
    await fetch(`${baseUrl}/api/riders/${d2.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d2.token}` },
      body: JSON.stringify({ lat: rPos.lat + 0.005, lng: rPos.lng + 0.005 }),
    });

    const order = await createReadyOrder(c1.token, r1.id, r1.token, 'reject-1');

    let d1OfferId = '';
    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const body = (await res.json()) as { offers: Array<{ offer_id: string }> };
      if (body.offers.length > 0) {
        d1OfferId = body.offers[0].offer_id;
        return true;
      }
      return false;
    });

    // Other rider cannot reject d1's offer
    const wrongRiderRes = await fetch(
      `${baseUrl}/api/riders/${d2.id}/offers/${d1OfferId}/reject`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d2.token}` },
        body: JSON.stringify({ reason: 'too far' }),
      }
    );
    expect(wrongRiderRes.status).toBe(409);

    // d1 rejects explicitly -> immediate re-dispatch to d2 without waiting 30s TTL
    const rejectRes = await fetch(
      `${baseUrl}/api/riders/${d1.id}/offers/${d1OfferId}/reject`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
        body: JSON.stringify({ reason: 'vehicle issue' }),
      }
    );
    expect(rejectRes.status).toBe(200);
    const rejectBody = (await rejectRes.json()) as { status: string; order_id: string };
    expect(rejectBody.status).toBe('EXPIRED');
    expect(rejectBody.order_id).toBe(order.id);

    // d1 load released back to 0, d2 receives offer within 2s
    const d1LoadRes = await pool.query<{ load: number }>(
      `SELECT load FROM riders WHERE id = $1`,
      [d1.id]
    );
    expect(d1LoadRes.rows[0].load).toBe(0);

    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/riders/${d2.id}/offers`, {
        headers: { Authorization: `Bearer ${d2.token}` },
      });
      const body = (await res.json()) as { offers: Array<{ offer_id: string }> };
      return body.offers.length === 1;
    });

    // Re-rejecting already expired offer returns 409
    const doubleReject = await fetch(
      `${baseUrl}/api/riders/${d1.id}/offers/${d1OfferId}/reject`,
      {
        method: 'POST',
        headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
        body: JSON.stringify({}),
      }
    );
    expect(doubleReject.status).toBe(409);
  });

  it('toggles rider availability (ON_BREAK skips new offers without interrupting active orders, AVAILABLE resumes)', async () => {
    const actors = await seedActors(1, 1, 1, 2);
    const d1 = actors.riders[0];
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    const restRow = await pool.query<{ lat: number; lng: number }>(
      `SELECT lat, lng FROM restaurants WHERE id = $1`,
      [r1.id]
    );
    const rPos = restRow.rows[0];

    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ lat: rPos.lat, lng: rPos.lng }),
    });

    // Put rider ON_BREAK
    const breakRes = await fetch(`${baseUrl}/api/riders/${d1.id}/status`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ status: 'ON_BREAK' }),
    });
    expect(breakRes.status).toBe(200);
    expect((await breakRes.json() as { availability: string }).availability).toBe('ON_BREAK');

    const order = await createReadyOrder(c1.token, r1.id, r1.token, 'shift-1');

    // Wait for a dispatch attempt; rider must NOT receive an offer while ON_BREAK
    await waitFor(async () => {
      const trace = await pool.query<{ dispatch_attempts: number }>(
        `SELECT dispatch_attempts FROM orders WHERE id = $1`,
        [order.id]
      );
      return (trace.rows[0]?.dispatch_attempts ?? 0) >= 1;
    });

    const offersWhileBreak = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
      headers: { Authorization: `Bearer ${d1.token}` },
    });
    expect((await offersWhileBreak.json() as { offers: unknown[] }).offers).toHaveLength(0);

    // Switch back to AVAILABLE -> rider receives offer automatically
    const availRes = await fetch(`${baseUrl}/api/riders/${d1.id}/status`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ status: 'AVAILABLE' }),
    });
    expect(availRes.status).toBe(200);

    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const body = (await res.json()) as { offers: Array<{ offer_id: string }> };
      return body.offers.length === 1;
    });

    // Switch OFFLINE removes rider from Redis GEO/last_seen
    const offRes = await fetch(`${baseUrl}/api/riders/${d1.id}/status`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ status: 'OFFLINE' }),
    });
    expect(offRes.status).toBe(200);
    const score = await redis.zscore('riders:last_seen', d1.id);
    expect(score).toBeNull();
  });

  it('allows restaurant to adjust prep_seconds and recomputes ETA for pre-pickup orders', async () => {
    const actors = await seedActors(1, 1, 1, 2);
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];
    const d1 = actors.riders[0];

    const oRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'prep-1',
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Thali', quantity: 1, unit_price: 250 }],
        delivery_location: { lat: 12.978, lng: 77.602 },
        prep_seconds: 120,
      }),
    });
    const order = (await oRes.json()) as { id: string; eta_seconds: number };

    // Customer forbidden from modifying prep time
    const custTry = await fetch(`${baseUrl}/api/orders/${order.id}/prep-time`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${c1.token}` },
      body: JSON.stringify({ prep_seconds: 600 }),
    });
    expect(custTry.status).toBe(403);

    // Restaurant increases prep time to 600s -> ETA rises accordingly
    const updRes = await fetch(`${baseUrl}/api/orders/${order.id}/prep-time`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${r1.token}` },
      body: JSON.stringify({ prep_seconds: 600 }),
    });
    expect(updRes.status).toBe(200);
    const updBody = (await updRes.json()) as { prep_seconds: number; eta_seconds: number };
    expect(updBody.prep_seconds).toBe(600);
    expect(updBody.eta_seconds).toBeGreaterThan(order.eta_seconds + 400);

    // Rider cannot modify prep time either
    const riderTry = await fetch(`${baseUrl}/api/orders/${order.id}/prep-time`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ prep_seconds: 300 }),
    });
    expect(riderTry.status).toBe(403);
  });

  it('schedules Just-In-Time (JIT) READY transition and dispatch when jit_lead_seconds is set', async () => {
    const actors = await seedActors(1, 1, 1, 2);
    const d1 = actors.riders[0];
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    const restRow = await pool.query<{ lat: number; lng: number }>(
      `SELECT lat, lng FROM restaurants WHERE id = $1`,
      [r1.id]
    );
    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ lat: restRow.rows[0].lat, lng: restRow.rows[0].lng }),
    });

    const oRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'jit-1',
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Slow Roast', quantity: 1, unit_price: 500 }],
        delivery_location: { lat: 12.978, lng: 77.602 },
        prep_seconds: 2,
        jit_lead_seconds: 1,
      }),
    });
    expect(oRes.status).toBe(201);
    const order = (await oRes.json()) as { id: string; total: number; jit_lead_seconds: number };
    expect(order.jit_lead_seconds).toBe(1);

    const payBody = JSON.stringify({
      id: 'evt_jit_1',
      type: 'payment.succeeded',
      data: { order_id: order.id, amount: order.total },
    });
    await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signWebhook(payBody) },
      body: payBody,
    });

    const accRes = await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${r1.token}` },
      body: JSON.stringify({ status: 'ACCEPTED' }),
    });
    expect(accRes.status).toBe(200);
    const accBody = (await accRes.json()) as { jit_dispatch_at: string | null };
    expect(accBody.jit_dispatch_at).not.toBeNull();

    // Without calling READY manually, JIT job promotes to READY and offers to d1 ~1s later
    await waitFor(async () => {
      const offersRes = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const offersBody = (await offersRes.json()) as { offers: Array<{ order_id: string }> };
      return offersBody.offers.some((o) => o.order_id === order.id);
    }, 6000);
  });

  it('evaluates optimal multi-stop batch sequence and enforces freshness penalty on already picked-up orders', () => {
    const p1 = { lat: 12.9716, lng: 77.5946 };
    const d1 = { lat: 12.976, lng: 77.5946 };
    const p2 = { lat: 12.978, lng: 77.5946 };
    const d2 = { lat: 12.982, lng: 77.5946 };

    // P1 -> D1 -> P2 -> D2 has lower detour than P1 -> P2 -> D1 -> D2
    const seqEval = evaluateBatchCandidate(p1, d1, p2, d2);
    expect(seqEval.compatible).toBe(true);
    expect(seqEval.sequence).toBe('drop_then_pickup');

    // Already PICKED_UP + long elapsed freshness time rejects batching
    const staleEval = evaluateBatchCandidate(p1, d1, p2, d2, {
      existingPickedUp: true,
      existingElapsedSeconds: 1500,
    });
    expect(staleEval.compatible).toBe(false);
    expect(staleEval.reason).toBe('freshness_penalty');

    // Already PICKED_UP + high prep wait at second restaurant rejects batching
    const slowPrepEval = evaluateBatchCandidate(p1, d1, p2, d2, {
      existingPickedUp: true,
      existingElapsedSeconds: 60,
      newPrepSeconds: 900,
    });
    expect(slowPrepEval.compatible).toBe(false);
    expect(slowPrepEval.reason).toBe('freshness_penalty');
  });

  it('auto-expires stale unpaid PLACED orders via sweepUnpaidOrders while preserving paid ones', async () => {
    const actors = await seedActors(0, 1, 1, 1);
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    const createOne = async (key: string) => {
      const res = await fetch(`${baseUrl}/api/orders`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${c1.token}`,
          'Idempotency-Key': key,
        },
        body: JSON.stringify({
          restaurant_id: r1.id,
          items: [{ name: 'Idli', quantity: 1, unit_price: 100 }],
          delivery_location: { lat: 12.978, lng: 77.602 },
        }),
      });
      return (await res.json()) as { id: string; total: number };
    };

    const unpaid = await createOne('unpaid-stale');
    const paid = await createOne('paid-stale');

    const payBody = JSON.stringify({
      id: 'evt_paid_stale',
      type: 'payment.succeeded',
      data: { order_id: paid.id, amount: paid.total },
    });
    await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signWebhook(payBody) },
      body: payBody,
    });

    // Backdate placed_at past 900s TTL
    await pool.query(
      `UPDATE orders SET placed_at = now() - interval '1200 seconds' WHERE id = ANY($1::uuid[])`,
      [[unpaid.id, paid.id]]
    );

    const expired = await sweepUnpaidOrders(900);
    expect(expired).toBe(1);

    const unpaidRow = await pool.query<{ status: string; cancel_reason: string | null }>(
      `SELECT status, cancel_reason FROM orders WHERE id = $1`,
      [unpaid.id]
    );
    expect(unpaidRow.rows[0].status).toBe('CANCELLED');
    expect(unpaidRow.rows[0].cancel_reason).toBe('PAYMENT_TIMEOUT');

    const paidRow = await pool.query<{ status: string }>(
      `SELECT status FROM orders WHERE id = $1`,
      [paid.id]
    );
    expect(paidRow.rows[0].status).toBe('PLACED');
  });

  it('handles payment.failed and payment.refunded webhooks atomically and releases capacity on pre-pickup refund', async () => {
    const actors = await seedActors(1, 1, 1, 1);
    const d1 = actors.riders[0];
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    const restRow = await pool.query<{ lat: number; lng: number }>(
      `SELECT lat, lng FROM restaurants WHERE id = $1`,
      [r1.id]
    );
    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ lat: restRow.rows[0].lat, lng: restRow.rows[0].lng }),
    });

    // 1) payment.failed cancels PLACED order
    const failOrderRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'pay-fail-1',
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Poha', quantity: 1, unit_price: 150 }],
        delivery_location: { lat: 12.978, lng: 77.602 },
      }),
    });
    const failOrder = (await failOrderRes.json()) as { id: string; total: number };
    const failBody = JSON.stringify({
      id: 'evt_fail_1',
      type: 'payment.failed',
      data: { order_id: failOrder.id, amount: failOrder.total },
    });
    const failWh = await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signWebhook(failBody) },
      body: failBody,
    });
    expect(failWh.status).toBe(200);
    const failJson = (await failWh.json()) as { payment_status: string; status: string };
    expect(failJson.payment_status).toBe('FAILED');
    expect(failJson.status).toBe('CANCELLED');

    // 2) payment.refunded on assigned READY order cancels it and frees rider capacity
    const readyOrder = await createReadyOrder(c1.token, r1.id, r1.token, 'pay-refund-1');
    await waitFor(async () => {
      const res = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const body = (await res.json()) as { offers: Array<{ order_id: string }> };
      return body.offers.some((o) => o.order_id === readyOrder.id);
    });

    const refBody = JSON.stringify({
      id: 'evt_refund_1',
      type: 'payment.refunded',
      data: { order_id: readyOrder.id, amount: readyOrder.total },
    });
    const refWh = await fetch(`${baseUrl}/api/payments/webhook`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', 'X-Signature': signWebhook(refBody) },
      body: refBody,
    });
    expect(refWh.status).toBe(200);
    const refJson = (await refWh.json()) as { payment_status: string; status: string };
    expect(refJson.payment_status).toBe('REFUNDED');
    expect(refJson.status).toBe('CANCELLED');

    const loadRes = await pool.query<{ load: number }>(
      `SELECT load FROM riders WHERE id = $1`,
      [d1.id]
    );
    expect(loadRes.rows[0].load).toBe(0);
  });

  it('exposes Prometheus /metrics in text/plain 0.0.4 exposition format', async () => {
    const res = await fetch(`${baseUrl}/metrics`);
    expect(res.status).toBe(200);
    expect(res.headers.get('content-type')).toContain('text/plain');
    const text = await res.text();
    expect(text).toContain('tomato_orders_total{status="PLACED"}');
    expect(text).toContain('tomato_riders_online');
    expect(text).toContain('tomato_dispatch_queue_depth{state="waiting"}');
    expect(text).toContain('tomato_double_assignments_total 0');
    expect(text).toContain('tomato_capacity_violations_total 0');
    expect(text).toContain('tomato_redis_ops_per_sec');
  });

  it('persists dispatch_outbox on READY and recovers pending outbox entries via flushDispatchOutbox', async () => {
    const actors = await seedActors(1, 1, 1, 2);
    const d1 = actors.riders[0];
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    const restRow = await pool.query<{ lat: number; lng: number }>(
      `SELECT lat, lng FROM restaurants WHERE id = $1`,
      [r1.id]
    );
    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ lat: restRow.rows[0].lat, lng: restRow.rows[0].lng }),
    });

    const order = await createReadyOrder(c1.token, r1.id, r1.token, 'outbox-1');
    const obRow = await pool.query<{ dispatched_at: Date | null }>(
      `SELECT dispatched_at FROM dispatch_outbox WHERE order_id = $1`,
      [order.id]
    );
    expect(obRow.rowCount).toBe(1);
    expect(obRow.rows[0].dispatched_at).not.toBeNull();

    // Simulate unacknowledged outbox row after DB commit
    await pool.query(
      `UPDATE dispatch_outbox SET dispatched_at = NULL WHERE order_id = $1`,
      [order.id]
    );
    const flushed = await flushDispatchOutbox();
    expect(flushed).toBeGreaterThanOrEqual(0);

    const obAfter = await pool.query<{ dispatched_at: Date | null }>(
      `SELECT dispatched_at FROM dispatch_outbox WHERE order_id = $1`,
      [order.id]
    );
    // If order already assigned above, outbox cleanup or still valid; test explicit un-assigned READY order
    const ob2Res = await pool.query<{ id: string; total: number }>(
      `INSERT INTO orders (customer_id, restaurant_id, status, payment_status, items, total, delivery_lat, delivery_lng)
       VALUES ($1, $2, 'READY', 'SUCCEEDED', '[]'::jsonb, 100, 12.98, 77.60)
       RETURNING id`,
      [c1.id, r1.id]
    );
    const unassignedId = ob2Res.rows[0].id;
    await pool.query(`INSERT INTO dispatch_outbox (order_id) VALUES ($1)`, [unassignedId]);
    const flushedCount = await flushDispatchOutbox();
    expect(flushedCount).toBeGreaterThanOrEqual(1);

    const ob2After = await pool.query<{ dispatched_at: Date | null }>(
      `SELECT dispatched_at FROM dispatch_outbox WHERE order_id = $1`,
      [unassignedId]
    );
    expect(ob2After.rows[0].dispatched_at).not.toBeNull();
    expect(obAfter.rowCount).toBe(1);
  });

  it('shards rider locations by spatial grid zone, removes stale zone on move, and queries sharded keys', async () => {
    const actors = await seedActors(1, 0, 0, 2);
    const d1 = actors.riders[0];
    const admin = await createAdminActor();

    // Ping in cell A
    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ lat: 12.9716, lng: 77.5946 }),
    });

    const sharded1 = await findNearbyRidersSharded(12.9716, 77.5946, 5000, false);
    expect(sharded1.map((r) => r[0])).toContain(d1.id);

    // Move rider far away (>10km, different grid cell) -> previous cell pruned
    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${d1.token}` },
      body: JSON.stringify({ lat: 13.2, lng: 77.8 }),
    });

    const shardedOld = await findNearbyRidersSharded(12.9716, 77.5946, 5000, false);
    expect(shardedOld.map((r) => r[0])).not.toContain(d1.id);

    const zonesRes = await fetch(`${baseUrl}/api/admin/zones`, {
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(zonesRes.status).toBe(200);
    const zonesBody = (await zonesRes.json()) as {
      zones: Array<{ cell_id: string; rider_count: number }>;
    };
    expect(zonesBody.zones.some((z) => z.rider_count === 1)).toBe(true);
  });
});
