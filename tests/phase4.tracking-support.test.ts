import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FastifyInstance } from 'fastify';
import { buildApp } from '../src/app';
import { config } from '../src/config';
import { pool } from '../src/db/pool';
import { closeDispatchQueue } from '../src/modules/dispatch/dispatch.queue';
import {
  DispatchRuntime,
  startDispatchWorker,
} from '../src/modules/dispatch/dispatch.worker';
import {
  computeDelayReason,
  parseAndValidateSupportChoice,
} from '../src/modules/support/support.service';
import { computeEtaSeconds, haversineMeters } from '../src/modules/tracking/eta.service';
import { trackingBroker } from '../src/modules/tracking/tracking.routes';
import { redis } from '../src/redis/client';
import { createAdminActor, resetTestState, signWebhook } from './helpers';

describe('Phase 4: SSE Tracking, ETA & AI Support', () => {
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

  async function seedActors() {
    const res = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: 1,
        restaurants: 1,
        customers: 2,
        near: { lat: 12.9716, lng: 77.5946 },
        rider_capacity: 2,
      }),
    });
    return (await res.json()) as {
      riders: Array<{ id: string; token: string }>;
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };
  }

  it('computes road-adjusted ETA before and after pickup', () => {
    const rest = { lat: 12.9716, lng: 77.5946 };
    const delivery = { lat: 12.9816, lng: 77.6046 };
    const rider = { lat: 12.9666, lng: 77.5896 };

    const etaBefore = computeEtaSeconds({
      status: 'READY',
      restaurant: rest,
      delivery,
      riderLocation: rider,
      riderSpeedKmh: 20,
      prepSeconds: 0,
    });

    const expectedBefore = Math.round(
      ((haversineMeters(rider, rest) * 1.3 + haversineMeters(rest, delivery) * 1.3) /
        ((20 * 1000) / 3600))
    );
    expect(etaBefore).toBe(expectedBefore);

    const etaAfter = computeEtaSeconds({
      status: 'PICKED_UP',
      restaurant: rest,
      delivery,
      riderLocation: rest,
      riderSpeedKmh: 20,
      prepSeconds: 0,
    });
    const expectedAfter = Math.round(
      (haversineMeters(rest, delivery) * 1.3) / ((20 * 1000) / 3600)
    );
    expect(etaAfter).toBe(expectedAfter);
  });

  it('streams SSE snapshot, status updates, and location ETA updates using ?token= or Authorization header', async () => {
    const actors = await seedActors();
    const c1 = actors.customers[0];
    const c2 = actors.customers[1];
    const r1 = actors.restaurants[0];
    const d1 = actors.riders[0];

    const orderRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'sse-1',
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Pizza', quantity: 1, unit_price: 500 }],
        delivery_location: { lat: 12.985, lng: 77.61 },
      }),
    });
    const order = (await orderRes.json()) as { id: string; total: number };

    // Unauthorized customer cannot connect
    const unauthSse = await fetch(
      `${baseUrl}/api/orders/${order.id}/track?token=${c2.token}`
    );
    expect(unauthSse.status).toBe(403);

    // Connect SSE with ?token=
    const controller = new AbortController();
    const sseRes = await fetch(
      `${baseUrl}/api/orders/${order.id}/track?token=${c1.token}`,
      { signal: controller.signal }
    );
    expect(sseRes.status).toBe(200);
    expect(sseRes.headers.get('content-type')).toContain('text/event-stream');

    const reader = sseRes.body!.getReader();
    const decoder = new TextDecoder();
    const events: Array<{ event: string; data: Record<string, unknown> }> = [];
    let buffer = '';

    const pump = (async () => {
      try {
        while (true) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += decoder.decode(value, { stream: true });
          const frames = buffer.split('\n\n');
          buffer = frames.pop() ?? '';
          for (const frame of frames) {
            const lines = frame.split('\n');
            const evLine = lines.find((l) => l.startsWith('event: '));
            const dataLine = lines.find((l) => l.startsWith('data: '));
            if (evLine && dataLine) {
              events.push({
                event: evLine.slice(7).trim(),
                data: JSON.parse(dataLine.slice(6)),
              });
            }
          }
        }
      } catch {
        // aborted on close
      }
    })();

    // Pay, accept, ping rider, mark ready -> expect snapshot + status + location events
    const payBody = JSON.stringify({
      id: 'evt_sse_1',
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
        Authorization: `Bearer ${r1.token}`,
      },
      body: JSON.stringify({ status: 'ACCEPTED' }),
    });

    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${d1.token}`,
      },
      body: JSON.stringify({ lat: 12.9716, lng: 77.5946 }),
    });

    await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${r1.token}`,
      },
      body: JSON.stringify({ status: 'READY' }),
    });

    // Wait for rider offer & accept, then send another ping
    let offerId = '';
    const deadline = Date.now() + 8000;
    while (Date.now() < deadline) {
      const oRes = await fetch(`${baseUrl}/api/riders/${d1.id}/offers`, {
        headers: { Authorization: `Bearer ${d1.token}` },
      });
      const oJson = (await oRes.json()) as {
        offers: Array<{ offer_id: string }>;
      };
      if (oJson.offers.length > 0) {
        offerId = oJson.offers[0].offer_id;
        break;
      }
      await new Promise((r) => setTimeout(r, 100));
    }
    expect(offerId).not.toBe('');

    await fetch(`${baseUrl}/api/riders/${d1.id}/offers/${offerId}/accept`, {
      method: 'POST',
      headers: { Authorization: `Bearer ${d1.token}` },
    });

    await fetch(`${baseUrl}/api/riders/${d1.id}/location`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${d1.token}`,
      },
      body: JSON.stringify({ lat: 12.973, lng: 77.597 }),
    });

    await new Promise((r) => setTimeout(r, 300));
    controller.abort();
    await pump;

    expect(events[0]?.event).toBe('snapshot');
    expect(events.some((e) => e.event === 'status' && e.data.status === 'READY')).toBe(true);
    expect(
      events.some(
        (e) =>
          e.event === 'location' &&
          typeof e.data.eta_seconds === 'number' &&
          e.data.rider_id === d1.id
      )
    ).toBe(true);
  });

  it('computes deterministic delay reasons, serves support answers with ownership & admin delayed-orders', async () => {
    const actors = await seedActors();
    const admin = await createAdminActor();
    const [c1, c2] = actors.customers;
    const r1 = actors.restaurants[0];

    const orderRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'sup-1',
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Wrap', quantity: 1, unit_price: 200 }],
        delivery_location: { lat: 12.98, lng: 77.6 },
      }),
    });
    const order = (await orderRes.json()) as { id: string; total: number };

    // Ownership check on support/ask
    const c2Ask = await fetch(`${baseUrl}/api/support/ask`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c2.token}`,
      },
      body: JSON.stringify({ order_id: order.id, question: 'Where is my food?' }),
    });
    expect(c2Ask.status).toBe(403);

    // PAYMENT_PENDING before payment
    const ask1 = await fetch(`${baseUrl}/api/support/ask`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
      },
      body: JSON.stringify({ order_id: order.id, question: 'Why is it pending?' }),
    });
    expect(ask1.status).toBe(200);
    const ask1Json = (await ask1.json()) as {
      answer: string;
      status: string;
      eta: number | null;
      delay_reason: string;
    };
    expect(ask1Json.status).toBe('PLACED');
    expect(ask1Json.delay_reason).toBe('PAYMENT_PENDING');
    expect(typeof ask1Json.eta).toBe('number');
    expect(ask1Json.answer.length).toBeGreaterThan(10);

    // Admin delayed-orders endpoint
    const nonAdminRes = await fetch(`${baseUrl}/api/admin/delayed-orders`, {
      headers: { Authorization: `Bearer ${c1.token}` },
    });
    expect(nonAdminRes.status).toBe(403);

    const adminRes = await fetch(`${baseUrl}/api/admin/delayed-orders`, {
      headers: { Authorization: `Bearer ${admin.token}` },
    });
    expect(adminRes.status).toBe(200);
    const adminJson = (await adminRes.json()) as {
      summary: Record<string, number>;
      orders: Array<{ order_id: string; delay_reason: string }>;
    };
    expect(adminJson.summary.PAYMENT_PENDING).toBe(1);
    expect(adminJson.orders[0].order_id).toBe(order.id);

    // Check deterministic timestamp rules for other delay reasons
    const now = Date.now();
    expect(
      computeDelayReason(
        {
          status: 'ACCEPTED',
          payment_status: 'SUCCEEDED',
          rider_id: null,
          prep_seconds: 300,
          eta_seconds: 600,
          placed_at: new Date(now - 700_000),
          accepted_at: new Date(now - 400_000),
          ready_at: null,
          assigned_at: null,
          picked_up_at: null,
        },
        now
      )
    ).toBe('RESTAURANT_SLOW');

    expect(
      computeDelayReason(
        {
          status: 'READY',
          payment_status: 'SUCCEEDED',
          rider_id: null,
          prep_seconds: 300,
          eta_seconds: 600,
          placed_at: new Date(now - 500_000),
          accepted_at: new Date(now - 400_000),
          ready_at: new Date(now - 45_000),
          assigned_at: null,
          picked_up_at: null,
        },
        now
      )
    ).toBe('NO_RIDER_AVAILABLE');

    expect(
      computeDelayReason(
        {
          status: 'PICKED_UP',
          payment_status: 'SUCCEEDED',
          rider_id: 'rider-1',
          prep_seconds: 300,
          eta_seconds: 300,
          placed_at: new Date(now - 1200_000),
          accepted_at: new Date(now - 1100_000),
          ready_at: new Date(now - 900_000),
          assigned_at: new Date(now - 850_000),
          picked_up_at: new Date(now - 700_000),
        },
        now
      )
    ).toBe('RIDER_EN_ROUTE');

    // Invalid/contradictory structured choices or free-form prose fall back to template
    expect(
      parseAndValidateSupportChoice('Your order status is DELIVERED.', {
        status: 'PLACED',
        paymentStatus: 'PENDING',
        riderId: null,
        delayReason: 'PAYMENT_PENDING',
      })
    ).toBeNull();
    expect(
      parseAndValidateSupportChoice(
        JSON.stringify({ explanation_code: 'ORDER_COMPLETED', facts: ['STATUS'] }),
        {
          status: 'PLACED',
          paymentStatus: 'PENDING',
          riderId: null,
          delayReason: 'PAYMENT_PENDING',
        }
      )
    ).toBeNull();

    // Mock LLM tool-calling flow returning structured choice when LLM_API_KEY is configured
    const prevKey = config.LLM_API_KEY;
    config.LLM_API_KEY = 'test-key';
    const realFetch = globalThis.fetch;
    let llmRound = 0;
    const fetchSpy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (url, init) => {
      if (typeof url === 'string' && url.includes('/chat/completions')) {
        llmRound++;
        if (llmRound === 1) {
          return new Response(
            JSON.stringify({
              choices: [
                {
                  message: {
                    role: 'assistant',
                    content: null,
                    tool_calls: [
                      {
                        id: 'tc_1',
                        type: 'function',
                        function: {
                          name: 'get_order_status',
                          arguments: JSON.stringify({ order_id: order.id }),
                        },
                      },
                    ],
                  },
                },
              ],
            }),
            { status: 200, headers: { 'Content-Type': 'application/json' } }
          );
        }
        return new Response(
          JSON.stringify({
            choices: [
              {
                message: {
                  role: 'assistant',
                  content: JSON.stringify({
                    explanation_code: 'AWAITING_PAYMENT',
                    facts: ['STATUS', 'ETA', 'PAYMENT_STATUS'],
                  }),
                },
              },
            ],
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      return realFetch(url, init);
    });

    const llmRes = await fetch(`${baseUrl}/api/support/ask`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
      },
      body: JSON.stringify({ order_id: order.id, question: 'Order status?' }),
    });
    expect(llmRes.status).toBe(200);
    expect(llmRes.headers.get('x-support-source')).toBe('llm');
    const llmJson = (await llmRes.json()) as {
      answer: string;
      status: string;
      delay_reason: string;
    };
    expect(llmJson.answer).toContain('PLACED');
    expect(llmJson.answer).toContain('Payment status: PENDING');
    expect(llmJson.status).toBe('PLACED');
    expect(llmJson.delay_reason).toBe('PAYMENT_PENDING');

    fetchSpy.mockRestore();
    config.LLM_API_KEY = prevKey;
  });
});
