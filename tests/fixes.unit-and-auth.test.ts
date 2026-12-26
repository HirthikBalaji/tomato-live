import http from 'node:http';
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FastifyInstance } from 'fastify';
import { buildApp } from '../src/app';
import { config } from '../src/config';
import { pool } from '../src/db/pool';
import { closeDispatchQueue } from '../src/modules/dispatch/dispatch.queue';
import {
  APPROVED_EXPLANATIONS,
  parseAndValidateSupportChoice,
  renderTemplatedSupportAnswer,
} from '../src/modules/support/support.service';
import { trackingBroker } from '../src/modules/tracking/tracking.routes';
import { redis } from '../src/redis/client';
import { resetTestState, signWebhook } from './helpers';

describe('Fixes: Contradiction guard & Admin seeding', () => {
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

  it('never renders "on its way" or "arrived at your door" for a READY order and falls back on invalid LLM output', async () => {
    // Reject all incompatible choices or free-form prose for a READY order
    for (const bad of [
      'Your order is on its way',
      'Your food has arrived at your door',
      'Your order is DELIVERED',
      'Your food has been picked up',
      JSON.stringify({ explanation_code: 'RIDER_HEADING_TO_CUSTOMER', facts: ['STATUS'] }),
      JSON.stringify({ explanation_code: 'ORDER_COMPLETED', facts: ['STATUS'] }),
    ]) {
      expect(
        parseAndValidateSupportChoice(bad, {
          status: 'READY',
          paymentStatus: 'SUCCEEDED',
          riderId: null,
          delayReason: 'ON_TIME',
        })
      ).toBeNull();
    }

    // Exhaustively verify no approved explanation for READY (with or without rider) renders those phrases
    for (const riderId of [null, 'rider-1']) {
      for (const code of APPROVED_EXPLANATIONS) {
        const choice = parseAndValidateSupportChoice(
          JSON.stringify({ explanation_code: code, facts: ['STATUS', 'ETA', 'DELAY_REASON'] }),
          {
            status: 'READY',
            paymentStatus: 'SUCCEEDED',
            riderId,
            delayReason: 'ON_TIME',
          }
        );
        if (choice) {
          const rendered = renderTemplatedSupportAnswer({
            explanationCode: choice.explanation_code,
            facts: choice.facts,
            status: 'READY',
            paymentStatus: 'SUCCEEDED',
            riderId,
            eta: 420,
            delayReason: 'ON_TIME',
          }).toLowerCase();
          expect(rendered).not.toContain('on its way');
          expect(rendered).not.toContain('arrived at your door');
        }
      }
    }

    // End-to-end askSupport fallback when LLM returns "on its way and arrived at your door" for READY order
    const actorsRes = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: 0,
        restaurants: 1,
        customers: 1,
        near: { lat: 12.9716, lng: 77.5946 },
      }),
    });
    const actors = (await actorsRes.json()) as {
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    const oRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'contradict-1',
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Noodles', quantity: 1, unit_price: 200 }],
        delivery_location: { lat: 12.975, lng: 77.598 },
      }),
    });
    const order = (await oRes.json()) as { id: string; total: number };

    const payBody = JSON.stringify({
      id: 'evt_contradict_1',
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
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${r1.token}` },
      body: JSON.stringify({ status: 'ACCEPTED' }),
    });
    await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json', Authorization: `Bearer ${r1.token}` },
      body: JSON.stringify({ status: 'READY' }),
    });

    const prevKey = config.LLM_API_KEY;
    config.LLM_API_KEY = 'test-key';
    const realFetch = globalThis.fetch;
    const spy = vi.spyOn(globalThis, 'fetch').mockImplementation(async (url, init) => {
      if (typeof url === 'string' && url.includes('/chat/completions')) {
        return new Response(
          JSON.stringify({
            choices: [
              {
                message: {
                  role: 'assistant',
                  content: 'Your food is on its way and has arrived at your door.',
                },
              },
            ],
          }),
          { status: 200, headers: { 'Content-Type': 'application/json' } }
        );
      }
      return realFetch(url, init);
    });

    const askRes = await fetch(`${baseUrl}/api/support/ask`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
      },
      body: JSON.stringify({ order_id: order.id, question: 'Where is my food?' }),
    });
    spy.mockRestore();
    config.LLM_API_KEY = prevKey;

    expect(askRes.status).toBe(200);
    expect(askRes.headers.get('x-support-source')).toBe('fallback');
    const askJson = (await askRes.json()) as { answer: string; status: string };
    expect(askJson.status).toBe('READY');
    expect(askJson.answer).toContain('READY');
    expect(askJson.answer.toLowerCase()).not.toContain('on its way');
    expect(askJson.answer.toLowerCase()).not.toContain('arrived at your door');
  });

  it('seeds admin from ADMIN_EMAIL and ADMIN_PASSWORD and allows admin login', async () => {
    const authMod = await import('../src/modules/auth/auth.service');
    expect(typeof (authMod as Record<string, unknown>).seedAdminFromEnv).toBe('function');

    const prevEmail = config.ADMIN_EMAIL;
    const prevPassword = config.ADMIN_PASSWORD;
    config.ADMIN_EMAIL = 'admin@tomatolive.local';
    config.ADMIN_PASSWORD = 'super-secret-admin-pw';

    try {
      await (authMod as { seedAdminFromEnv: () => Promise<void> }).seedAdminFromEnv();
      // Idempotent on second run
      await (authMod as { seedAdminFromEnv: () => Promise<void> }).seedAdminFromEnv();

      const loginRes = await fetch(`${baseUrl}/api/auth/login`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          email: 'admin@tomatolive.local',
          password: 'super-secret-admin-pw',
        }),
      });
      expect(loginRes.status).toBe(200);
      const loginJson = (await loginRes.json()) as { token: string; role: string };
      expect(loginJson.role).toBe('admin');

      const delayedRes = await fetch(`${baseUrl}/api/admin/delayed-orders`, {
        headers: { Authorization: `Bearer ${loginJson.token}` },
      });
      expect(delayedRes.status).toBe(200);
    } finally {
      config.ADMIN_EMAIL = prevEmail;
      config.ADMIN_PASSWORD = prevPassword;
    }
  });

  it('enforces one total 8s deadline across all LLM rounds against an unresponsive endpoint and returns template answer', async () => {
    const actorsRes = await fetch(`${baseUrl}/api/eval/actors`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        riders: 0,
        restaurants: 1,
        customers: 1,
        near: { lat: 12.9716, lng: 77.5946 },
      }),
    });
    const actors = (await actorsRes.json()) as {
      restaurants: Array<{ id: string; token: string }>;
      customers: Array<{ id: string; token: string }>;
    };
    const r1 = actors.restaurants[0];
    const c1 = actors.customers[0];

    const oRes = await fetch(`${baseUrl}/api/orders`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${c1.token}`,
        'Idempotency-Key': 'hang-llm-1',
      },
      body: JSON.stringify({
        restaurant_id: r1.id,
        items: [{ name: 'Idli', quantity: 1, unit_price: 150 }],
        delivery_location: { lat: 12.975, lng: 77.598 },
      }),
    });
    const order = (await oRes.json()) as { id: string };

    // 1. Endpoint that never responds at all
    const openSockets: Array<{ destroy: () => void }> = [];
    const hangServer = http.createServer((_req, _res) => {
      // Intentionally never respond
    });
    hangServer.on('connection', (sock) => openSockets.push(sock));
    await new Promise<void>((resolve) => hangServer.listen(0, '127.0.0.1', resolve));
    const hangPort = (hangServer.address() as { port: number }).port;

    const prevUrl = config.LLM_BASE_URL;
    const prevKey = config.LLM_API_KEY;
    const prevTimeout = config.LLM_TIMEOUT_MS;
    config.LLM_BASE_URL = `http://127.0.0.1:${hangPort}`;
    config.LLM_API_KEY = 'test-hang-key';
    config.LLM_TIMEOUT_MS = 8000;

    try {
      const t0 = Date.now();
      const ask1 = await fetch(`${baseUrl}/api/support/ask`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${c1.token}`,
        },
        body: JSON.stringify({ order_id: order.id, question: 'where is my order?' }),
      });
      const elapsed1 = Date.now() - t0;
      expect(ask1.status).toBe(200);
      expect(ask1.headers.get('x-support-source')).toBe('fallback');
      expect(elapsed1).toBeGreaterThanOrEqual(7800);
      expect(elapsed1).toBeLessThan(9500);
      const body1 = (await ask1.json()) as { answer: string; status: string };
      expect(body1.status).toBe('PLACED');
      expect(body1.answer).toContain('PLACED');
    } finally {
      for (const s of openSockets) s.destroy();
      await new Promise<void>((resolve) => hangServer.close(() => resolve()));
    }

    // 2. Endpoint where Round 1 takes 4.5s and returns a tool call, Round 2 never responds -> total still capped at ~8s
    let roundCount = 0;
    const multiSockets: Array<{ destroy: () => void }> = [];
    const multiServer = http.createServer((_req, res) => {
      roundCount++;
      if (roundCount === 1) {
        setTimeout(() => {
          if (res.writableEnded) return;
          res.writeHead(200, { 'Content-Type': 'application/json' });
          res.end(
            JSON.stringify({
              choices: [
                {
                  message: {
                    role: 'assistant',
                    content: null,
                    tool_calls: [
                      {
                        id: 'tc_slow_1',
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
            })
          );
        }, 4500);
      }
      // Round 2 intentionally never responds
    });
    multiServer.on('connection', (sock) => multiSockets.push(sock));
    await new Promise<void>((resolve) => multiServer.listen(0, '127.0.0.1', resolve));
    const multiPort = (multiServer.address() as { port: number }).port;
    config.LLM_BASE_URL = `http://127.0.0.1:${multiPort}`;

    try {
      const t1 = Date.now();
      const ask2 = await fetch(`${baseUrl}/api/support/ask`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${c1.token}`,
        },
        body: JSON.stringify({ order_id: order.id, question: 'why is it late?' }),
      });
      const elapsed2 = Date.now() - t1;
      expect(ask2.status).toBe(200);
      expect(ask2.headers.get('x-support-source')).toBe('fallback');
      expect(elapsed2).toBeGreaterThanOrEqual(7800);
      expect(elapsed2).toBeLessThan(9500);
      const body2 = (await ask2.json()) as { answer: string; status: string };
      expect(body2.status).toBe('PLACED');
      expect(body2.answer).toContain('PLACED');
    } finally {
      for (const s of multiSockets) s.destroy();
      await new Promise<void>((resolve) => multiServer.close(() => resolve()));
      config.LLM_BASE_URL = prevUrl;
      config.LLM_API_KEY = prevKey;
      config.LLM_TIMEOUT_MS = prevTimeout;
    }
  }, 25000);
});
