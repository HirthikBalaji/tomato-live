import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from 'vitest';
import { FastifyInstance } from 'fastify';
import { buildApp } from '../src/app';
import { config } from '../src/config';
import { pool } from '../src/db/pool';
import { closeDispatchQueue } from '../src/modules/dispatch/dispatch.queue';
import { answerContradictsOrder } from '../src/modules/support/support.service';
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

  it('rejects contradictory status phrasings for READY orders and falls back to template', async () => {
    expect(answerContradictsOrder('Your order is DELIVERED', 'READY', 'ON_TIME')).toBe(true);
    expect(answerContradictsOrder('Your order was delivered', 'READY', 'ON_TIME')).toBe(true);
    expect(answerContradictsOrder('Your food has been picked up', 'READY', 'ON_TIME')).toBe(true);
    expect(
      answerContradictsOrder('Your order is READY and waiting to be picked up.', 'READY', 'ON_TIME')
    ).toBe(false);

    // End-to-end askSupport fallback when LLM claims DELIVERED for a READY order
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
                  content: 'Your food has been picked up and your order was delivered.',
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
    const askJson = (await askRes.json()) as { answer: string; status: string };
    expect(askJson.status).toBe('READY');
    expect(askJson.answer).toContain('READY');
    expect(askJson.answer.toLowerCase()).not.toContain('delivered');
    expect(askJson.answer.toLowerCase()).not.toContain('picked up');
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
});
