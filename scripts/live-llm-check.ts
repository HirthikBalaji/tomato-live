import { buildApp } from '../src/app';
import { config } from '../src/config';
import { runMigrations } from '../src/db/migrate';
import { pool } from '../src/db/pool';
import { closeDispatchQueue } from '../src/modules/dispatch/dispatch.queue';
import { trackingBroker } from '../src/modules/tracking/tracking.routes';
import { redis } from '../src/redis/client';

async function main() {
  if (!config.LLM_API_KEY) {
    console.error(
      'ERROR: LLM_API_KEY (or NVIDIA_API_KEY) is not set. Set a real key to run live-llm-check.'
    );
    process.exit(1);
  }

  let baseUrl = process.env.BASE_URL ?? '';
  let cleanup: (() => Promise<void>) | null = null;

  if (!baseUrl) {
    await runMigrations();
    process.env.ENABLE_EVAL_HOOKS = 'true';
    const app = await buildApp({ logger: false });
    await app.listen({ port: 0, host: '127.0.0.1' });
    const addr = app.server.address();
    const port = typeof addr === 'object' && addr ? addr.port : 3000;
    baseUrl = `http://127.0.0.1:${port}`;
    cleanup = async () => {
      await closeDispatchQueue();
      await trackingBroker.close();
      app.server.closeAllConnections();
      await app.close();
      await redis.quit();
      await pool.end();
    };
  }

  console.log(`Live LLM check against ${baseUrl} using ${config.LLM_BASE_URL} (${config.LLM_MODEL})`);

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
  if (!actorsRes.ok) {
    throw new Error(`POST /api/eval/actors failed: ${actorsRes.status} ${await actorsRes.text()}`);
  }
  const actors = (await actorsRes.json()) as {
    restaurants: Array<{ id: string; token: string }>;
    customers: Array<{ id: string; token: string }>;
  };

  const customer = actors.customers[0];
  const restaurant = actors.restaurants[0];

  const orderRes = await fetch(`${baseUrl}/api/orders`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${customer.token}`,
      'Idempotency-Key': `live-llm-${Date.now()}`,
    },
    body: JSON.stringify({
      restaurant_id: restaurant.id,
      items: [{ name: 'Paneer Tikka', quantity: 1, unit_price: 28000 }],
      delivery_location: { lat: 12.978, lng: 77.602 },
    }),
  });
  if (!orderRes.ok) {
    throw new Error(`POST /api/orders failed: ${orderRes.status} ${await orderRes.text()}`);
  }
  const order = (await orderRes.json()) as { id: string; status: string };
  console.log(`Created order ${order.id} (status=${order.status})\n`);

  for (const question of ['where is my order?', 'why is it late?']) {
    const t0 = Date.now();
    const askRes = await fetch(`${baseUrl}/api/support/ask`, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        Authorization: `Bearer ${customer.token}`,
      },
      body: JSON.stringify({ order_id: order.id, question }),
    });
    const totalHttpMs = Date.now() - t0;
    const source = askRes.headers.get('x-support-source') ?? 'unknown';
    const toolsRaw = askRes.headers.get('x-support-tools') ?? '[]';
    const llmLatencyMs = askRes.headers.get('x-support-latency-ms') ?? 'n/a';
    const roundLatencies =
      askRes.headers.get('x-support-round-latencies-ms') ?? '[]';
    const body = (await askRes.json()) as {
      answer: string;
      status: string;
      eta: number | null;
      delay_reason: string;
    };

    console.log(`Question:   ${question}`);
    console.log(`Producer:   ${source === 'llm' ? 'model' : 'fallback'}`);
    console.log(
      `Latency:    total=${totalHttpMs}ms | llm=${llmLatencyMs}ms | rounds=${roundLatencies}`
    );
    console.log(`Tool calls: ${toolsRaw}`);
    console.log(`Status/ETA: ${body.status} | eta=${body.eta} | delay_reason=${body.delay_reason}`);
    console.log(`Answer:     ${body.answer}\n`);
  }

  if (cleanup) {
    await cleanup();
  }
  process.exit(0);
}

main().catch((err) => {
  console.error('live-llm-check failed:', err);
  process.exit(1);
});
