import crypto from 'node:crypto';
import assert from 'node:assert/strict';

const baseUrl = (process.argv[2] || process.env.BASE_URL || 'http://localhost:3000').replace(
  /\/$/,
  ''
);
const webhookSecret = process.env.PAYMENT_WEBHOOK_SECRET || 'whsec_aiopen_r2_test';

function signWebhook(rawBody: string, timestampSec?: number): string {
  const t = timestampSec ?? Math.floor(Date.now() / 1000);
  const v1 = crypto
    .createHmac('sha256', webhookSecret)
    .update(`${t}.`)
    .update(rawBody)
    .digest('hex');
  return `t=${t},v1=${v1}`;
}

async function waitFor<T>(
  fn: () => Promise<T | null>,
  timeoutMs = 10000,
  intervalMs = 200
): Promise<T> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const val = await fn();
    if (val !== null) return val;
    await new Promise((r) => setTimeout(r, intervalMs));
  }
  throw new Error(`Timed out after ${timeoutMs}ms`);
}

async function main() {
  console.log(`Running smoke test against ${baseUrl}`);

  // 1. /health and /docs
  const healthRes = await fetch(`${baseUrl}/health`);
  assert.equal(healthRes.status, 200, 'GET /health must return 200');
  const healthJson = (await healthRes.json()) as { ok: boolean };
  assert.equal(healthJson.ok, true);

  const docsRes = await fetch(`${baseUrl}/docs`);
  assert.equal(docsRes.status, 200, 'GET /docs must return 200');

  // 2. Seed actors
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
  assert.equal(actorsRes.status, 201, 'POST /api/eval/actors must return 201');
  const actors = (await actorsRes.json()) as {
    riders: Array<{ id: string; token: string }>;
    restaurants: Array<{ id: string; token: string }>;
    customers: Array<{ id: string; token: string }>;
  };
  const rider = actors.riders[0];
  const restaurant = actors.restaurants[0];
  const customer = actors.customers[0];

  // 3. Rider pings online
  const ping1 = await fetch(`${baseUrl}/api/riders/${rider.id}/location`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${rider.token}`,
    },
    body: JSON.stringify({ lat: 12.9716, lng: 77.5946 }),
  });
  assert.equal(ping1.status, 200);

  // 4. Create order
  const orderRes = await fetch(`${baseUrl}/api/orders`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${customer.token}`,
      'Idempotency-Key': `smoke-${Date.now()}`,
    },
    body: JSON.stringify({
      restaurant_id: restaurant.id,
      items: [{ name: 'Smoke Burger', quantity: 2, unit_price: 15000 }],
      delivery_location: { lat: 12.978, lng: 77.602 },
    }),
  });
  assert.equal(orderRes.status, 201);
  const order = (await orderRes.json()) as { id: string; total: number; status: string };
  assert.equal(order.total, 30000);
  assert.equal(order.status, 'PLACED');

  // 5. Connect SSE stream
  const sseController = new AbortController();
  const sseRes = await fetch(
    `${baseUrl}/api/orders/${order.id}/track?token=${encodeURIComponent(customer.token)}`,
    { signal: sseController.signal }
  );
  assert.equal(sseRes.status, 200, 'SSE /track must return 200');
  const sseEvents: Array<{ event: string; data: Record<string, unknown> }> = [];
  const reader = sseRes.body!.getReader();
  const decoder = new TextDecoder();
  let sseBuffer = '';

  const ssePump = (async () => {
    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;
        sseBuffer += decoder.decode(value, { stream: true });
        const frames = sseBuffer.split('\n\n');
        sseBuffer = frames.pop() ?? '';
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

  // 6. Forged webhook must return 401 and NOT allow ACCEPTED
  const forgedBody = JSON.stringify({
    id: `evt_forged_${Date.now()}`,
    type: 'payment.succeeded',
    data: { order_id: order.id, amount: order.total },
  });
  const forgedRes = await fetch(`${baseUrl}/api/payments/webhook`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Signature': `t=${Math.floor(Date.now() / 1000)},v1=${'0'.repeat(64)}`,
    },
    body: forgedBody,
  });
  assert.equal(forgedRes.status, 401, 'Forged webhook must be rejected with 401');

  const acceptBeforePay = await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${restaurant.token}`,
    },
    body: JSON.stringify({ status: 'ACCEPTED' }),
  });
  assert.equal(acceptBeforePay.status, 409, 'Order must remain unpaid after forged webhook');

  // 7. Valid webhook -> 200 duplicate:false
  const validEventId = `evt_smoke_${Date.now()}`;
  const validBody = JSON.stringify({
    id: validEventId,
    type: 'payment.succeeded',
    data: { order_id: order.id, amount: order.total },
  });
  const payRes = await fetch(`${baseUrl}/api/payments/webhook`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Signature': signWebhook(validBody),
    },
    body: validBody,
  });
  assert.equal(payRes.status, 200);
  const payJson = (await payRes.json()) as { duplicate: boolean; payment_status: string };
  assert.equal(payJson.duplicate, false);
  assert.equal(payJson.payment_status, 'SUCCEEDED');

  // 8. Replayed webhook -> 200 duplicate:true and changes nothing
  const replayRes = await fetch(`${baseUrl}/api/payments/webhook`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      'X-Signature': signWebhook(validBody),
    },
    body: validBody,
  });
  assert.equal(replayRes.status, 200);
  const replayJson = (await replayRes.json()) as { duplicate: boolean };
  assert.equal(replayJson.duplicate, true, 'Replayed webhook must return duplicate:true');

  // 9. Restaurant ACCEPTED -> READY
  const accRes = await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${restaurant.token}`,
    },
    body: JSON.stringify({ status: 'ACCEPTED' }),
  });
  assert.equal(accRes.status, 200);

  const readyRes = await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${restaurant.token}`,
    },
    body: JSON.stringify({ status: 'READY' }),
  });
  assert.equal(readyRes.status, 200);

  // 10. Wait for offer and accept
  const offerId = await waitFor(async () => {
    const res = await fetch(`${baseUrl}/api/riders/${rider.id}/offers`, {
      headers: { Authorization: `Bearer ${rider.token}` },
    });
    const body = (await res.json()) as {
      offers: Array<{ offer_id: string; order_id: string }>;
    };
    const found = body.offers.find((o) => o.order_id === order.id);
    return found ? found.offer_id : null;
  });

  const acceptOfferRes = await fetch(
    `${baseUrl}/api/riders/${rider.id}/offers/${offerId}/accept`,
    {
      method: 'POST',
      headers: { Authorization: `Bearer ${rider.token}` },
    }
  );
  assert.equal(acceptOfferRes.status, 200);

  // 11. Rider ping emits live SSE location event
  const ping2 = await fetch(`${baseUrl}/api/riders/${rider.id}/location`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${rider.token}`,
    },
    body: JSON.stringify({ lat: 12.974, lng: 77.598 }),
  });
  assert.equal(ping2.status, 200);

  // 12. Rider PICKED_UP -> DELIVERED
  const pickRes = await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${rider.token}`,
    },
    body: JSON.stringify({ status: 'PICKED_UP' }),
  });
  assert.equal(pickRes.status, 200);

  const delRes = await fetch(`${baseUrl}/api/orders/${order.id}/status`, {
    method: 'POST',
    headers: {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${rider.token}`,
    },
    body: JSON.stringify({ status: 'DELIVERED' }),
  });
  assert.equal(delRes.status, 200);

  // 13. Confirm final order status
  const getRes = await fetch(`${baseUrl}/api/orders/${order.id}`, {
    headers: { Authorization: `Bearer ${customer.token}` },
  });
  assert.equal(getRes.status, 200);
  const finalOrder = (await getRes.json()) as { id: string; status: string; total: number };
  assert.equal(finalOrder.status, 'DELIVERED');

  // Allow SSE events to flush
  await new Promise((r) => setTimeout(r, 300));
  sseController.abort();
  await ssePump;

  assert.equal(sseEvents[0]?.event, 'snapshot', 'First SSE event must be snapshot');
  assert.ok(
    sseEvents.some((e) => e.event === 'status' && e.data.status === 'DELIVERED'),
    'Must receive SSE DELIVERED status event'
  );
  assert.ok(
    sseEvents.some((e) => e.event === 'location' && e.data.rider_id === rider.id),
    'Must receive SSE location event'
  );

  console.log(
    `Smoke passed: order=${order.id}, sse_events=${sseEvents.length} (snapshot, status, location), forged_rejected=401, replay_duplicate=true`
  );
}

main().catch((err) => {
  console.error('Smoke test failed:', err);
  process.exit(1);
});
