import crypto from 'node:crypto';
import { config } from '../src/config';
import { runMigrations } from '../src/db/migrate';
import { pool } from '../src/db/pool';
import { signToken } from '../src/modules/auth/auth.service';
import { redis } from '../src/redis/client';

export async function resetTestState(): Promise<void> {
  await runMigrations();
  await pool.query(`
    TRUNCATE TABLE
      dispatch_exclusions,
      dispatch_outbox,
      offers,
      payment_events,
      order_events,
      idempotency_keys,
      orders,
      riders,
      restaurants,
      users
    RESTART IDENTITY CASCADE
  `);
  await redis.flushdb();
}

export function signWebhook(rawBody: string, timestampSec?: number): string {
  const t = timestampSec ?? Math.floor(Date.now() / 1000);
  const v1 = crypto
    .createHmac('sha256', config.PAYMENT_WEBHOOK_SECRET)
    .update(`${t}.`)
    .update(rawBody)
    .digest('hex');
  return `t=${t},v1=${v1}`;
}

export async function createAdminActor(): Promise<{ id: string; token: string }> {
  const res = await pool.query<{ id: string }>(
    `INSERT INTO users (role, name) VALUES ('admin', 'test-admin') RETURNING id`
  );
  const id = res.rows[0].id;
  return { id, token: signToken({ sub: id, role: 'admin' }) };
}
