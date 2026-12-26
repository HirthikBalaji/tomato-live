import crypto from 'node:crypto';
import { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { config } from '../../config';
import { withTxRetry } from '../../db/pool';
import { AppError } from '../../errors';

const webhookBodySchema = z.object({
  id: z.string().min(1),
  type: z.literal('payment.succeeded'),
  data: z.object({
    order_id: z.string().uuid(),
    amount: z.number().int().nonnegative(),
  }),
});

function parseSignatureHeader(headerValue: string): { t: number; v1: string } {
  const parts = headerValue.split(',').map((p) => p.trim());
  let tStr: string | undefined;
  let v1: string | undefined;

  for (const part of parts) {
    const eqIdx = part.indexOf('=');
    if (eqIdx === -1) continue;
    const k = part.slice(0, eqIdx).trim();
    const v = part.slice(eqIdx + 1).trim();
    if (k === 't') tStr = v;
    if (k === 'v1') v1 = v;
  }

  if (!tStr || !v1 || !/^\d+$/.test(tStr) || !/^[0-9a-fA-F]{64}$/.test(v1)) {
    throw new AppError(401, 'INVALID_SIGNATURE', 'Malformed X-Signature header');
  }

  return { t: Number(tStr), v1: v1.toLowerCase() };
}

export async function paymentRoutes(app: FastifyInstance) {
  app.post(
    '/api/payments/webhook',
    {
      schema: {
        tags: ['payments'],
        summary: 'Receive signed payment.succeeded webhook',
      },
    },
    async (req) => {
      const sigHeaderRaw = req.headers['x-signature'];
      const sigHeader = Array.isArray(sigHeaderRaw) ? sigHeaderRaw[0] : sigHeaderRaw;
      if (!sigHeader) {
        throw new AppError(401, 'INVALID_SIGNATURE', 'Missing X-Signature header');
      }

      const { t, v1 } = parseSignatureHeader(sigHeader);
      const nowSec = Math.floor(Date.now() / 1000);
      if (Math.abs(nowSec - t) > 300) {
        throw new AppError(
          401,
          'STALE_WEBHOOK',
          'Webhook timestamp is outside the 300s tolerance window'
        );
      }

      const rawBody = req.rawBody;
      if (!rawBody) {
        throw new AppError(400, 'INVALID_BODY', 'Missing raw request body');
      }

      const expectedSig = crypto
        .createHmac('sha256', config.PAYMENT_WEBHOOK_SECRET)
        .update(`${t}.`)
        .update(rawBody)
        .digest();
      const providedSig = Buffer.from(v1, 'hex');

      if (
        expectedSig.length !== providedSig.length ||
        !crypto.timingSafeEqual(expectedSig, providedSig)
      ) {
        throw new AppError(401, 'INVALID_SIGNATURE', 'Webhook signature mismatch');
      }

      const body = webhookBodySchema.parse(req.body);

      const result = await withTxRetry(async (client) => {
        const orderRes = await client.query<{
          id: string;
          status: string;
          total: number;
          payment_status: string;
        }>(
          `SELECT id, status, total, payment_status FROM orders WHERE id = $1 FOR UPDATE`,
          [body.data.order_id]
        );
        const order = orderRes.rows[0];
        if (!order) {
          throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
        }

        const insertEvent = await client.query<{ id: string }>(
          `INSERT INTO payment_events (id, order_id, event_type, amount, payload)
           VALUES ($1, $2, $3, $4, $5::jsonb)
           ON CONFLICT (id) DO NOTHING
           RETURNING id`,
          [
            body.id,
            body.data.order_id,
            body.type,
            body.data.amount,
            JSON.stringify(body),
          ]
        );

        if (insertEvent.rowCount === 0) {
          return {
            ok: true,
            duplicate: true,
            order_id: order.id,
            payment_status: order.payment_status,
          };
        }

        if (body.data.amount !== order.total) {
          throw new AppError(
            400,
            'AMOUNT_MISMATCH',
            `Payment amount ${body.data.amount} does not match order total ${order.total}`,
            { expected: order.total, received: body.data.amount }
          );
        }

        await client.query(
          `UPDATE orders
           SET payment_status = 'SUCCEEDED',
               paid_at = COALESCE(paid_at, now()),
               updated_at = now()
           WHERE id = $1`,
          [order.id]
        );

        await client.query(
          `INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, metadata)
           VALUES ($1, $2, $2, NULL, 'payment_webhook', $3::jsonb)`,
          [
            order.id,
            order.status,
            JSON.stringify({ event_id: body.id, amount: body.data.amount }),
          ]
        );

        return {
          ok: true,
          duplicate: false,
          order_id: order.id,
          payment_status: 'SUCCEEDED',
        };
      });

      return result;
    }
  );
}
