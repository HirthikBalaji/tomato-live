import crypto from 'node:crypto';
import { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { config } from '../../config';
import { withTxRetry } from '../../db/pool';
import { AppError } from '../../errors';
import { enqueueCapacityFreed } from '../dispatch/dispatch.queue';
import { publishOpsEventAsync } from '../ops/ops.events';
import { clearRiderOrderTracking, publishTrackingEvent } from '../tracking/pubsub';

const webhookBodySchema = z.object({
  id: z.string().min(1),
  type: z.enum(['payment.succeeded', 'payment.failed', 'payment.refunded']),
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
      let postCommitCancelledOrder: {
        id: string;
        rider_id: string | null;
        restaurant_id: string;
        eta_seconds: number | null;
        releasedRiderId: string | null;
      } | null = null;

      const result = await withTxRetry(async (client) => {
        const orderRes = await client.query<{
          id: string;
          status: string;
          total: number;
          payment_status: string;
          rider_id: string | null;
          restaurant_id: string;
          eta_seconds: number | null;
        }>(
          `SELECT id, status, total, payment_status, rider_id, restaurant_id, eta_seconds
           FROM orders
           WHERE id = $1
           FOR UPDATE`,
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

        if (body.type === 'payment.succeeded') {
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
              JSON.stringify({ event_id: body.id, type: body.type, amount: body.data.amount }),
            ]
          );

          return {
            ok: true,
            duplicate: false,
            order_id: order.id,
            payment_status: 'SUCCEEDED',
          };
        }

        if (body.type === 'payment.failed') {
          if (body.data.amount !== order.total) {
            throw new AppError(
              400,
              'AMOUNT_MISMATCH',
              `Payment amount ${body.data.amount} does not match order total ${order.total}`,
              { expected: order.total, received: body.data.amount }
            );
          }
          if (order.payment_status === 'SUCCEEDED' || order.payment_status === 'REFUNDED') {
            throw new AppError(
              409,
              'INVALID_PAYMENT_STATE',
              `Cannot mark payment FAILED when payment_status is ${order.payment_status}`
            );
          }

          const newStatus = order.status === 'PLACED' ? 'CANCELLED' : order.status;
          await client.query(
            `UPDATE orders
             SET payment_status = 'FAILED',
                 status = $2,
                 cancelled_at = CASE WHEN $2 = 'CANCELLED' THEN COALESCE(cancelled_at, now()) ELSE cancelled_at END,
                 cancel_reason = CASE WHEN $2 = 'CANCELLED' THEN COALESCE(cancel_reason, 'PAYMENT_FAILED') ELSE cancel_reason END,
                 updated_at = now()
             WHERE id = $1`,
            [order.id, newStatus]
          );

          await client.query(
            `INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, metadata)
             VALUES ($1, $2, $3, NULL, 'payment_webhook', $4::jsonb)`,
            [
              order.id,
              order.status,
              newStatus,
              JSON.stringify({ event_id: body.id, type: body.type, amount: body.data.amount }),
            ]
          );

          if (newStatus === 'CANCELLED' && order.status !== 'CANCELLED') {
            postCommitCancelledOrder = {
              id: order.id,
              rider_id: order.rider_id,
              restaurant_id: order.restaurant_id,
              eta_seconds: order.eta_seconds,
              releasedRiderId: null,
            };
          }

          return {
            ok: true,
            duplicate: false,
            order_id: order.id,
            payment_status: 'FAILED',
            status: newStatus,
          };
        }

        // payment.refunded
        if (body.data.amount > order.total) {
          throw new AppError(
            400,
            'AMOUNT_MISMATCH',
            `Refund amount ${body.data.amount} exceeds order total ${order.total}`,
            { max_refundable: order.total, received: body.data.amount }
          );
        }
        if (order.payment_status !== 'SUCCEEDED') {
          throw new AppError(
            409,
            'INVALID_PAYMENT_STATE',
            `Cannot process refund when payment_status is ${order.payment_status}`
          );
        }

        const shouldCancelPrePickup =
          order.status === 'PLACED' ||
          order.status === 'ACCEPTED' ||
          order.status === 'READY';
        const nextStatus = shouldCancelPrePickup ? 'CANCELLED' : order.status;

        await client.query(
          `UPDATE orders
           SET payment_status = 'REFUNDED',
               status = $2,
               cancelled_at = CASE WHEN $2 = 'CANCELLED' THEN COALESCE(cancelled_at, now()) ELSE cancelled_at END,
               cancel_reason = CASE WHEN $2 = 'CANCELLED' THEN COALESCE(cancel_reason, 'PAYMENT_REFUNDED') ELSE cancel_reason END,
               updated_at = now()
           WHERE id = $1`,
          [order.id, nextStatus]
        );

        let releasedRiderId: string | null = null;
        if (shouldCancelPrePickup) {
          const offerRes = await client.query<{
            id: string;
            rider_id: string;
            capacity_released: boolean;
          }>(
            `SELECT id, rider_id, capacity_released
             FROM offers
             WHERE order_id = $1 AND status IN ('PENDING', 'ACCEPTED')
             FOR UPDATE`,
            [order.id]
          );
          for (const offer of offerRes.rows) {
            if (!offer.capacity_released) {
              await client.query(
                `UPDATE offers
                 SET status = CASE WHEN status = 'PENDING' THEN 'CANCELLED' ELSE status END,
                     capacity_released = true,
                     resolved_at = COALESCE(resolved_at, now())
                 WHERE id = $1`,
                [offer.id]
              );
              await client.query(`UPDATE riders SET load = load - 1 WHERE id = $1`, [
                offer.rider_id,
              ]);
              releasedRiderId = offer.rider_id;
            }
          }
          postCommitCancelledOrder = {
            id: order.id,
            rider_id: order.rider_id,
            restaurant_id: order.restaurant_id,
            eta_seconds: order.eta_seconds,
            releasedRiderId,
          };
        }

        await client.query(
          `INSERT INTO order_events (order_id, from_status, to_status, actor_id, actor_role, metadata)
           VALUES ($1, $2, $3, NULL, 'payment_webhook', $4::jsonb)`,
          [
            order.id,
            order.status,
            nextStatus,
            JSON.stringify({ event_id: body.id, type: body.type, amount: body.data.amount }),
          ]
        );

        return {
          ok: true,
          duplicate: false,
          order_id: order.id,
          payment_status: 'REFUNDED',
          status: nextStatus,
        };
      });

      const cancelled = postCommitCancelledOrder as {
        id: string;
        rider_id: string | null;
        restaurant_id: string;
        eta_seconds: number | null;
        releasedRiderId: string | null;
      } | null;

      if (cancelled) {
        await clearRiderOrderTracking(cancelled.rider_id, cancelled.id);
        const ts = new Date().toISOString();
        await publishTrackingEvent({
          type: 'status',
          order_id: cancelled.id,
          status: 'CANCELLED',
          eta_seconds: cancelled.eta_seconds,
          rider_id: cancelled.rider_id,
          timestamp: ts,
        });
        publishOpsEventAsync({
          type: 'order_status',
          order_id: cancelled.id,
          status: 'CANCELLED',
          restaurant_id: cancelled.restaurant_id,
          rider_id: cancelled.rider_id,
          timestamp: ts,
        });
        if (cancelled.releasedRiderId) {
          await enqueueCapacityFreed(cancelled.releasedRiderId);
        }
      }

      return result;
    }
  );
}
