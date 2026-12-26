import { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { authenticate, requireRole } from '../auth/auth.service';
import { askSupportWithMeta, listDelayedOrders } from './support.service';

const askBodySchema = z.object({
  order_id: z.string().uuid(),
  question: z.string().min(1).max(1000),
});

const delayedQuerySchema = z.object({
  reason: z
    .enum([
      'PAYMENT_PENDING',
      'RESTAURANT_SLOW',
      'NO_RIDER_AVAILABLE',
      'RIDER_EN_ROUTE',
      'ON_TIME',
    ])
    .optional(),
});

const supportSourceCounts = { llm: 0, template: 0 };

export function getSupportSourceCounts() {
  return { ...supportSourceCounts };
}

export async function supportRoutes(app: FastifyInstance) {
  app.post(
    '/api/support/ask',
    {
      preHandler: [authenticate],
      schema: {
        tags: ['support'],
        summary: 'Ask AI support about an order (DB-grounded status, ETA, delay_reason)',
      },
    },
    async (req, reply) => {
      const body = askBodySchema.parse(req.body);
      const { meta, ...payload } = await askSupportWithMeta({
        orderId: body.order_id,
        question: body.question,
        callerId: req.authUser!.sub,
        callerRole: req.authUser!.role,
      });
      if (meta.source === 'llm') {
        supportSourceCounts.llm++;
      } else {
        supportSourceCounts.template++;
      }
      reply.header('X-Support-Source', meta.source);
      reply.header('X-Support-Tools', JSON.stringify(meta.tool_calls));
      reply.header('X-Support-Latency-Ms', String(meta.latency_ms));
      reply.header(
        'X-Support-Round-Latencies-Ms',
        JSON.stringify(meta.round_latencies_ms)
      );
      return payload;
    }
  );

  app.get(
    '/api/admin/delayed-orders',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['support', 'admin'],
        summary: 'List active delayed orders grouped by delay_reason (admin only)',
      },
    },
    async (req) => {
      const query = delayedQuerySchema.parse(req.query);
      return listDelayedOrders(query.reason);
    }
  );
}
