import { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { AppError } from '../../errors';
import { authenticate, requireRole } from '../auth/auth.service';
import {
  createOrderIdempotent,
  getOrderForActor,
  transitionOrderStatus,
  updateOrderPrepTime,
} from './orders.service';

const createOrderSchema = z.object({
  restaurant_id: z.string().uuid(),
  items: z
    .array(
      z.object({
        name: z.string().min(1).max(200),
        quantity: z.number().int().positive().max(100),
        unit_price: z.number().int().nonnegative().max(10_000_000),
      })
    )
    .min(1),
  delivery_location: z.object({
    lat: z.number().min(-90).max(90),
    lng: z.number().min(-180).max(180),
  }),
  prep_seconds: z.number().int().min(0).max(7200).optional(),
  jit_lead_seconds: z.number().int().min(0).max(3600).optional(),
});

const statusBodySchema = z.object({
  status: z.enum(['ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED']),
  reason: z.string().max(500).optional(),
});

const prepTimeBodySchema = z.object({
  prep_seconds: z.number().int().min(0).max(7200),
});

const orderParamsSchema = z.object({
  id: z.string().uuid(),
});

export async function orderRoutes(app: FastifyInstance) {
  app.post(
    '/api/orders',
    {
      preHandler: [authenticate, requireRole('customer')],
      schema: {
        tags: ['orders'],
        summary: 'Create a new food delivery order (idempotent via Idempotency-Key)',
      },
    },
    async (req, reply) => {
      const idempotencyKeyRaw = req.headers['idempotency-key'];
      const idempotencyKey = Array.isArray(idempotencyKeyRaw)
        ? idempotencyKeyRaw[0]
        : idempotencyKeyRaw;

      if (!idempotencyKey || idempotencyKey.trim().length === 0) {
        throw new AppError(
          400,
          'MISSING_IDEMPOTENCY_KEY',
          'Idempotency-Key header is required'
        );
      }

      const body = createOrderSchema.parse(req.body);
      const { order, created } = await createOrderIdempotent({
        customerId: req.authUser!.sub,
        idempotencyKey: idempotencyKey.trim(),
        rawBodyForHash: req.body,
        restaurantId: body.restaurant_id,
        items: body.items,
        deliveryLocation: body.delivery_location,
        prepSeconds: body.prep_seconds,
        jitLeadSeconds: body.jit_lead_seconds,
      });

      const formatted = {
        id: order.id,
        customer_id: order.customer_id,
        restaurant_id: order.restaurant_id,
        rider_id: order.rider_id,
        status: order.status,
        payment_status: order.payment_status,
        items: order.items,
        total: order.total,
        delivery_location: {
          lat: order.delivery_lat,
          lng: order.delivery_lng,
        },
        prep_seconds: order.prep_seconds,
        jit_lead_seconds: order.jit_lead_seconds ?? null,
        jit_dispatch_at: order.jit_dispatch_at ? order.jit_dispatch_at.toISOString() : null,
        eta_seconds: order.eta_seconds,
        placed_at: order.placed_at.toISOString(),
        paid_at: order.paid_at ? order.paid_at.toISOString() : null,
        accepted_at: order.accepted_at ? order.accepted_at.toISOString() : null,
        ready_at: order.ready_at ? order.ready_at.toISOString() : null,
        assigned_at: order.assigned_at ? order.assigned_at.toISOString() : null,
        picked_up_at: order.picked_up_at ? order.picked_up_at.toISOString() : null,
        delivered_at: order.delivered_at ? order.delivered_at.toISOString() : null,
        cancelled_at: order.cancelled_at ? order.cancelled_at.toISOString() : null,
        cancel_reason: order.cancel_reason,
      };

      return reply.status(created ? 201 : 200).send(formatted);
    }
  );

  app.get(
    '/api/orders/:id',
    {
      preHandler: [authenticate],
      schema: {
        tags: ['orders'],
        summary: 'Get order details including id, status, total, and live ETA',
      },
    },
    async (req) => {
      const { id } = orderParamsSchema.parse(req.params);
      return getOrderForActor(id, req.authUser!.sub, req.authUser!.role);
    }
  );

  app.post(
    '/api/orders/:id/status',
    {
      preHandler: [authenticate],
      schema: {
        tags: ['orders'],
        summary: 'Transition an order through the state machine',
      },
    },
    async (req) => {
      const { id } = orderParamsSchema.parse(req.params);
      const body = statusBodySchema.parse(req.body);
      return transitionOrderStatus({
        orderId: id,
        targetStatus: body.status,
        actorId: req.authUser!.sub,
        actorRole: req.authUser!.role,
        reason: body.reason,
      });
    }
  );

  app.post(
    '/api/orders/:id/prep-time',
    {
      preHandler: [authenticate],
      schema: {
        tags: ['orders'],
        summary: 'Adjust remaining prep_seconds and broadcast recalculated ETA via SSE',
      },
    },
    async (req) => {
      const { id } = orderParamsSchema.parse(req.params);
      const body = prepTimeBodySchema.parse(req.body);
      return updateOrderPrepTime({
        orderId: id,
        prepSeconds: body.prep_seconds,
        actorId: req.authUser!.sub,
        actorRole: req.authUser!.role,
      });
    }
  );
}
