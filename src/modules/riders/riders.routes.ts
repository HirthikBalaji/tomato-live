import { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { AppError } from '../../errors';
import { authenticate, requireRole } from '../auth/auth.service';
import {
  acceptRiderOffer,
  getPendingRiderOffers,
  pingRiderLocation,
  rejectRiderOffer,
  setRiderAvailability,
} from './riders.service';

const rejectBodySchema = z
  .object({
    reason: z.string().max(200).optional(),
  })
  .optional();

const shiftStatusBodySchema = z.object({
  status: z.enum(['AVAILABLE', 'ON_BREAK', 'OFFLINE']),
});

const riderParamsSchema = z.object({
  id: z.string().uuid(),
});

const acceptOfferParamsSchema = z.object({
  id: z.string().uuid(),
  offerId: z.string().uuid(),
});

const locationBodySchema = z.object({
  lat: z.number().min(-90).max(90),
  lng: z.number().min(-180).max(180),
});

function assertRiderOwnership(authUserId: string, routeRiderId: string) {
  if (authUserId !== routeRiderId) {
    throw new AppError(403, 'FORBIDDEN', 'A rider may only act as themself');
  }
}

export async function riderRoutes(app: FastifyInstance) {
  app.post(
    '/api/riders/:id/location',
    {
      preHandler: [authenticate, requireRole('rider')],
      schema: {
        tags: ['riders'],
        summary: 'Report rider GPS ping (Redis GEO + last-seen only)',
      },
    },
    async (req) => {
      const { id } = riderParamsSchema.parse(req.params);
      assertRiderOwnership(req.authUser!.sub, id);
      const body = locationBodySchema.parse(req.body);
      return pingRiderLocation(id, body.lat, body.lng, Boolean(req.authUser!.is_demo));
    }
  );

  app.get(
    '/api/riders/:id/offers',
    {
      preHandler: [authenticate, requireRole('rider')],
      schema: {
        tags: ['riders'],
        summary: 'List pending, unexpired delivery offers for the rider',
      },
    },
    async (req) => {
      const { id } = riderParamsSchema.parse(req.params);
      assertRiderOwnership(req.authUser!.sub, id);
      return getPendingRiderOffers(id);
    }
  );

  app.post(
    '/api/riders/:id/offers/:offerId/accept',
    {
      preHandler: [authenticate, requireRole('rider')],
      schema: {
        tags: ['riders'],
        summary: 'Accept a pending delivery offer atomically',
      },
    },
    async (req) => {
      const { id, offerId } = acceptOfferParamsSchema.parse(req.params);
      assertRiderOwnership(req.authUser!.sub, id);
      return acceptRiderOffer(id, offerId);
    }
  );

  app.post(
    '/api/riders/:id/offers/:offerId/reject',
    {
      preHandler: [authenticate, requireRole('rider')],
      schema: {
        tags: ['riders'],
        summary: 'Explicitly reject a pending offer, release capacity, and immediately re-dispatch',
      },
    },
    async (req) => {
      const { id, offerId } = acceptOfferParamsSchema.parse(req.params);
      assertRiderOwnership(req.authUser!.sub, id);
      const body = rejectBodySchema.parse(req.body);
      return rejectRiderOffer(id, offerId, body?.reason);
    }
  );

  app.post(
    '/api/riders/:id/status',
    {
      preHandler: [authenticate, requireRole('rider')],
      schema: {
        tags: ['riders'],
        summary: 'Toggle rider shift availability (AVAILABLE, ON_BREAK, OFFLINE)',
      },
    },
    async (req) => {
      const { id } = riderParamsSchema.parse(req.params);
      assertRiderOwnership(req.authUser!.sub, id);
      const body = shiftStatusBodySchema.parse(req.body);
      return setRiderAvailability(id, body.status, Boolean(req.authUser!.is_demo));
    }
  );
}
