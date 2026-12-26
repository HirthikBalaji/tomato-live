import { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { withTx } from '../../db/pool';
import { signToken } from '../auth/auth.service';

const evalActorsSchema = z.object({
  riders: z.number().int().min(0).max(1000).default(0),
  restaurants: z.number().int().min(0).max(500).default(0),
  customers: z.number().int().min(0).max(1000).default(0),
  near: z.object({
    lat: z.number().min(-90).max(90),
    lng: z.number().min(-180).max(180),
  }),
  rider_capacity: z.number().int().min(1).max(20).default(2),
});

export async function evalRoutes(app: FastifyInstance) {
  app.post(
    '/api/eval/actors',
    {
      schema: {
        tags: ['eval'],
        summary: 'Provision test riders, restaurants, and customers (eval mode)',
      },
    },
    async (req, reply) => {
      const body = evalActorsSchema.parse(req.body);

      const result = await withTx(async (client) => {
        const riders: Array<{ id: string; token: string; capacity: number }> = [];
        const restaurants: Array<{ id: string; token: string }> = [];
        const customers: Array<{ id: string; token: string }> = [];

        for (let i = 0; i < body.riders; i++) {
          const userRes = await client.query<{ id: string }>(
            `INSERT INTO users (role, name) VALUES ('rider', $1) RETURNING id`,
            [`eval-rider-${i + 1}`]
          );
          const id = userRes.rows[0].id;
          await client.query(
            `INSERT INTO riders (id, name, capacity, load) VALUES ($1, $2, $3, 0)`,
            [id, `eval-rider-${i + 1}`, body.rider_capacity]
          );
          riders.push({
            id,
            token: signToken({ sub: id, role: 'rider' }),
            capacity: body.rider_capacity,
          });
        }

        for (let i = 0; i < body.restaurants; i++) {
          const userRes = await client.query<{ id: string }>(
            `INSERT INTO users (role, name) VALUES ('restaurant', $1) RETURNING id`,
            [`eval-restaurant-${i + 1}`]
          );
          const id = userRes.rows[0].id;
          // Place restaurants near the requested point (~0-800m jitter, first right at near)
          const jitterLat = i === 0 ? 0 : (Math.random() - 0.5) * 0.012;
          const jitterLng = i === 0 ? 0 : (Math.random() - 0.5) * 0.012;
          await client.query(
            `INSERT INTO restaurants (id, name, lat, lng) VALUES ($1, $2, $3, $4)`,
            [
              id,
              `eval-restaurant-${i + 1}`,
              body.near.lat + jitterLat,
              body.near.lng + jitterLng,
            ]
          );
          restaurants.push({
            id,
            token: signToken({ sub: id, role: 'restaurant' }),
          });
        }

        for (let i = 0; i < body.customers; i++) {
          const userRes = await client.query<{ id: string }>(
            `INSERT INTO users (role, name) VALUES ('customer', $1) RETURNING id`,
            [`eval-customer-${i + 1}`]
          );
          const id = userRes.rows[0].id;
          customers.push({
            id,
            token: signToken({ sub: id, role: 'customer' }),
          });
        }

        return { riders, restaurants, customers };
      });

      return reply.status(201).send(result);
    }
  );
}
