import { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { pool, withTx } from '../../db/pool';
import { AppError } from '../../errors';
import {
  authenticate,
  hashPassword,
  signToken,
  verifyPassword,
} from './auth.service';

const registerBodySchema = z.object({
  role: z.enum(['customer', 'restaurant', 'rider']),
  name: z.string().min(1).max(120),
  email: z.string().email(),
  password: z.string().min(6).max(128),
  lat: z.number().min(-90).max(90).optional(),
  lng: z.number().min(-180).max(180).optional(),
  capacity: z.number().int().min(1).max(10).optional(),
});

const loginBodySchema = z.object({
  email: z.string().email(),
  password: z.string().min(1),
});

export async function authRoutes(app: FastifyInstance) {
  app.post(
    '/api/auth/register',
    {
      schema: {
        tags: ['auth'],
        summary: 'Register a customer, restaurant, or rider account',
      },
    },
    async (req, reply) => {
      const body = registerBodySchema.parse(req.body);
      if (
        body.role === 'restaurant' &&
        (body.lat === undefined || body.lng === undefined)
      ) {
        throw new AppError(
          400,
          'VALIDATION_ERROR',
          'Restaurant registration requires lat and lng'
        );
      }

      const passwordHash = hashPassword(body.password);

      try {
        const user = await withTx(async (client) => {
          const userRes = await client.query<{
            id: string;
            role: 'customer' | 'restaurant' | 'rider';
            name: string;
          }>(
            `INSERT INTO users (role, name, email, password_hash)
             VALUES ($1, $2, $3, $4)
             RETURNING id, role, name`,
            [body.role, body.name, body.email.toLowerCase(), passwordHash]
          );
          const created = userRes.rows[0];

          if (body.role === 'restaurant') {
            await client.query(
              `INSERT INTO restaurants (id, name, lat, lng)
               VALUES ($1, $2, $3, $4)`,
              [created.id, body.name, body.lat, body.lng]
            );
          } else if (body.role === 'rider') {
            await client.query(
              `INSERT INTO riders (id, name, capacity)
               VALUES ($1, $2, $3)`,
              [created.id, body.name, body.capacity ?? 2]
            );
          }

          return created;
        });

        const token = signToken({ sub: user.id, role: user.role });
        return reply.status(201).send({
          id: user.id,
          role: user.role,
          name: user.name,
          token,
        });
      } catch (err: unknown) {
        if (
          err &&
          typeof err === 'object' &&
          (err as { code?: string }).code === '23505'
        ) {
          throw new AppError(409, 'EMAIL_EXISTS', 'Email is already registered');
        }
        throw err;
      }
    }
  );

  app.post(
    '/api/auth/login',
    {
      schema: {
        tags: ['auth'],
        summary: 'Authenticate with email and password',
      },
    },
    async (req) => {
      const body = loginBodySchema.parse(req.body);
      const res = await pool.query<{
        id: string;
        role: 'customer' | 'restaurant' | 'rider' | 'admin';
        name: string;
        password_hash: string | null;
      }>(
        `SELECT id, role, name, password_hash FROM users WHERE email = $1`,
        [body.email.toLowerCase()]
      );

      const user = res.rows[0];
      if (
        !user ||
        !user.password_hash ||
        !verifyPassword(body.password, user.password_hash)
      ) {
        throw new AppError(401, 'INVALID_CREDENTIALS', 'Invalid email or password');
      }

      const token = signToken({ sub: user.id, role: user.role });
      return { id: user.id, role: user.role, name: user.name, token };
    }
  );

  app.get(
    '/api/auth/me',
    {
      preHandler: [authenticate],
      schema: {
        tags: ['auth'],
        summary: 'Get authenticated caller identity',
      },
    },
    async (req) => {
      return { id: req.authUser!.sub, role: req.authUser!.role };
    }
  );
}
