import crypto from 'node:crypto';
import { FastifyReply, FastifyRequest } from 'fastify';
import jwt from 'jsonwebtoken';
import { config } from '../../config';
import { pool } from '../../db/pool';
import { AppError } from '../../errors';

export type UserRole = 'customer' | 'restaurant' | 'rider' | 'admin';

export interface AuthUser {
  sub: string;
  role: UserRole;
  is_demo?: boolean;
}

declare module 'fastify' {
  interface FastifyRequest {
    authUser?: AuthUser;
    rawBody?: Buffer;
  }
}

export function signToken(user: AuthUser, expiresIn: string | number = '24h'): string {
  const payload: { sub: string; role: UserRole; is_demo?: boolean } = {
    sub: user.sub,
    role: user.role,
  };
  if (user.is_demo) {
    payload.is_demo = true;
  }
  return jwt.sign(payload, config.JWT_SECRET, {
    expiresIn: expiresIn as jwt.SignOptions['expiresIn'],
  });
}

export function verifyToken(token: string): AuthUser {
  try {
    const decoded = jwt.verify(token, config.JWT_SECRET) as jwt.JwtPayload;
    if (
      !decoded ||
      typeof decoded.sub !== 'string' ||
      !['customer', 'restaurant', 'rider', 'admin'].includes(decoded.role)
    ) {
      throw new AppError(401, 'UNAUTHORIZED', 'Invalid token payload');
    }
    return {
      sub: decoded.sub,
      role: decoded.role as UserRole,
      is_demo: decoded.is_demo === true,
    };
  } catch (err) {
    if (err instanceof AppError) throw err;
    throw new AppError(401, 'UNAUTHORIZED', 'Invalid or expired token');
  }
}

export function extractBearerToken(req: FastifyRequest, allowQueryToken = false): string {
  const authHeader = req.headers.authorization;
  if (authHeader) {
    const parts = authHeader.split(' ');
    if (parts.length !== 2 || parts[0].toLowerCase() !== 'bearer' || !parts[1]) {
      throw new AppError(401, 'UNAUTHORIZED', 'Invalid Authorization header format');
    }
    return parts[1];
  }

  if (allowQueryToken) {
    const query = req.query as Record<string, unknown> | undefined;
    if (query && typeof query.token === 'string' && query.token.length > 0) {
      return query.token;
    }
  }

  throw new AppError(401, 'UNAUTHORIZED', 'Missing authentication token');
}

export async function authenticate(req: FastifyRequest, _reply: FastifyReply) {
  const token = extractBearerToken(req, false);
  req.authUser = verifyToken(token);
}

export async function authenticateSse(req: FastifyRequest, _reply: FastifyReply) {
  const token = extractBearerToken(req, true);
  req.authUser = verifyToken(token);
}

export function requireRole(...roles: UserRole[]) {
  return async (req: FastifyRequest, _reply: FastifyReply) => {
    if (!req.authUser) {
      throw new AppError(401, 'UNAUTHORIZED', 'Authentication required');
    }
    if (!roles.includes(req.authUser.role)) {
      throw new AppError(
        403,
        'FORBIDDEN',
        `Role '${req.authUser.role}' is not allowed to access this resource`
      );
    }
  };
}

export function hashPassword(password: string): string {
  const salt = crypto.randomBytes(16).toString('hex');
  const derived = crypto.scryptSync(password, salt, 64).toString('hex');
  return `${salt}:${derived}`;
}

export function verifyPassword(password: string, stored: string): boolean {
  const [salt, expectedHex] = stored.split(':');
  if (!salt || !expectedHex) return false;
  const derived = crypto.scryptSync(password, salt, 64);
  const expected = Buffer.from(expectedHex, 'hex');
  if (derived.length !== expected.length) return false;
  return crypto.timingSafeEqual(derived, expected);
}

export async function seedAdminFromEnv(): Promise<void> {
  if (!config.ADMIN_EMAIL || !config.ADMIN_PASSWORD) {
    return;
  }
  const email = config.ADMIN_EMAIL.toLowerCase();
  const passwordHash = hashPassword(config.ADMIN_PASSWORD);
  await pool.query(
    `INSERT INTO users (role, name, email, password_hash)
     VALUES ('admin', 'Admin', $1, $2)
     ON CONFLICT (email) DO UPDATE
       SET role = 'admin',
           password_hash = EXCLUDED.password_hash`,
    [email, passwordHash]
  );
}
