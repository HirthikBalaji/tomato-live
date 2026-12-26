import Fastify, { FastifyInstance } from 'fastify';
import rateLimit from '@fastify/rate-limit';
import swagger from '@fastify/swagger';
import swaggerUi from '@fastify/swagger-ui';
import { config } from './config';
import { AppError, registerErrorHandlers } from './errors';
import { extractBearerToken, verifyToken } from './modules/auth/auth.service';
import { authRoutes } from './modules/auth/auth.routes';
import { evalRoutes } from './modules/eval/eval.routes';
import { opsRoutes } from './modules/ops/ops.routes';
import { orderRoutes } from './modules/orders/orders.routes';
import { paymentRoutes } from './modules/payments/payments.routes';
import { riderRoutes } from './modules/riders/riders.routes';
import { supportRoutes } from './modules/support/support.routes';
import { trackingRoutes } from './modules/tracking/tracking.routes';
import { redis } from './redis/client';

export async function buildApp(options?: {
  logger?: boolean;
  rateLimitMax?: number;
}): Promise<FastifyInstance> {
  const app = Fastify({
    logger: options?.logger ?? config.NODE_ENV !== 'test',
  });

  // Capture raw body bytes for constant-time HMAC webhook verification
  app.removeContentTypeParser('application/json');
  app.addContentTypeParser(
    'application/json',
    { parseAs: 'buffer' },
    (req, body: Buffer, done) => {
      req.rawBody = body;
      if (body.length === 0) {
        done(null, {});
        return;
      }
      try {
        const parsed = JSON.parse(body.toString('utf8'));
        done(null, parsed);
      } catch (err) {
        done(
          new AppError(400, 'INVALID_JSON', 'Malformed JSON request body', {
            detail: err instanceof Error ? err.message : 'Invalid JSON',
          })
        );
      }
    }
  );

  registerErrorHandlers(app);

  await app.register(rateLimit, {
    max: options?.rateLimitMax ?? config.RATE_LIMIT_MAX_PER_MIN,
    timeWindow: '1 minute',
    redis,
    allowList: (req) =>
      req.url === '/health' ||
      req.url === '/metrics' ||
      req.url === '/ops' ||
      req.url.startsWith('/docs'),
    keyGenerator: (req) => {
      try {
        const token = extractBearerToken(req, true);
        const user = verifyToken(token);
        return `actor:${user.role}:${user.sub}`;
      } catch {
        return `ip:${req.ip}`;
      }
    },
    errorResponseBuilder: (_req, context) =>
      new AppError(
        context.statusCode,
        'RATE_LIMITED',
        `Rate limit exceeded, retry in ${Math.ceil(context.ttl / 1000)}s`,
        { max: context.max, ttl_ms: context.ttl }
      ),
  });

  await app.register(swagger, {
    openapi: {
      info: {
        title: 'Tomato Live API',
        description: 'Order dispatch and live tracking backend',
        version: '1.0.0',
      },
      components: {
        securitySchemes: {
          bearerAuth: {
            type: 'http',
            scheme: 'bearer',
            bearerFormat: 'JWT',
          },
        },
      },
      security: [{ bearerAuth: [] }],
    },
  });

  await app.register(swaggerUi, {
    routePrefix: '/docs',
    uiConfig: {
      docExpansion: 'list',
      deepLinking: false,
    },
  });

  app.get('/', { schema: { hide: true } }, async (_req, reply) =>
    reply.redirect('/docs')
  );
  app.get('/health', async () => ({ ok: true }));

  await app.register(authRoutes);
  await app.register(orderRoutes);
  await app.register(paymentRoutes);
  await app.register(riderRoutes);
  await app.register(trackingRoutes);
  await app.register(supportRoutes);
  await app.register(opsRoutes);

  if (config.ENABLE_EVAL_HOOKS) {
    await app.register(evalRoutes);
  }

  return app;
}
