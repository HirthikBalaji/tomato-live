import fs from 'node:fs';
import path from 'node:path';
import { FastifyInstance } from 'fastify';
import { z } from 'zod';
import { authenticate, authenticateSse, requireRole } from '../auth/auth.service';
import { AppError } from '../../errors';
import { pool } from '../../db/pool';
import { enqueueOrderDispatch } from '../dispatch/dispatch.queue';
import {
  getDemoStatus,
  startDemoRun,
  stopDemoRun,
  triggerDemoChaos,
} from './demo.service';
import { askOpsCopilot } from './ops.copilot';
import {
  getAdminMetrics,
  getGeoZoneSummary,
  getOpsSnapshot,
  getOrderDispatchTrace,
  getOrderReplayTimeline,
  getPrometheusMetrics,
  getSupplyDemandHeatmap,
  opsStreamBroker,
} from './ops.service';

const orderTraceParamsSchema = z.object({
  id: z.string().uuid(),
});

const opsAskBodySchema = z.object({
  question: z.string().min(1).max(1000),
  order_id: z.string().uuid().optional(),
});

const chaosBodySchema = z.object({
  action: z.enum(['blackout_riders', 'surge_burst', 'accept_race']),
});

export async function opsRoutes(app: FastifyInstance) {
  app.addHook('onClose', async () => {
    await stopDemoRun();
    await opsStreamBroker.close();
  });

  app.get(
    '/ops',
    {
      schema: {
        tags: ['ops'],
        summary: 'Serve live operations dashboard (Leaflet + OpenStreetMap + SSE)',
      },
    },
    async (_req, reply) => {
      const htmlPath = path.resolve(process.cwd(), 'public', 'ops.html');
      const html = fs.readFileSync(htmlPath, 'utf8');
      return reply.type('text/html; charset=utf-8').send(html);
    }
  );

  app.get(
    '/metrics',
    {
      schema: {
        tags: ['ops'],
        summary: 'Prometheus exposition metrics endpoint',
      },
    },
    async (_req, reply) => {
      const body = await getPrometheusMetrics();
      return reply.type('text/plain; version=0.0.4; charset=utf-8').send(body);
    }
  );

  app.get(
    '/api/admin/zones',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'List active Redis spatial grid zones and rider counts',
      },
    },
    async () => getGeoZoneSummary()
  );

  app.get(
    '/api/admin/heatmap',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'Get spatial supply-vs-demand heatmap cells and active surge radius rings',
      },
    },
    async () => getSupplyDemandHeatmap()
  );

  app.get(
    '/api/admin/metrics',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'Admin metrics: orders by status, online riders, queue depth, time-to-offer p50/p95, invariants',
      },
    },
    async () => {
      return getAdminMetrics();
    }
  );

  app.get(
    '/api/admin/orders/:id/dispatch-trace',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'Get dispatch round timeline with candidates, distance, load, and skip/choice reasons',
      },
    },
    async (req) => {
      const { id } = orderTraceParamsSchema.parse(req.params);
      return getOrderDispatchTrace(id);
    }
  );

  app.get(
    '/api/admin/orders/:id/replay',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'Get full chronological order replay timeline (events, dispatch rounds, rider breadcrumbs)',
      },
    },
    async (req) => {
      const { id } = orderTraceParamsSchema.parse(req.params);
      return getOrderReplayTimeline(id);
    }
  );

  app.post(
    '/api/admin/orders/:id/redispatch',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'Manually trigger dispatch enqueue for an unassigned READY order',
      },
    },
    async (req) => {
      const { id } = orderTraceParamsSchema.parse(req.params);
      const res = await pool.query<{ id: string; status: string; rider_id: string | null }>(
        `SELECT id, status, rider_id FROM orders WHERE id = $1`,
        [id]
      );
      const order = res.rows[0];
      if (!order) {
        throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
      }
      if (order.status !== 'READY' || order.rider_id !== null) {
        throw new AppError(
          409,
          'ILLEGAL_TRANSITION',
          'Only unassigned READY orders can be re-dispatched'
        );
      }
      await enqueueOrderDispatch(id);
      return { ok: true, order_id: id };
    }
  );

  app.post(
    '/api/admin/demo/start',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'Start a self-stopping 20-rider / 30-order demo simulation (single concurrent run)',
      },
    },
    async (_req, reply) => {
      const status = await startDemoRun(app);
      return reply.status(202).send(status);
    }
  );

  app.post(
    '/api/admin/demo/chaos',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'Trigger demo-isolated fault injection (blackout_riders, surge_burst, accept_race)',
      },
    },
    async (req) => {
      const body = chaosBodySchema.parse(req.body);
      return triggerDemoChaos(body.action);
    }
  );

  app.post(
    '/api/admin/ask',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'Admin Ops Copilot grounded in live metrics, delayed orders, and dispatch traces',
      },
    },
    async (req) => {
      const body = opsAskBodySchema.parse(req.body);
      return askOpsCopilot({
        question: body.question,
        orderId: body.order_id,
      });
    }
  );

  app.get(
    '/api/admin/demo/status',
    {
      preHandler: [authenticate, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'Get current demo run status',
      },
    },
    async () => {
      return getDemoStatus();
    }
  );

  app.get(
    '/api/admin/ops/stream',
    {
      preHandler: [authenticateSse, requireRole('admin')],
      schema: {
        tags: ['ops', 'admin'],
        summary: 'Admin SSE stream for live riders, orders, offer/accept/expiry feed, and metrics',
      },
    },
    async (req, reply) => {
      const snapshot = await getOpsSnapshot();

      reply.hijack();
      reply.raw.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache, no-transform',
        Connection: 'keep-alive',
        'X-Accel-Buffering': 'no',
      });

      const writeSse = (eventName: string, data: unknown) => {
        if (reply.raw.writableEnded) return;
        reply.raw.write(`event: ${eventName}\n`);
        reply.raw.write(`data: ${JSON.stringify(data)}\n\n`);
      };

      const unsubscribe = await opsStreamBroker.subscribe((rawMsg) => {
        try {
          const parsed = JSON.parse(rawMsg) as { type?: string };
          writeSse(parsed.type ?? 'message', parsed);
        } catch {
          // ignore malformed event
        }
      });

      writeSse('snapshot', snapshot);

      const metricsTimer = setInterval(async () => {
        try {
          const metrics = await getAdminMetrics();
          writeSse('metrics', { type: 'metrics', metrics });
        } catch {
          // ignore transient metrics error
        }
      }, 3000);

      const heartbeatTimer = setInterval(() => {
        writeSse('heartbeat', {
          type: 'heartbeat',
          timestamp: new Date().toISOString(),
        });
      }, 15000);

      let cleaned = false;
      const cleanup = () => {
        if (cleaned) return;
        cleaned = true;
        clearInterval(metricsTimer);
        clearInterval(heartbeatTimer);
        unsubscribe().catch(() => {});
      };

      req.raw.on('close', cleanup);
      reply.raw.on('close', cleanup);
    }
  );
}
