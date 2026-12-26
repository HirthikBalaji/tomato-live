import { FastifyInstance } from 'fastify';
import Redis from 'ioredis';
import { z } from 'zod';
import { pool } from '../../db/pool';
import { AppError } from '../../errors';
import { createPubSubClient } from '../../redis/client';
import { authenticateSse } from '../auth/auth.service';
import { OrderRow } from '../orders/orders.service';
import { computeEtaSeconds, getRiderSpeedKmh } from './eta.service';
import {
  getCachedOrderEta,
  getRiderGeoPosition,
  orderTrackChannel,
  TrackingEvent,
} from './pubsub';

type ChannelListener = (payload: string) => void;

class TrackingBroker {
  private sub: Redis | null = null;
  private listeners = new Map<string, Set<ChannelListener>>();

  private ensureClient(): Redis {
    if (!this.sub) {
      this.sub = createPubSubClient();
      this.sub.on('message', (channel: string, message: string) => {
        const subs = this.listeners.get(channel);
        if (!subs) return;
        for (const fn of subs) {
          try {
            fn(message);
          } catch {
            // ignore listener write errors
          }
        }
      });
    }
    return this.sub;
  }

  async subscribe(channel: string, listener: ChannelListener): Promise<() => Promise<void>> {
    const client = this.ensureClient();
    let set = this.listeners.get(channel);
    const isFirst = !set;
    if (!set) {
      set = new Set();
      this.listeners.set(channel, set);
    }
    set.add(listener);
    if (isFirst) {
      await client.subscribe(channel);
    }

    return async () => {
      const current = this.listeners.get(channel);
      if (!current) return;
      current.delete(listener);
      if (current.size === 0) {
        this.listeners.delete(channel);
        if (this.sub) {
          await this.sub.unsubscribe(channel).catch(() => {});
        }
      }
    };
  }

  getActiveSubscriptionCount(): number {
    let total = 0;
    for (const set of this.listeners.values()) {
      total += set.size;
    }
    return total;
  }

  async close(): Promise<void> {
    this.listeners.clear();
    if (this.sub) {
      await this.sub.quit().catch(() => {});
      this.sub = null;
    }
  }
}

export const trackingBroker = new TrackingBroker();

const trackParamsSchema = z.object({
  id: z.string().uuid(),
});

export async function trackingRoutes(app: FastifyInstance) {
  app.get(
    '/api/orders/:id/track',
    {
      preHandler: [authenticateSse],
      schema: {
        tags: ['tracking'],
        summary: 'Subscribe to live SSE tracking events (snapshot, status, location, 15s heartbeat)',
      },
    },
    async (req, reply) => {
      const { id } = trackParamsSchema.parse(req.params);
      const user = req.authUser!;

      const res = await pool.query<OrderRow>(
        `SELECT o.*, r.lat AS restaurant_lat, r.lng AS restaurant_lng
         FROM orders o
         JOIN restaurants r ON r.id = o.restaurant_id
         WHERE o.id = $1`,
        [id]
      );
      const order = res.rows[0];
      if (!order) {
        throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
      }

      if (user.role === 'customer' && order.customer_id !== user.sub) {
        throw new AppError(403, 'FORBIDDEN', 'You do not own this order');
      }
      if (user.role === 'restaurant' && order.restaurant_id !== user.sub) {
        throw new AppError(403, 'FORBIDDEN', 'Order belongs to another restaurant');
      }
      if (user.role === 'rider' && order.rider_id !== user.sub) {
        throw new AppError(403, 'FORBIDDEN', 'Order is not assigned to you');
      }

      const riderLocation = order.rider_id
        ? await getRiderGeoPosition(order.rider_id, order.is_demo)
        : null;
      const riderSpeed = order.rider_id
        ? await getRiderSpeedKmh(order.rider_id)
        : null;
      const cachedEta = await getCachedOrderEta(order.id);
      const etaSeconds =
        order.status === 'DELIVERED' || order.status === 'CANCELLED'
          ? order.eta_seconds
          : cachedEta ??
            computeEtaSeconds({
              status: order.status,
              restaurant: {
                lat: order.restaurant_lat!,
                lng: order.restaurant_lng!,
              },
              delivery: { lat: order.delivery_lat, lng: order.delivery_lng },
              riderLocation,
              riderSpeedKmh: riderSpeed,
              prepSeconds: order.prep_seconds,
              acceptedAt: order.accepted_at,
            });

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

      const channel = orderTrackChannel(order.id);
      const unsubscribe = await trackingBroker.subscribe(channel, (rawMsg) => {
        try {
          const parsed = JSON.parse(rawMsg) as TrackingEvent;
          writeSse(parsed.type, parsed);
        } catch {
          // ignore malformed event
        }
      });

      const snapshot: TrackingEvent = {
        type: 'snapshot',
        order_id: order.id,
        status: order.status,
        eta_seconds: etaSeconds,
        rider_id: order.rider_id,
        location: riderLocation,
        timestamp: new Date().toISOString(),
      };
      writeSse('snapshot', snapshot);

      const heartbeatTimer = setInterval(() => {
        writeSse('heartbeat', {
          type: 'heartbeat',
          order_id: order.id,
          timestamp: new Date().toISOString(),
        });
      }, 15000);

      let cleanedUp = false;
      const cleanup = () => {
        if (cleanedUp) return;
        cleanedUp = true;
        clearInterval(heartbeatTimer);
        unsubscribe().catch(() => {});
      };

      req.raw.on('close', cleanup);
      reply.raw.on('close', cleanup);
    }
  );
}
