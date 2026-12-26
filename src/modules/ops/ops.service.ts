import Redis from 'ioredis';
import { config } from '../../config';
import { getTxRetryCount, pool } from '../../db/pool';
import { AppError } from '../../errors';
import { createPubSubClient, redis } from '../../redis/client';
import { getDispatchQueue } from '../dispatch/dispatch.queue';
import { getSupportSourceCounts } from '../support/support.routes';
import { trackingBroker } from '../tracking/tracking.routes';
import {
  getRiderActiveZonesSetKey,
  getRiderZoneGeoKey,
  RIDER_GEO_DEMO_KEY,
  RIDER_GEO_KEY,
  RIDER_LAST_SEEN_DEMO_KEY,
  RIDER_LAST_SEEN_KEY,
} from '../tracking/pubsub';
import {
  DispatchTraceCandidate,
  DispatchTraceRound,
  OPS_EVENTS_CHANNEL,
  OPS_FEED_KEY,
  OpsFeedItem,
} from './ops.events';

export interface TelemetryPoint {
  timestamp: string;
  redis_ops_per_sec: number;
  queue_depth: number;
  tx_retries: number;
  sse_connections: number;
}

const telemetryHistory: TelemetryPoint[] = [];
const TELEMETRY_HISTORY_MAX = 30;

export async function getAdminMetrics() {
  const [
    statusRes,
    latencyRes,
    dupRes,
    capRes,
    queueCounts,
    onlineRealRiders,
    onlineDemoRiders,
    redisOpsPerSec,
  ] = await Promise.all([
    pool.query<{ status: string; count: number }>(
      `SELECT status, count(*)::int AS count FROM orders GROUP BY status`
    ),
    pool.query<{ p50_ms: number; p95_ms: number; sample_count: number }>(
      `SELECT
         COALESCE(ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (
           ORDER BY GREATEST(0, EXTRACT(EPOCH FROM (f.created_at - o.ready_at)) * 1000)
         ))::int, 0) AS p50_ms,
         COALESCE(ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (
           ORDER BY GREATEST(0, EXTRACT(EPOCH FROM (f.created_at - o.ready_at)) * 1000)
         ))::int, 0) AS p95_ms,
         count(*)::int AS sample_count
       FROM (
         SELECT DISTINCT ON (order_id) order_id, created_at
         FROM offers
         ORDER BY order_id, created_at ASC
       ) f
       JOIN orders o ON o.id = f.order_id
       WHERE o.ready_at IS NOT NULL`
    ),
    pool.query<{ cnt: number }>(
      `SELECT count(*)::int AS cnt
       FROM (
         SELECT order_id
         FROM offers
         WHERE status IN ('PENDING', 'ACCEPTED')
         GROUP BY order_id
         HAVING count(*) > 1
       ) sub`
    ),
    pool.query<{ cnt: number }>(
      `SELECT count(*)::int AS cnt
       FROM (
         SELECT r.id
         FROM riders r
         LEFT JOIN offers f
           ON f.rider_id = r.id
           AND f.status IN ('PENDING', 'ACCEPTED')
           AND f.capacity_released = false
         GROUP BY r.id, r.capacity, r.load
         HAVING r.load < 0 OR r.load > r.capacity OR count(f.id) > r.capacity
       ) sub`
    ),
    getDispatchQueue().getJobCounts('waiting', 'active', 'delayed'),
    redis.zcount(
      RIDER_LAST_SEEN_KEY,
      Date.now() - config.RIDER_OFFLINE_SECONDS * 1000,
      '+inf'
    ),
    redis.zcount(
      RIDER_LAST_SEEN_DEMO_KEY,
      Date.now() - config.RIDER_OFFLINE_SECONDS * 1000,
      '+inf'
    ),
    getRedisOpsPerSec(),
  ]);
  const onlineRiders = onlineRealRiders + onlineDemoRiders;

  const ordersByStatus: Record<string, number> = {
    PLACED: 0,
    ACCEPTED: 0,
    READY: 0,
    PICKED_UP: 0,
    DELIVERED: 0,
    CANCELLED: 0,
  };
  for (const row of statusRes.rows) {
    ordersByStatus[row.status] = row.count;
  }

  const latRow = latencyRes.rows[0] ?? { p50_ms: 0, p95_ms: 0, sample_count: 0 };
  const queueTotal =
    (queueCounts.waiting ?? 0) +
    (queueCounts.active ?? 0) +
    (queueCounts.delayed ?? 0);
  const nowIso = new Date().toISOString();
  const systemHealth = {
    redis_ops_per_sec: redisOpsPerSec,
    tx_retries: getTxRetryCount(),
    sse_connections: trackingBroker.getActiveSubscriptionCount(),
  };

  telemetryHistory.push({
    timestamp: nowIso,
    redis_ops_per_sec: systemHealth.redis_ops_per_sec,
    queue_depth: queueTotal,
    tx_retries: systemHealth.tx_retries,
    sse_connections: systemHealth.sse_connections,
  });
  if (telemetryHistory.length > TELEMETRY_HISTORY_MAX) {
    telemetryHistory.shift();
  }

  return {
    orders_by_status: ordersByStatus,
    online_riders: onlineRiders,
    queue_depth: {
      waiting: queueCounts.waiting ?? 0,
      active: queueCounts.active ?? 0,
      delayed: queueCounts.delayed ?? 0,
      total: queueTotal,
    },
    time_to_offer: {
      p50_ms: latRow.p50_ms,
      p95_ms: latRow.p95_ms,
      sample_count: latRow.sample_count,
    },
    double_assignments: dupRes.rows[0]?.cnt ?? 0,
    capacity_violations: capRes.rows[0]?.cnt ?? 0,
    system_health: systemHealth,
    timestamp: nowIso,
  };
}

export async function getRedisOpsPerSec(): Promise<number> {
  try {
    const info = await redis.info('stats');
    const match = info.match(/instantaneous_ops_per_sec:(\d+)/);
    return match ? Number(match[1]) : 0;
  } catch {
    return 0;
  }
}

export async function getPrometheusMetrics(): Promise<string> {
  const [m, redisOpsPerSec] = await Promise.all([
    getAdminMetrics(),
    getRedisOpsPerSec(),
  ]);
  const supportCounts = getSupportSourceCounts();
  const sseConnections = trackingBroker.getActiveSubscriptionCount();
  const txRetries = getTxRetryCount();

  const lines: string[] = [
    '# HELP tomato_orders_total Current order count by lifecycle status',
    '# TYPE tomato_orders_total gauge',
    ...Object.entries(m.orders_by_status).map(
      ([status, count]) => `tomato_orders_total{status="${status}"} ${count}`
    ),
    '# HELP tomato_riders_online Currently online riders in Redis last-seen set',
    '# TYPE tomato_riders_online gauge',
    `tomato_riders_online ${m.online_riders}`,
    '# HELP tomato_dispatch_queue_depth BullMQ dispatch queue job count by state',
    '# TYPE tomato_dispatch_queue_depth gauge',
    `tomato_dispatch_queue_depth{state="waiting"} ${m.queue_depth.waiting}`,
    `tomato_dispatch_queue_depth{state="active"} ${m.queue_depth.active}`,
    `tomato_dispatch_queue_depth{state="delayed"} ${m.queue_depth.delayed}`,
    '# HELP tomato_dispatch_time_to_offer_ms Time from READY to first offer in milliseconds',
    '# TYPE tomato_dispatch_time_to_offer_ms gauge',
    `tomato_dispatch_time_to_offer_ms{quantile="0.5"} ${m.time_to_offer.p50_ms}`,
    `tomato_dispatch_time_to_offer_ms{quantile="0.95"} ${m.time_to_offer.p95_ms}`,
    '# HELP tomato_double_assignments_total Invariant violation count for duplicate active offers',
    '# TYPE tomato_double_assignments_total gauge',
    `tomato_double_assignments_total ${m.double_assignments}`,
    '# HELP tomato_capacity_violations_total Invariant violation count for rider capacity',
    '# TYPE tomato_capacity_violations_total gauge',
    `tomato_capacity_violations_total ${m.capacity_violations}`,
    '# HELP tomato_tx_retries_total Total Postgres serialization/deadlock transaction retries',
    '# TYPE tomato_tx_retries_total counter',
    `tomato_tx_retries_total ${txRetries}`,
    '# HELP tomato_sse_connections Active order SSE subscriber connections',
    '# TYPE tomato_sse_connections gauge',
    `tomato_sse_connections ${sseConnections}`,
    '# HELP tomato_redis_ops_per_sec Redis instantaneous commands per second',
    '# TYPE tomato_redis_ops_per_sec gauge',
    `tomato_redis_ops_per_sec ${redisOpsPerSec}`,
    '# HELP tomato_support_responses_total Support answers grouped by source',
    '# TYPE tomato_support_responses_total counter',
    `tomato_support_responses_total{source="llm"} ${supportCounts.llm}`,
    `tomato_support_responses_total{source="template"} ${supportCounts.template}`,
  ];

  return `${lines.join('\n')}\n`;
}

export async function getGeoZoneSummary() {
  const [realCells, demoCells] = await Promise.all([
    redis.smembers(getRiderActiveZonesSetKey(false)),
    redis.smembers(getRiderActiveZonesSetKey(true)),
  ]);
  const zones: Array<{ cell_id: string; is_demo: boolean; rider_count: number }> = [];
  const pipe = redis.pipeline();
  const keysMeta: Array<{ cellId: string; isDemo: boolean }> = [];
  for (const c of realCells) {
    pipe.zcard(getRiderZoneGeoKey(c, false));
    keysMeta.push({ cellId: c, isDemo: false });
  }
  for (const c of demoCells) {
    pipe.zcard(getRiderZoneGeoKey(c, true));
    keysMeta.push({ cellId: c, isDemo: true });
  }
  const counts = await pipe.exec();
  if (counts) {
    for (let i = 0; i < counts.length; i++) {
      const cnt = Number(counts[i]?.[1] ?? 0);
      if (cnt > 0) {
        zones.push({
          cell_id: keysMeta[i].cellId,
          is_demo: keysMeta[i].isDemo,
          rider_count: cnt,
        });
      }
    }
  }
  return { zones, zone_sharding_enabled: config.DISPATCH_USE_ZONE_SHARDING };
}

const HEATMAP_CELL_DEGREES = 0.01;

export async function getSupplyDemandHeatmap() {
  const cutoffMs = Date.now() - config.RIDER_OFFLINE_SECONDS * 1000;
  const [onlineRealIds, onlineDemoIds, ridersRes, waitingRes] = await Promise.all([
    redis.zrangebyscore(RIDER_LAST_SEEN_KEY, cutoffMs, '+inf'),
    redis.zrangebyscore(RIDER_LAST_SEEN_DEMO_KEY, cutoffMs, '+inf'),
    pool.query<{ id: string; load: number; capacity: number; availability: string }>(
      `SELECT id, load, capacity, availability FROM riders`
    ),
    pool.query<{
      restaurant_id: string;
      restaurant_name: string;
      lat: number;
      lng: number;
      waiting_count: number;
    }>(
      `SELECT r.id AS restaurant_id, r.name AS restaurant_name, r.lat, r.lng,
              count(o.id)::int AS waiting_count
       FROM orders o
       JOIN restaurants r ON r.id = o.restaurant_id
       WHERE o.status = 'READY'
         AND o.rider_id IS NULL
       GROUP BY r.id, r.name, r.lat, r.lng`
    ),
  ]);

  const riderMap = new Map(ridersRes.rows.map((r) => [r.id, r]));
  const cellMap = new Map<
    string,
    { cx: number; cy: number; waiting_orders: number; free_capacity: number; total_riders: number }
  >();

  const ensureCell = (lat: number, lng: number) => {
    const cx = Math.floor(lat / HEATMAP_CELL_DEGREES);
    const cy = Math.floor(lng / HEATMAP_CELL_DEGREES);
    const key = `${cx}:${cy}`;
    let entry = cellMap.get(key);
    if (!entry) {
      entry = { cx, cy, waiting_orders: 0, free_capacity: 0, total_riders: 0 };
      cellMap.set(key, entry);
    }
    return entry;
  };

  const addRidersFromGeo = async (ids: string[], geoKey: string) => {
    if (ids.length === 0) return;
    const positions = await redis.geopos(geoKey, ...ids);
    for (let i = 0; i < ids.length; i++) {
      const pos = positions[i];
      if (!pos || pos[0] === null || pos[1] === null) continue;
      const meta = riderMap.get(ids[i]);
      const cell = ensureCell(Number(pos[1]), Number(pos[0]));
      cell.total_riders++;
      if (meta && meta.availability === 'AVAILABLE') {
        cell.free_capacity += Math.max(0, meta.capacity - meta.load);
      }
    }
  };

  await Promise.all([
    addRidersFromGeo(onlineRealIds, RIDER_GEO_KEY),
    addRidersFromGeo(onlineDemoIds, RIDER_GEO_DEMO_KEY),
  ]);

  for (const row of waitingRes.rows) {
    const cell = ensureCell(row.lat, row.lng);
    cell.waiting_orders += row.waiting_count;
  }

  let totalWaiting = 0;
  let totalFree = 0;
  const cells = Array.from(cellMap.entries()).map(([cell_id, c]) => {
    totalWaiting += c.waiting_orders;
    totalFree += c.free_capacity;
    const surge = c.waiting_orders > c.free_capacity;
    const level: 'green' | 'amber' | 'red' = surge
      ? 'red'
      : c.waiting_orders > 0 && c.free_capacity <= c.waiting_orders + 1
      ? 'amber'
      : 'green';
    const lat0 = c.cx * HEATMAP_CELL_DEGREES;
    const lng0 = c.cy * HEATMAP_CELL_DEGREES;
    return {
      cell_id,
      bounds: [
        [lat0, lng0],
        [lat0 + HEATMAP_CELL_DEGREES, lng0 + HEATMAP_CELL_DEGREES],
      ],
      waiting_orders: c.waiting_orders,
      free_capacity: c.free_capacity,
      total_riders: c.total_riders,
      surge,
      level,
    };
  });

  const globalSurge = totalWaiting > totalFree && totalWaiting > 0;
  const surgeRadius = globalSurge
    ? config.DISPATCH_SURGE_RADIUS_METERS
    : config.DISPATCH_RADIUS_METERS;

  return {
    global_surge: globalSurge,
    active_radius_m: surgeRadius,
    cells,
    surge_restaurants: waitingRes.rows.map((r) => ({
      id: r.restaurant_id,
      name: r.restaurant_name,
      lat: r.lat,
      lng: r.lng,
      waiting_count: r.waiting_count,
      radius_m: surgeRadius,
    })),
    timestamp: new Date().toISOString(),
  };
}

export async function getOrderReplayTimeline(orderId: string) {
  const orderRes = await pool.query<{
    id: string;
    status: string;
    restaurant_id: string;
    rider_id: string | null;
    delivery_lat: number;
    delivery_lng: number;
    restaurant_lat: number;
    restaurant_lng: number;
    placed_at: Date;
    accepted_at: Date | null;
    ready_at: Date | null;
    assigned_at: Date | null;
    picked_up_at: Date | null;
    delivered_at: Date | null;
    cancelled_at: Date | null;
  }>(
    `SELECT o.id, o.status, o.restaurant_id, o.rider_id,
            o.delivery_lat, o.delivery_lng,
            r.lat AS restaurant_lat, r.lng AS restaurant_lng,
            o.placed_at, o.accepted_at, o.ready_at, o.assigned_at,
            o.picked_up_at, o.delivered_at, o.cancelled_at
     FROM orders o
     JOIN restaurants r ON r.id = o.restaurant_id
     WHERE o.id = $1`,
    [orderId]
  );
  const order = orderRes.rows[0];
  if (!order) {
    throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  }

  const [eventsRes, offersRes, rawRounds, rawBreadcrumbs] = await Promise.all([
    pool.query<{
      id: number;
      from_status: string | null;
      to_status: string;
      actor_role: string;
      metadata: Record<string, unknown>;
      created_at: Date;
    }>(
      `SELECT id, from_status, to_status, actor_role, metadata, created_at
       FROM order_events
       WHERE order_id = $1
       ORDER BY id ASC`,
      [orderId]
    ),
    pool.query<{
      id: string;
      rider_id: string;
      status: string;
      created_at: Date;
      accepted_at: Date | null;
      resolved_at: Date | null;
    }>(
      `SELECT id, rider_id, status, created_at, accepted_at, resolved_at
       FROM offers
       WHERE order_id = $1
       ORDER BY created_at ASC`,
      [orderId]
    ),
    redis.lrange(`dispatch:trace:${orderId}`, 0, -1),
    redis.lrange(`order:breadcrumbs:${orderId}`, 0, -1),
  ]);

  const rounds = rawRounds.map((raw, idx) => ({
    round: idx + 1,
    ...(JSON.parse(raw) as DispatchTraceRound),
  }));

  const breadcrumbs = rawBreadcrumbs
    .map((raw) => {
      try {
        return JSON.parse(raw) as {
          rider_id: string;
          lat: number;
          lng: number;
          eta_seconds: number | null;
          timestamp: string;
        };
      } catch {
        return null;
      }
    })
    .filter((x): x is NonNullable<typeof x> => x !== null);

  type ReplayStep = {
    timestamp: string;
    kind: 'order_event' | 'dispatch_round' | 'location';
    label: string;
    round?: number;
    surge?: boolean;
    radius_m?: number;
    candidates?: DispatchTraceCandidate[];
    location?: { lat: number; lng: number };
  };

  const timeline: ReplayStep[] = [];
  for (const ev of eventsRes.rows) {
    timeline.push({
      timestamp: ev.created_at.toISOString(),
      kind: 'order_event',
      label: ev.from_status
        ? `${ev.from_status} -> ${ev.to_status} (${ev.actor_role})`
        : `${ev.to_status} (${ev.actor_role})`,
    });
  }
  for (const rd of rounds) {
    timeline.push({
      timestamp: rd.timestamp,
      kind: 'dispatch_round',
      label: `Dispatch Round ${rd.round}${rd.surge ? ' [SURGE]' : ''} (${rd.candidates.length} candidates)`,
      round: rd.round,
      surge: rd.surge,
      radius_m: rd.radius_m,
      candidates: rd.candidates,
    });
  }
  for (const bc of breadcrumbs) {
    timeline.push({
      timestamp: bc.timestamp,
      kind: 'location',
      label: `Rider ping (${bc.lat.toFixed(4)}, ${bc.lng.toFixed(4)})`,
      location: { lat: bc.lat, lng: bc.lng },
    });
  }

  timeline.sort((a, b) => a.timestamp.localeCompare(b.timestamp));

  return {
    order,
    offers: offersRes.rows,
    rounds,
    breadcrumbs,
    timeline,
  };
}

export async function getOrderDispatchTrace(orderId: string) {
  const orderRes = await pool.query<{ id: string; status: string }>(
    `SELECT id, status FROM orders WHERE id = $1`,
    [orderId]
  );
  if (orderRes.rowCount === 0) {
    throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  }

  const rawRounds = await redis.lrange(`dispatch:trace:${orderId}`, 0, -1);
  const rounds = rawRounds.map((raw, idx) => {
    const parsed = JSON.parse(raw) as DispatchTraceRound;
    return {
      round: idx + 1,
      ...parsed,
    };
  });

  return {
    order_id: orderId,
    status: orderRes.rows[0].status,
    rounds,
  };
}

export async function getOpsSnapshot() {
  const cutoffMs = Date.now() - config.RIDER_OFFLINE_SECONDS * 1000;
  const [
    restaurantsRes,
    ridersRes,
    ordersRes,
    onlineRealIds,
    onlineDemoIds,
    rawFeed,
    metrics,
  ] = await Promise.all([
    pool.query<{ id: string; name: string; lat: number; lng: number }>(
      `SELECT id, name, lat, lng FROM restaurants ORDER BY created_at DESC LIMIT 200`
    ),
    pool.query<{ id: string; name: string; load: number; capacity: number }>(
      `SELECT id, name, load, capacity FROM riders`
    ),
    pool.query<{
      id: string;
      status: string;
      restaurant_id: string;
      rider_id: string | null;
      delivery_lat: number;
      delivery_lng: number;
      restaurant_lat: number;
      restaurant_lng: number;
      eta_seconds: number | null;
      total: number;
    }>(
      `SELECT o.id, o.status, o.restaurant_id, o.rider_id,
                o.delivery_lat, o.delivery_lng,
                r.lat AS restaurant_lat, r.lng AS restaurant_lng,
                o.eta_seconds, o.total
         FROM orders o
         JOIN restaurants r ON r.id = o.restaurant_id
         ORDER BY o.placed_at DESC
         LIMIT 250`
    ),
    redis.zrangebyscore(RIDER_LAST_SEEN_KEY, cutoffMs, '+inf'),
    redis.zrangebyscore(RIDER_LAST_SEEN_DEMO_KEY, cutoffMs, '+inf'),
    redis.lrange(OPS_FEED_KEY, 0, 49),
    getAdminMetrics(),
  ]);

  const riderMetaMap = new Map(ridersRes.rows.map((r) => [r.id, r]));
  const onlineRiders: Array<{
    id: string;
    name: string;
    lat: number;
    lng: number;
    load: number;
    capacity: number;
  }> = [];

  const appendPositions = async (ids: string[], geoKey: string) => {
    if (ids.length === 0) return;
    const positions = await redis.geopos(geoKey, ...ids);
    for (let i = 0; i < ids.length; i++) {
      const id = ids[i];
      const pos = positions[i];
      if (!pos || pos[0] === null || pos[1] === null) continue;
      const meta = riderMetaMap.get(id);
      onlineRiders.push({
        id,
        name: meta?.name ?? id.slice(0, 8),
        lng: Number(pos[0]),
        lat: Number(pos[1]),
        load: meta?.load ?? 0,
        capacity: meta?.capacity ?? 2,
      });
    }
  };

  await Promise.all([
    appendPositions(onlineRealIds, RIDER_GEO_KEY),
    appendPositions(onlineDemoIds, RIDER_GEO_DEMO_KEY),
  ]);

  const feed: OpsFeedItem[] = rawFeed
    .map((item) => {
      try {
        return JSON.parse(item) as OpsFeedItem;
      } catch {
        return null;
      }
    })
    .filter((x): x is OpsFeedItem => x !== null);

  return {
    type: 'snapshot',
    restaurants: restaurantsRes.rows,
    riders: onlineRiders,
    orders: ordersRes.rows,
    feed,
    metrics,
    telemetry_history: [...telemetryHistory],
    timestamp: new Date().toISOString(),
  };
}

type OpsListener = (payload: string) => void;

class OpsStreamBroker {
  private sub: Redis | null = null;
  private listeners = new Set<OpsListener>();

  private ensureClient(): Redis {
    if (!this.sub) {
      this.sub = createPubSubClient();
      this.sub.on('message', (_channel: string, message: string) => {
        for (const fn of this.listeners) {
          try {
            fn(message);
          } catch {
            // ignore closed stream write
          }
        }
      });
    }
    return this.sub;
  }

  async subscribe(listener: OpsListener): Promise<() => Promise<void>> {
    const client = this.ensureClient();
    const first = this.listeners.size === 0;
    this.listeners.add(listener);
    if (first) {
      await client.subscribe(OPS_EVENTS_CHANNEL);
    }

    return async () => {
      this.listeners.delete(listener);
      if (this.listeners.size === 0 && this.sub) {
        await this.sub.unsubscribe(OPS_EVENTS_CHANNEL).catch(() => {});
      }
    };
  }

  async close(): Promise<void> {
    this.listeners.clear();
    if (this.sub) {
      await this.sub.quit().catch(() => {});
      this.sub = null;
    }
  }
}

export const opsStreamBroker = new OpsStreamBroker();
