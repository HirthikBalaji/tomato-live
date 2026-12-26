import { redis } from '../../redis/client';
import { LatLng } from './eta.service';

export const RIDER_GEO_KEY = 'riders:geo';
export const RIDER_LAST_SEEN_KEY = 'riders:last_seen';
export const RIDER_GEO_DEMO_KEY = 'riders:geo:demo';
export const RIDER_LAST_SEEN_DEMO_KEY = 'riders:last_seen:demo';
export const GEO_CELL_DEGREES = 0.05;

export function getRiderGeoKey(isDemo = false): string {
  return isDemo ? RIDER_GEO_DEMO_KEY : RIDER_GEO_KEY;
}

export function getRiderLastSeenKey(isDemo = false): string {
  return isDemo ? RIDER_LAST_SEEN_DEMO_KEY : RIDER_LAST_SEEN_KEY;
}

export function getGeoCellCoords(lat: number, lng: number): { cx: number; cy: number; cellId: string } {
  const cx = Math.floor(lat / GEO_CELL_DEGREES);
  const cy = Math.floor(lng / GEO_CELL_DEGREES);
  return { cx, cy, cellId: `${cx}:${cy}` };
}

export function getRiderZoneGeoKey(cellId: string, isDemo = false): string {
  return `${getRiderGeoKey(isDemo)}:zone:${cellId}`;
}

export function getRiderZoneMapKey(isDemo = false): string {
  return isDemo ? 'riders:zone_map:demo' : 'riders:zone_map';
}

export function getRiderActiveZonesSetKey(isDemo = false): string {
  return isDemo ? 'riders:active_zones:demo' : 'riders:active_zones';
}

export function getNeighborGeoZoneKeys(
  lat: number,
  lng: number,
  radiusMeters: number,
  isDemo = false
): string[] {
  const { cx, cy } = getGeoCellCoords(lat, lng);
  const span = Math.min(2, Math.max(1, Math.ceil(radiusMeters / 4500)));
  const keys: string[] = [];
  for (let dx = -span; dx <= span; dx++) {
    for (let dy = -span; dy <= span; dy++) {
      keys.push(getRiderZoneGeoKey(`${cx + dx}:${cy + dy}`, isDemo));
    }
  }
  return keys;
}

export function orderTrackChannel(orderId: string): string {
  return `order:track:${orderId}`;
}

export function orderEtaKey(orderId: string): string {
  return `order:eta:${orderId}`;
}

export function riderOrdersKey(riderId: string): string {
  return `rider:orders:${riderId}`;
}

export function orderTrackMetaKey(orderId: string): string {
  return `order:trackmeta:${orderId}`;
}

export interface TrackingEvent {
  type: 'snapshot' | 'status' | 'location' | 'heartbeat';
  order_id: string;
  status?: string;
  eta_seconds?: number | null;
  rider_id?: string | null;
  location?: LatLng | null;
  timestamp: string;
}

export async function publishTrackingEvent(event: TrackingEvent): Promise<void> {
  if (event.eta_seconds !== undefined) {
    if (event.eta_seconds === null) {
      await redis.del(orderEtaKey(event.order_id));
    } else {
      await redis.set(orderEtaKey(event.order_id), String(event.eta_seconds), 'EX', 86400);
    }
  }
  await redis.publish(orderTrackChannel(event.order_id), JSON.stringify(event));
}

export interface OrderTrackMeta {
  order_id: string;
  status: string;
  restaurant_lat: number;
  restaurant_lng: number;
  delivery_lat: number;
  delivery_lng: number;
  prep_seconds: number;
  accepted_at: string;
}

export async function setRiderOrderTracking(
  riderId: string,
  meta: OrderTrackMeta
): Promise<void> {
  const pipeline = redis.pipeline();
  pipeline.sadd(riderOrdersKey(riderId), meta.order_id);
  pipeline.expire(riderOrdersKey(riderId), 86400);
  pipeline.hset(orderTrackMetaKey(meta.order_id), {
    order_id: meta.order_id,
    status: meta.status,
    restaurant_lat: String(meta.restaurant_lat),
    restaurant_lng: String(meta.restaurant_lng),
    delivery_lat: String(meta.delivery_lat),
    delivery_lng: String(meta.delivery_lng),
    prep_seconds: String(meta.prep_seconds),
    accepted_at: meta.accepted_at,
  });
  pipeline.expire(orderTrackMetaKey(meta.order_id), 86400);
  await pipeline.exec();
}

export async function clearRiderOrderTracking(
  riderId: string | null | undefined,
  orderId: string
): Promise<void> {
  const pipeline = redis.pipeline();
  if (riderId) {
    pipeline.srem(riderOrdersKey(riderId), orderId);
  }
  pipeline.del(orderTrackMetaKey(orderId));
  await pipeline.exec();
}

export async function getCachedOrderEta(orderId: string): Promise<number | null> {
  const val = await redis.get(orderEtaKey(orderId));
  if (val === null) return null;
  const num = Number(val);
  return Number.isFinite(num) ? num : null;
}

export async function getRiderGeoPosition(
  riderId: string,
  isDemo = false
): Promise<LatLng | null> {
  const pos = await redis.geopos(getRiderGeoKey(isDemo), riderId);
  if (!pos || !pos[0] || pos[0][0] === null || pos[0][1] === null) {
    return null;
  }
  return {
    lng: Number(pos[0][0]),
    lat: Number(pos[0][1]),
  };
}
