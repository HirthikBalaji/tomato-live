import { config } from '../../config';
import { redis } from '../../redis/client';

export interface LatLng {
  lat: number;
  lng: number;
}

const EARTH_RADIUS_M = 6371000;
const ROAD_FACTOR = 1.3;

export function haversineMeters(a: LatLng, b: LatLng): number {
  const toRad = (deg: number) => (deg * Math.PI) / 180;
  const dLat = toRad(b.lat - a.lat);
  const dLng = toRad(b.lng - a.lng);
  const lat1 = toRad(a.lat);
  const lat2 = toRad(b.lat);

  const sinDLat = Math.sin(dLat / 2);
  const sinDLng = Math.sin(dLng / 2);
  const h =
    sinDLat * sinDLat + Math.cos(lat1) * Math.cos(lat2) * sinDLng * sinDLng;
  const c = 2 * Math.atan2(Math.sqrt(h), Math.sqrt(1 - h));
  return EARTH_RADIUS_M * c;
}

export function roadDistanceMeters(a: LatLng, b: LatLng): number {
  return haversineMeters(a, b) * ROAD_FACTOR;
}

export interface EtaInput {
  status: string;
  restaurant: LatLng;
  delivery: LatLng;
  riderLocation?: LatLng | null;
  riderSpeedKmh?: number | null;
  prepSeconds: number;
  acceptedAt?: Date | string | null;
}

export function computeEtaSeconds(input: EtaInput, nowMs = Date.now()): number | null {
  if (input.status === 'CANCELLED') return null;
  if (input.status === 'DELIVERED') return 0;

  const speedKmh =
    input.riderSpeedKmh && input.riderSpeedKmh > 0
      ? input.riderSpeedKmh
      : config.DEFAULT_RIDER_SPEED_KMH;
  const speedMps = (speedKmh * 1000) / 3600;

  if (input.status === 'PICKED_UP') {
    const origin = input.riderLocation ?? input.restaurant;
    return Math.max(1, Math.round(roadDistanceMeters(origin, input.delivery) / speedMps));
  }

  let remainingPrepSec = 0;
  if (input.status === 'PLACED') {
    remainingPrepSec = input.prepSeconds;
  } else if (input.status === 'ACCEPTED') {
    if (input.acceptedAt) {
      const acceptedMs =
        typeof input.acceptedAt === 'string'
          ? new Date(input.acceptedAt).getTime()
          : input.acceptedAt.getTime();
      const elapsedSec = Math.max(0, (nowMs - acceptedMs) / 1000);
      remainingPrepSec = Math.max(0, input.prepSeconds - elapsedSec);
    } else {
      remainingPrepSec = input.prepSeconds;
    }
  }

  const restToCustomerSec =
    roadDistanceMeters(input.restaurant, input.delivery) / speedMps;

  if (input.riderLocation) {
    const riderToRestSec =
      roadDistanceMeters(input.riderLocation, input.restaurant) / speedMps;
    return Math.max(
      1,
      Math.round(Math.max(riderToRestSec, remainingPrepSec) + restToCustomerSec)
    );
  }

  return Math.max(1, Math.round(remainingPrepSec + restToCustomerSec));
}

export interface RiderSpeedState {
  lat: number;
  lng: number;
  ts: number;
  speedKmh: number;
}

export async function updateRiderSpeedAndGet(
  riderId: string,
  lat: number,
  lng: number,
  nowMs: number
): Promise<number> {
  const key = `rider:speed:${riderId}`;
  const prev = await redis.hgetall(key);
  let smoothed = config.DEFAULT_RIDER_SPEED_KMH;

  if (prev && prev.lat && prev.lng && prev.ts && prev.speedKmh) {
    const prevLat = Number(prev.lat);
    const prevLng = Number(prev.lng);
    const prevTs = Number(prev.ts);
    const prevSpeed = Number(prev.speedKmh);
    const dtSec = (nowMs - prevTs) / 1000;
    smoothed = Number.isFinite(prevSpeed) && prevSpeed > 0 ? prevSpeed : smoothed;

    if (dtSec >= 1) {
      const distMeters = roadDistanceMeters({ lat: prevLat, lng: prevLng }, { lat, lng });
      if (distMeters >= 5) {
        const instKmh = (distMeters / 1000) / (dtSec / 3600);
        const clamped = Math.min(80, Math.max(4, instKmh));
        smoothed = 0.3 * clamped + 0.7 * smoothed;
      }
    }
  }

  await redis.hset(key, {
    lat: String(lat),
    lng: String(lng),
    ts: String(nowMs),
    speedKmh: smoothed.toFixed(2),
  });
  await redis.expire(key, 3600);

  return smoothed;
}

export async function getRiderSpeedKmh(riderId: string): Promise<number> {
  const val = await redis.hget(`rider:speed:${riderId}`, 'speedKmh');
  const num = val ? Number(val) : NaN;
  return Number.isFinite(num) && num > 0 ? num : config.DEFAULT_RIDER_SPEED_KMH;
}
