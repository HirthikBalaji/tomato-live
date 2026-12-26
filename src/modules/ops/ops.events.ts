import { redis } from '../../redis/client';

export const OPS_EVENTS_CHANNEL = 'ops:events';
export const OPS_FEED_KEY = 'ops:feed';
const OPS_FEED_MAX = 50;
const TRACE_ROUNDS_MAX = 25;
const TRACE_TTL_SECONDS = 86400;

export interface DispatchTraceCandidate {
  rider_id: string;
  distance_m: number;
  load: number | null;
  capacity: number | null;
  outcome: 'chosen' | 'skipped';
  reason:
    | 'chosen'
    | 'offline'
    | 'on_break'
    | 'excluded'
    | 'at_capacity'
    | 'not_batch_compatible'
    | 'capacity_race'
    | 'lower_priority';
}

export interface DispatchTraceRound {
  timestamp: string;
  surge: boolean;
  radius_m: number;
  chosen_rider_id: string | null;
  offer_id: string | null;
  candidates: DispatchTraceCandidate[];
}

export function recordDispatchTraceAsync(
  orderId: string,
  round: DispatchTraceRound
): void {
  const key = `dispatch:trace:${orderId}`;
  const cappedRound: DispatchTraceRound = {
    ...round,
    candidates: round.candidates.slice(0, 50),
  };
  redis
    .pipeline()
    .rpush(key, JSON.stringify(cappedRound))
    .ltrim(key, -TRACE_ROUNDS_MAX, -1)
    .expire(key, TRACE_TTL_SECONDS)
    .exec()
    .catch(() => {});
}

export type OpsFeedEventKind = 'offer' | 'accept' | 'expiry';

export interface OpsFeedItem {
  type: 'offer_event';
  kind: OpsFeedEventKind;
  offer_id: string;
  order_id: string;
  rider_id: string;
  timestamp: string;
}

export function publishOpsEventAsync(event: Record<string, unknown>): void {
  const payload = JSON.stringify(event);
  if (event.type === 'offer_event') {
    redis
      .pipeline()
      .lpush(OPS_FEED_KEY, payload)
      .ltrim(OPS_FEED_KEY, 0, OPS_FEED_MAX - 1)
      .expire(OPS_FEED_KEY, 86400)
      .publish(OPS_EVENTS_CHANNEL, payload)
      .exec()
      .catch(() => {});
    return;
  }
  redis.publish(OPS_EVENTS_CHANNEL, payload).catch(() => {});
}
