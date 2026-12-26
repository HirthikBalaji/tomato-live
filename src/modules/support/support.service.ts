import { config } from '../../config';
import { pool } from '../../db/pool';
import { AppError } from '../../errors';
import { UserRole } from '../auth/auth.service';
import { OrderRow } from '../orders/orders.service';
import { computeEtaSeconds, getRiderSpeedKmh } from '../tracking/eta.service';
import { getCachedOrderEta, getRiderGeoPosition } from '../tracking/pubsub';

export type DelayReason =
  | 'PAYMENT_PENDING'
  | 'RESTAURANT_SLOW'
  | 'NO_RIDER_AVAILABLE'
  | 'RIDER_EN_ROUTE'
  | 'ON_TIME';

export function computeDelayReason(
  order: {
    status: string;
    payment_status: string;
    rider_id: string | null;
    prep_seconds: number;
    eta_seconds: number | null;
    placed_at: Date;
    accepted_at: Date | null;
    ready_at: Date | null;
    assigned_at: Date | null;
    picked_up_at: Date | null;
    dispatch_attempts?: number;
  },
  nowMs = Date.now()
): DelayReason {
  if (order.status === 'DELIVERED' || order.status === 'CANCELLED') {
    return 'ON_TIME';
  }

  if (order.payment_status !== 'SUCCEEDED') {
    return 'PAYMENT_PENDING';
  }

  if (order.status === 'PLACED') {
    const placedAgeSec = (nowMs - order.placed_at.getTime()) / 1000;
    if (placedAgeSec > 120) {
      return 'RESTAURANT_SLOW';
    }
    return 'ON_TIME';
  }

  if (order.status === 'ACCEPTED') {
    const refMs = (order.accepted_at ?? order.placed_at).getTime();
    const prepElapsedSec = (nowMs - refMs) / 1000;
    const thresholdSec = Math.max(order.prep_seconds, 120);
    if (prepElapsedSec > thresholdSec) {
      return 'RESTAURANT_SLOW';
    }
    return 'ON_TIME';
  }

  if (order.status === 'READY' && !order.rider_id) {
    const readyAgeSec = order.ready_at
      ? (nowMs - order.ready_at.getTime()) / 1000
      : 0;
    if (readyAgeSec > 30 || (order.dispatch_attempts ?? 0) > 1) {
      return 'NO_RIDER_AVAILABLE';
    }
    return 'ON_TIME';
  }

  if (order.status === 'READY' && order.rider_id) {
    const assignedAgeSec = order.assigned_at
      ? (nowMs - order.assigned_at.getTime()) / 1000
      : 0;
    if (assignedAgeSec > 300) {
      return 'RIDER_EN_ROUTE';
    }
    return 'ON_TIME';
  }

  if (order.status === 'PICKED_UP') {
    const pickedAgeSec = order.picked_up_at
      ? (nowMs - order.picked_up_at.getTime()) / 1000
      : 0;
    const expectedTransitSec = Math.max(600, order.eta_seconds ?? 600);
    if (pickedAgeSec > expectedTransitSec) {
      return 'RIDER_EN_ROUTE';
    }
    return 'ON_TIME';
  }

  return 'ON_TIME';
}

interface OrderWithRest extends OrderRow {
  dispatch_attempts: number;
}

async function loadOwnedOrder(
  orderId: string,
  callerId: string,
  callerRole: UserRole
): Promise<{
  order: OrderWithRest;
  eta: number | null;
  delayReason: DelayReason;
}> {
  const res = await pool.query<OrderWithRest>(
    `SELECT o.*, r.lat AS restaurant_lat, r.lng AS restaurant_lng
     FROM orders o
     JOIN restaurants r ON r.id = o.restaurant_id
     WHERE o.id = $1`,
    [orderId]
  );
  const order = res.rows[0];
  if (!order) {
    throw new AppError(404, 'ORDER_NOT_FOUND', 'Order not found');
  }

  if (callerRole === 'customer' && order.customer_id !== callerId) {
    throw new AppError(403, 'FORBIDDEN', 'You do not own this order');
  }
  if (callerRole === 'restaurant' && order.restaurant_id !== callerId) {
    throw new AppError(403, 'FORBIDDEN', 'Order belongs to another restaurant');
  }
  if (callerRole === 'rider' && order.rider_id !== callerId) {
    throw new AppError(403, 'FORBIDDEN', 'Order is not assigned to you');
  }

  const cachedEta = await getCachedOrderEta(order.id);
  let eta = order.eta_seconds;
  if (order.status !== 'DELIVERED' && order.status !== 'CANCELLED') {
    if (cachedEta !== null) {
      eta = cachedEta;
    } else {
      const riderLoc = order.rider_id
        ? await getRiderGeoPosition(order.rider_id, order.is_demo)
        : null;
      const riderSpeed = order.rider_id
        ? await getRiderSpeedKmh(order.rider_id)
        : null;
      eta = computeEtaSeconds({
        status: order.status,
        restaurant: { lat: order.restaurant_lat!, lng: order.restaurant_lng! },
        delivery: { lat: order.delivery_lat, lng: order.delivery_lng },
        riderLocation: riderLoc,
        riderSpeedKmh: riderSpeed,
        prepSeconds: order.prep_seconds,
        acceptedAt: order.accepted_at,
      });
    }
  }

  const delayReason = computeDelayReason({ ...order, eta_seconds: eta });
  return { order, eta, delayReason };
}

async function loadOwnedOrderEvents(
  orderId: string,
  callerId: string,
  callerRole: UserRole
) {
  await loadOwnedOrder(orderId, callerId, callerRole);
  const eventsRes = await pool.query<{
    from_status: string | null;
    to_status: string;
    actor_role: string;
    created_at: Date;
  }>(
    `SELECT from_status, to_status, actor_role, created_at
     FROM order_events
     WHERE order_id = $1
     ORDER BY created_at ASC`,
    [orderId]
  );
  return eventsRes.rows.map((e) => ({
    from_status: e.from_status,
    to_status: e.to_status,
    actor_role: e.actor_role,
    created_at: e.created_at.toISOString(),
  }));
}

export function buildTemplatedAnswer(
  status: string,
  eta: number | null,
  delayReason: DelayReason
): string {
  const etaText =
    eta === null
      ? 'unavailable'
      : eta === 0
      ? '0 minutes'
      : `approximately ${Math.max(1, Math.round(eta / 60))} minute(s) (${eta}s)`;

  switch (delayReason) {
    case 'PAYMENT_PENDING':
      return `Your order is currently in status ${status} and awaiting payment confirmation. Once payment succeeds, the restaurant can accept it.`;
    case 'RESTAURANT_SLOW':
      return `Your order is currently in status ${status}. Preparation is taking longer than expected (${delayReason}). Estimated arrival is ${etaText}.`;
    case 'NO_RIDER_AVAILABLE':
      return `Your order is ${status} at the restaurant, and we are actively searching for an available nearby rider (${delayReason}). Estimated arrival is ${etaText}.`;
    case 'RIDER_EN_ROUTE':
      return `Your order is ${status} and your rider is on the way (${delayReason}). Current ETA is ${etaText}.`;
    case 'ON_TIME':
    default:
      if (status === 'DELIVERED') {
        return `Your order has been DELIVERED (${delayReason}).`;
      }
      if (status === 'CANCELLED') {
        return `Your order has been CANCELLED.`;
      }
      return `Your order is currently ${status} and progressing on schedule (${delayReason}). Current ETA is ${etaText}.`;
  }
}

const STATUS_PHRASES: Record<string, string[]> = {
  PLACED: ['PLACED'],
  ACCEPTED: ['ACCEPTED'],
  READY: ['READY'],
  PICKED_UP: ['PICKED UP'],
  DELIVERED: ['DELIVERED'],
  CANCELLED: ['CANCELLED', 'CANCELED'],
};

const NEGATED_OR_FUTURE_PREFIX =
  /\b(?:NOT|NOT YET|TO BE|WILL BE|CANNOT BE|BEFORE|UNTIL|YET TO BE|WAIT(?:ING)? TO BE|READY TO BE)\s*$/;

const CLAIM_CONTEXT_PREFIX =
  /(?:\b(?:IS|WAS|ARE|WERE|BEEN|BECAME|REMAINS|STATUS|ORDER|FOOD|DELIVERY|IT|CURRENTLY|ALREADY|NOW|STILL|JUST|MARKED)\b[^.!?\n]*$|[:=]\s*$)/;

export function answerContradictsOrder(
  answer: string,
  actualStatus: string,
  actualDelayReason: DelayReason
): boolean {
  const rawUpper = answer.toUpperCase();
  const norm = rawUpper.replace(/[_-]+/g, ' ').replace(/\s+/g, ' ').trim();
  if (!norm) return true;

  for (const [status, phrases] of Object.entries(STATUS_PHRASES)) {
    if (status === actualStatus) continue;

    // Reject explicit enum token of a different status
    if (new RegExp(`\\b${status}\\b`).test(rawUpper)) {
      return true;
    }

    for (const phrase of phrases) {
      const re = new RegExp(`\\b${phrase}\\b`, 'g');
      let match: RegExpExecArray | null;
      while ((match = re.exec(norm)) !== null) {
        const before = norm.slice(Math.max(0, match.index - 45), match.index);
        if (NEGATED_OR_FUTURE_PREFIX.test(before)) {
          continue;
        }
        if (CLAIM_CONTEXT_PREFIX.test(before) || match.index === 0) {
          return true;
        }
      }
    }
  }

  // Fall back to template when unsure (e.g. actual status is not confirmed in answer)
  const expectedPhrases = STATUS_PHRASES[actualStatus] ?? [actualStatus];
  if (!expectedPhrases.some((p) => new RegExp(`\\b${p}\\b`).test(norm))) {
    return true;
  }

  const reasons: DelayReason[] = [
    'PAYMENT_PENDING',
    'RESTAURANT_SLOW',
    'NO_RIDER_AVAILABLE',
    'RIDER_EN_ROUTE',
    'ON_TIME',
  ];
  for (const r of reasons) {
    if (r !== actualDelayReason && rawUpper.includes(r)) {
      return true;
    }
  }

  return false;
}

interface LlmToolCall {
  id: string;
  type: 'function';
  function: { name: string; arguments: string };
}

interface LlmMessage {
  role: 'system' | 'user' | 'assistant' | 'tool';
  content: string | null;
  name?: string;
  tool_calls?: LlmToolCall[];
  tool_call_id?: string;
}

async function callLlmSupport(params: {
  orderId: string;
  question: string;
  callerId: string;
  callerRole: UserRole;
  groundTruth: { status: string; eta: number | null; delayReason: DelayReason };
}): Promise<string | null> {
  if (!config.LLM_API_KEY) return null;

  const tools = [
    {
      type: 'function',
      function: {
        name: 'get_order_status',
        description:
          'Read authoritative status, payment_status, eta_seconds, timestamps, and rule-computed delay_reason for the caller order.',
        parameters: {
          type: 'object',
          properties: {
            order_id: { type: 'string', description: 'UUID of the order' },
          },
          required: ['order_id'],
        },
      },
    },
    {
      type: 'function',
      function: {
        name: 'get_order_events',
        description: 'Read chronological status events for the caller order.',
        parameters: {
          type: 'object',
          properties: {
            order_id: { type: 'string', description: 'UUID of the order' },
          },
          required: ['order_id'],
        },
      },
    },
  ];

  const messages: LlmMessage[] = [
    {
      role: 'system',
      content:
        'You are Tomato Live customer support. Always call get_order_status first before answering. Only state facts present in tool results. Never invent statuses, ETAs, or delay reasons.',
    },
    {
      role: 'user',
      content: `Order ID: ${params.orderId}\nCustomer question: ${params.question}`,
    },
  ];

  for (let round = 0; round < 3; round++) {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 8000);
    let data: {
      choices?: Array<{ message?: LlmMessage }>;
    };

    try {
      const resp = await fetch(
        `${config.LLM_BASE_URL.replace(/\/$/, '')}/chat/completions`,
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Authorization: `Bearer ${config.LLM_API_KEY}`,
          },
          body: JSON.stringify({
            model: config.LLM_MODEL,
            messages,
            tools,
            tool_choice: round === 0 ? 'auto' : 'auto',
            temperature: 0.2,
          }),
          signal: controller.signal,
        }
      );
      if (!resp.ok) return null;
      data = (await resp.json()) as { choices?: Array<{ message?: LlmMessage }> };
    } catch {
      return null;
    } finally {
      clearTimeout(timer);
    }

    const msg = data.choices?.[0]?.message;
    if (!msg) return null;

    if (msg.tool_calls && msg.tool_calls.length > 0) {
      messages.push({
        role: 'assistant',
        content: msg.content ?? null,
        tool_calls: msg.tool_calls,
      });

      for (const tc of msg.tool_calls) {
        let toolOutput: unknown;
        try {
          const args = JSON.parse(tc.function.arguments || '{}') as {
            order_id?: string;
          };
          const targetId = args.order_id || params.orderId;
          if (targetId !== params.orderId) {
            toolOutput = { error: 'Access restricted to the requested order_id' };
          } else if (tc.function.name === 'get_order_status') {
            const loaded = await loadOwnedOrder(
              targetId,
              params.callerId,
              params.callerRole
            );
            toolOutput = {
              order_id: loaded.order.id,
              status: loaded.order.status,
              payment_status: loaded.order.payment_status,
              eta_seconds: loaded.eta,
              delay_reason: loaded.delayReason,
              placed_at: loaded.order.placed_at.toISOString(),
              accepted_at: loaded.order.accepted_at?.toISOString() ?? null,
              ready_at: loaded.order.ready_at?.toISOString() ?? null,
              picked_up_at: loaded.order.picked_up_at?.toISOString() ?? null,
            };
          } else if (tc.function.name === 'get_order_events') {
            toolOutput = await loadOwnedOrderEvents(
              targetId,
              params.callerId,
              params.callerRole
            );
          } else {
            toolOutput = { error: 'Unknown tool' };
          }
        } catch (err) {
          toolOutput = {
            error: err instanceof Error ? err.message : 'Tool execution failed',
          };
        }

        messages.push({
          role: 'tool',
          name: tc.function.name,
          tool_call_id: tc.id,
          content: JSON.stringify(toolOutput),
        });
      }
      continue;
    }

    if (msg.content && msg.content.trim().length > 0) {
      if (
        answerContradictsOrder(
          msg.content,
          params.groundTruth.status,
          params.groundTruth.delayReason
        )
      ) {
        return null;
      }
      return msg.content.trim();
    }
    return null;
  }

  return null;
}

export async function askSupport(params: {
  orderId: string;
  question: string;
  callerId: string;
  callerRole: UserRole;
}) {
  const { order, eta, delayReason } = await loadOwnedOrder(
    params.orderId,
    params.callerId,
    params.callerRole
  );

  const llmAnswer = await callLlmSupport({
    orderId: order.id,
    question: params.question,
    callerId: params.callerId,
    callerRole: params.callerRole,
    groundTruth: {
      status: order.status,
      eta,
      delayReason,
    },
  });

  const answer = llmAnswer ?? buildTemplatedAnswer(order.status, eta, delayReason);

  return {
    answer,
    status: order.status,
    eta,
    delay_reason: delayReason,
  };
}

export async function listDelayedOrders(filterReason?: DelayReason) {
  const res = await pool.query<OrderWithRest>(
    `SELECT o.*, r.lat AS restaurant_lat, r.lng AS restaurant_lng
     FROM orders o
     JOIN restaurants r ON r.id = o.restaurant_id
     WHERE o.status NOT IN ('DELIVERED', 'CANCELLED')
     ORDER BY o.placed_at ASC`
  );

  const summary: Record<Exclude<DelayReason, 'ON_TIME'>, number> = {
    PAYMENT_PENDING: 0,
    RESTAURANT_SLOW: 0,
    NO_RIDER_AVAILABLE: 0,
    RIDER_EN_ROUTE: 0,
  };

  const delayedOrders: Array<{
    order_id: string;
    status: string;
    payment_status: string;
    eta_seconds: number | null;
    delay_reason: DelayReason;
    placed_at: string;
  }> = [];

  for (const order of res.rows) {
    const reason = computeDelayReason(order);
    if (reason === 'ON_TIME') continue;
    summary[reason]++;
    if (!filterReason || filterReason === reason) {
      delayedOrders.push({
        order_id: order.id,
        status: order.status,
        payment_status: order.payment_status,
        eta_seconds: order.eta_seconds,
        delay_reason: reason,
        placed_at: order.placed_at.toISOString(),
      });
    }
  }

  return {
    summary,
    orders: delayedOrders,
  };
}
