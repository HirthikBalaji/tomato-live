import { z } from 'zod';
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

export const APPROVED_EXPLANATIONS = [
  'AWAITING_PAYMENT',
  'KITCHEN_PREPARING',
  'KITCHEN_DELAYED',
  'WAITING_FOR_RIDER',
  'SEARCHING_FOR_RIDER',
  'RIDER_HEADING_TO_RESTAURANT',
  'RIDER_HEADING_TO_CUSTOMER',
  'ORDER_COMPLETED',
  'ORDER_CANCELLED',
] as const;

export type ExplanationCode = (typeof APPROVED_EXPLANATIONS)[number];

export const APPROVED_FACTS = [
  'STATUS',
  'ETA',
  'DELAY_REASON',
  'PAYMENT_STATUS',
  'RIDER_ASSIGNED',
  'EVENT_HISTORY',
] as const;

export type SupportFact = (typeof APPROVED_FACTS)[number];

export const SupportChoiceSchema = z.object({
  explanation_code: z.enum(APPROVED_EXPLANATIONS),
  facts: z
    .array(z.enum(APPROVED_FACTS))
    .min(1)
    .max(6)
    .optional()
    .default(['STATUS', 'ETA']),
});

export type SupportChoice = z.infer<typeof SupportChoiceSchema>;

export function getAllowedExplanations(params: {
  status: string;
  paymentStatus: string;
  riderId: string | null;
  delayReason: DelayReason;
}): ExplanationCode[] {
  if (params.status === 'CANCELLED') return ['ORDER_CANCELLED'];
  if (params.status === 'DELIVERED') return ['ORDER_COMPLETED'];
  if (params.paymentStatus !== 'SUCCEEDED') return ['AWAITING_PAYMENT'];

  if (params.status === 'PLACED' || params.status === 'ACCEPTED') {
    return params.delayReason === 'RESTAURANT_SLOW'
      ? ['KITCHEN_DELAYED', 'KITCHEN_PREPARING']
      : ['KITCHEN_PREPARING', 'KITCHEN_DELAYED'];
  }

  if (params.status === 'READY') {
    if (params.riderId) {
      return ['RIDER_HEADING_TO_RESTAURANT'];
    }
    return ['WAITING_FOR_RIDER', 'SEARCHING_FOR_RIDER'];
  }

  if (params.status === 'PICKED_UP') {
    return ['RIDER_HEADING_TO_CUSTOMER'];
  }

  return ['KITCHEN_PREPARING'];
}

export function getDefaultExplanation(params: {
  status: string;
  paymentStatus: string;
  riderId: string | null;
  delayReason: DelayReason;
}): ExplanationCode {
  if (params.status === 'CANCELLED') return 'ORDER_CANCELLED';
  if (params.status === 'DELIVERED') return 'ORDER_COMPLETED';
  if (params.paymentStatus !== 'SUCCEEDED') return 'AWAITING_PAYMENT';
  if (params.status === 'PLACED' || params.status === 'ACCEPTED') {
    return params.delayReason === 'RESTAURANT_SLOW'
      ? 'KITCHEN_DELAYED'
      : 'KITCHEN_PREPARING';
  }
  if (params.status === 'READY') {
    if (params.riderId) return 'RIDER_HEADING_TO_RESTAURANT';
    return params.delayReason === 'NO_RIDER_AVAILABLE'
      ? 'SEARCHING_FOR_RIDER'
      : 'WAITING_FOR_RIDER';
  }
  if (params.status === 'PICKED_UP') return 'RIDER_HEADING_TO_CUSTOMER';
  return 'KITCHEN_PREPARING';
}

function formatEtaText(eta: number | null): string {
  if (eta === null) return 'unavailable';
  if (eta === 0) return '0 minutes';
  return `approximately ${Math.max(1, Math.round(eta / 60))} minute(s) (${eta}s)`;
}

export function renderTemplatedSupportAnswer(params: {
  explanationCode: ExplanationCode;
  facts: SupportFact[];
  status: string;
  paymentStatus: string;
  riderId: string | null;
  eta: number | null;
  delayReason: DelayReason;
  eventCount?: number;
}): string {
  const { status, eta, delayReason } = params;
  const parts: string[] = [];

  switch (params.explanationCode) {
    case 'AWAITING_PAYMENT':
      parts.push(
        `Your order is currently in status ${status} and awaiting payment confirmation. Once payment succeeds, the restaurant can accept it.`
      );
      break;
    case 'KITCHEN_PREPARING':
      parts.push(
        `Your order is currently in status ${status} and the restaurant is preparing it.`
      );
      break;
    case 'KITCHEN_DELAYED':
      parts.push(
        `Your order is currently in status ${status}. Preparation is taking longer than expected (${delayReason}).`
      );
      break;
    case 'WAITING_FOR_RIDER':
      parts.push(
        `Your order is currently ${status} at the restaurant and waiting for a nearby rider to accept the delivery offer.`
      );
      break;
    case 'SEARCHING_FOR_RIDER':
      parts.push(
        `Your order is currently ${status} at the restaurant, and dispatch is actively searching for an available nearby rider (${delayReason}).`
      );
      break;
    case 'RIDER_HEADING_TO_RESTAURANT':
      parts.push(
        `Your order is currently ${status} at the restaurant with a rider assigned for pickup.`
      );
      break;
    case 'RIDER_HEADING_TO_CUSTOMER':
      parts.push(
        `Your order is currently ${status} and your rider is en route to your delivery location (${delayReason}).`
      );
      break;
    case 'ORDER_COMPLETED':
      parts.push(`Your order has been ${status} (${delayReason}).`);
      break;
    case 'ORDER_CANCELLED':
      parts.push(`Your order has been ${status}.`);
      break;
  }

  if (
    status !== 'DELIVERED' &&
    status !== 'CANCELLED' &&
    params.facts.includes('ETA')
  ) {
    parts.push(`Estimated arrival is ${formatEtaText(eta)}.`);
  }

  if (params.facts.includes('DELAY_REASON') && status !== 'DELIVERED' && status !== 'CANCELLED') {
    parts.push(`Delay status: ${delayReason}.`);
  }

  if (params.facts.includes('PAYMENT_STATUS')) {
    parts.push(`Payment status: ${params.paymentStatus}.`);
  }

  if (params.facts.includes('RIDER_ASSIGNED') && status !== 'DELIVERED' && status !== 'CANCELLED') {
    parts.push(params.riderId ? 'A rider is assigned.' : 'No rider is assigned yet.');
  }

  if (params.facts.includes('EVENT_HISTORY') && params.eventCount !== undefined) {
    parts.push(`Recorded order events: ${params.eventCount}.`);
  }

  return parts.join(' ');
}

export function buildTemplatedAnswer(
  status: string,
  eta: number | null,
  delayReason: DelayReason,
  paymentStatus = delayReason === 'PAYMENT_PENDING' ? 'PENDING' : 'SUCCEEDED',
  riderId: string | null = null
): string {
  const explanationCode = getDefaultExplanation({
    status,
    paymentStatus,
    riderId,
    delayReason,
  });
  return renderTemplatedSupportAnswer({
    explanationCode,
    facts: ['STATUS', 'ETA'],
    status,
    paymentStatus,
    riderId,
    eta,
    delayReason,
  });
}

export function parseAndValidateSupportChoice(
  rawContent: string,
  groundTruth: {
    status: string;
    paymentStatus: string;
    riderId: string | null;
    delayReason: DelayReason;
  }
): SupportChoice | null {
  const trimmed = rawContent.trim();
  if (!trimmed) return null;

  // Strip optional markdown code fences around JSON
  const fenceMatch = trimmed.match(/```(?:json)?\s*([\s\S]*?)\s*```/i);
  const candidateJson = fenceMatch ? fenceMatch[1].trim() : trimmed;

  let parsed: unknown;
  try {
    parsed = JSON.parse(candidateJson);
  } catch {
    return null;
  }

  const res = SupportChoiceSchema.safeParse(parsed);
  if (!res.success) return null;

  const allowed = getAllowedExplanations(groundTruth);
  if (!allowed.includes(res.data.explanation_code)) {
    return null;
  }

  return res.data;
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

export interface SupportTraceMeta {
  source: 'llm' | 'fallback';
  explanation_code: ExplanationCode;
  tool_calls: Array<{ name: string; arguments: unknown }>;
  latency_ms: number;
  round_latencies_ms: number[];
}

async function callLlmSupport(params: {
  orderId: string;
  question: string;
  callerId: string;
  callerRole: UserRole;
  groundTruth: {
    status: string;
    paymentStatus: string;
    riderId: string | null;
    eta: number | null;
    delayReason: DelayReason;
  };
}): Promise<{
  choice: SupportChoice | null;
  toolCalls: Array<{ name: string; arguments: unknown }>;
  latencyMs: number;
  roundLatenciesMs: number[];
}> {
  const startMs = Date.now();
  const recordedToolCalls: Array<{ name: string; arguments: unknown }> = [];
  const roundLatenciesMs: number[] = [];
  if (!config.LLM_API_KEY) {
    return {
      choice: null,
      toolCalls: recordedToolCalls,
      latencyMs: Date.now() - startMs,
      roundLatenciesMs,
    };
  }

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
      content: [
        'You are Tomato Live customer support.',
        'Always call get_order_status first (and optionally get_order_events) before answering.',
        'After tool calls, DO NOT write free-form prose.',
        'Respond ONLY with JSON: {"explanation_code":"<CODE>","facts":["<FACT_KEY>",...]}.',
        `Approved explanation_code values: ${APPROVED_EXPLANATIONS.join(', ')}.`,
        `facts must ONLY be an array of exact enum keys from: ${APPROVED_FACTS.join(', ')} (do NOT include values, numbers, or descriptions).`,
        'Example: {"explanation_code":"AWAITING_PAYMENT","facts":["STATUS","ETA","PAYMENT_STATUS"]}.',
      ].join(' '),
    },
    {
      role: 'user',
      content: `Order ID: ${params.orderId}\nCustomer question: ${params.question}`,
    },
  ];

  // Single total deadline across ALL LLM rounds (default 8000ms)
  const controller = new AbortController();
  const overallTimer = setTimeout(() => controller.abort(), config.LLM_TIMEOUT_MS);

  try {
    for (let round = 0; round < 3; round++) {
      if (controller.signal.aborted) {
        return {
          choice: null,
          toolCalls: recordedToolCalls,
          latencyMs: Date.now() - startMs,
          roundLatenciesMs,
        };
      }

      const roundStart = Date.now();
      let data: {
        choices?: Array<{ message?: LlmMessage }>;
      };

      try {
        const bodyPayload: Record<string, unknown> = {
          model: config.LLM_MODEL,
          messages,
          tools,
          tool_choice: 'auto',
          temperature: 0,
          max_tokens: 256,
        };
        if (config.LLM_BASE_URL.includes('nvidia.com')) {
          bodyPayload.chat_template_kwargs = { enable_thinking: false };
        }

        const resp = await fetch(
          `${config.LLM_BASE_URL.replace(/\/$/, '')}/chat/completions`,
          {
            method: 'POST',
            headers: {
              'Content-Type': 'application/json',
              Authorization: `Bearer ${config.LLM_API_KEY}`,
            },
            body: JSON.stringify(bodyPayload),
            signal: controller.signal,
          }
        );
        roundLatenciesMs.push(Date.now() - roundStart);
        if (!resp.ok) {
          return {
            choice: null,
            toolCalls: recordedToolCalls,
            latencyMs: Date.now() - startMs,
            roundLatenciesMs,
          };
        }
        data = (await resp.json()) as { choices?: Array<{ message?: LlmMessage }> };
      } catch {
        roundLatenciesMs.push(Date.now() - roundStart);
        return {
          choice: null,
          toolCalls: recordedToolCalls,
          latencyMs: Date.now() - startMs,
          roundLatenciesMs,
        };
      }

      const msg = data.choices?.[0]?.message;
      if (!msg) {
        return {
          choice: null,
          toolCalls: recordedToolCalls,
          latencyMs: Date.now() - startMs,
          roundLatenciesMs,
        };
      }

      if (msg.tool_calls && msg.tool_calls.length > 0) {
        messages.push({
          role: 'assistant',
          content: msg.content ?? null,
          tool_calls: msg.tool_calls,
        });

        for (const tc of msg.tool_calls) {
          let toolOutput: unknown;
          let parsedArgs: unknown = {};
          try {
            parsedArgs = JSON.parse(tc.function.arguments || '{}');
          } catch {
            parsedArgs = {};
          }
          recordedToolCalls.push({ name: tc.function.name, arguments: parsedArgs });

          try {
            const args = parsedArgs as { order_id?: string };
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
                rider_assigned: loaded.order.rider_id !== null,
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
        const choice = parseAndValidateSupportChoice(msg.content, {
          status: params.groundTruth.status,
          paymentStatus: params.groundTruth.paymentStatus,
          riderId: params.groundTruth.riderId,
          delayReason: params.groundTruth.delayReason,
        });
        return {
          choice,
          toolCalls: recordedToolCalls,
          latencyMs: Date.now() - startMs,
          roundLatenciesMs,
        };
      }
      return {
        choice: null,
        toolCalls: recordedToolCalls,
        latencyMs: Date.now() - startMs,
        roundLatenciesMs,
      };
    }

    return {
      choice: null,
      toolCalls: recordedToolCalls,
      latencyMs: Date.now() - startMs,
      roundLatenciesMs,
    };
  } finally {
    clearTimeout(overallTimer);
  }
}

export async function askSupportWithMeta(params: {
  orderId: string;
  question: string;
  callerId: string;
  callerRole: UserRole;
}): Promise<{
  answer: string;
  status: string;
  eta: number | null;
  delay_reason: DelayReason;
  meta: SupportTraceMeta;
}> {
  const { order, eta, delayReason } = await loadOwnedOrder(
    params.orderId,
    params.callerId,
    params.callerRole
  );

  const { choice, toolCalls, latencyMs, roundLatenciesMs } = await callLlmSupport({
    orderId: order.id,
    question: params.question,
    callerId: params.callerId,
    callerRole: params.callerRole,
    groundTruth: {
      status: order.status,
      paymentStatus: order.payment_status,
      riderId: order.rider_id,
      eta,
      delayReason,
    },
  });

  let eventCount: number | undefined;
  if (choice?.facts.includes('EVENT_HISTORY')) {
    const cntRes = await pool.query<{ cnt: number }>(
      `SELECT count(*)::int AS cnt FROM order_events WHERE order_id = $1`,
      [order.id]
    );
    eventCount = cntRes.rows[0]?.cnt ?? 0;
  }

  const defaultExplanation = getDefaultExplanation({
    status: order.status,
    paymentStatus: order.payment_status,
    riderId: order.rider_id,
    delayReason,
  });

  const explanationCode = choice ? choice.explanation_code : defaultExplanation;
  const facts: SupportFact[] = choice ? choice.facts : ['STATUS', 'ETA'];

  const answer = renderTemplatedSupportAnswer({
    explanationCode,
    facts,
    status: order.status,
    paymentStatus: order.payment_status,
    riderId: order.rider_id,
    eta,
    delayReason,
    eventCount,
  });

  return {
    answer,
    status: order.status,
    eta,
    delay_reason: delayReason,
    meta: {
      source: choice ? 'llm' : 'fallback',
      explanation_code: explanationCode,
      tool_calls: toolCalls,
      latency_ms: latencyMs,
      round_latencies_ms: roundLatenciesMs,
    },
  };
}

export async function askSupport(params: {
  orderId: string;
  question: string;
  callerId: string;
  callerRole: UserRole;
}) {
  const { meta: _meta, ...response } = await askSupportWithMeta(params);
  return response;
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
