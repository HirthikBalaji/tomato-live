import { config } from '../../config';
import { listDelayedOrders } from '../support/support.service';
import { getAdminMetrics, getOrderDispatchTrace } from './ops.service';

export interface OpsCopilotResponse {
  answer: string;
  source: 'llm' | 'template';
  latency_ms: number;
  referenced_order_ids: string[];
  metrics_snapshot: Awaited<ReturnType<typeof getAdminMetrics>>;
  delayed_summary: {
    total_delayed: number;
    by_reason: Record<string, number>;
  };
}

function buildTemplateOpsAnswer(
  question: string,
  metrics: Awaited<ReturnType<typeof getAdminMetrics>>,
  delayed: Awaited<ReturnType<typeof listDelayedOrders>>,
  trace: Awaited<ReturnType<typeof getOrderDispatchTrace>> | null
): string {
  const parts: string[] = [];
  if (trace) {
    const roundCount = trace.rounds.length;
    const lastRound = trace.rounds[roundCount - 1];
    if (lastRound) {
      const reasons = new Map<string, number>();
      for (const c of lastRound.candidates) {
        if (c.outcome === 'skipped') {
          reasons.set(c.reason, (reasons.get(c.reason) ?? 0) + 1);
        }
      }
      const skipDesc =
        Array.from(reasons.entries())
          .map(([k, v]) => `${v} ${k}`)
          .join(', ') || 'none';
      parts.push(
        `Order ${trace.order_id.slice(0, 8)} (${trace.status}) had ${roundCount} dispatch round(s); latest round searched ${lastRound.radius_m}m${lastRound.surge ? ' [SURGE]' : ''}, chose ${lastRound.chosen_rider_id ? lastRound.chosen_rider_id.slice(0, 8) : 'no rider'} (skipped: ${skipDesc}).`
      );
    } else {
      parts.push(
        `Order ${trace.order_id.slice(0, 8)} (${trace.status}) has 0 recorded dispatch rounds.`
      );
    }
  }

  const byReason = Object.entries(delayed.summary)
    .map(([k, v]) => `${k}: ${v}`)
    .join(', ');

  parts.push(
    `Fleet snapshot: ${metrics.online_riders} online riders, queue depth ${metrics.queue_depth.total} (waiting=${metrics.queue_depth.waiting}, delayed=${metrics.queue_depth.delayed}), offer p50=${metrics.time_to_offer.p50_ms}ms / p95=${metrics.time_to_offer.p95_ms}ms, double_assignments=${metrics.double_assignments}, capacity_violations=${metrics.capacity_violations}.`
  );

  if (delayed.orders.length > 0) {
    parts.push(`Delayed orders (${delayed.orders.length}): ${byReason}.`);
  } else {
    parts.push('No delayed orders currently flagged.');
  }

  if (!question.trim()) {
    return parts.join(' ');
  }
  return parts.join(' ');
}

export async function askOpsCopilot(params: {
  question: string;
  orderId?: string;
}): Promise<OpsCopilotResponse> {
  const start = Date.now();
  const [metrics, delayed, trace] = await Promise.all([
    getAdminMetrics(),
    listDelayedOrders(),
    params.orderId
      ? getOrderDispatchTrace(params.orderId).catch(() => null)
      : Promise.resolve(null),
  ]);

  const delayedSummary = {
    total_delayed: delayed.orders.length,
    by_reason: delayed.summary,
  };

  const referencedOrderIds = Array.from(
    new Set([
      ...(trace ? [trace.order_id] : []),
      ...delayed.orders.slice(0, 5).map((o) => o.order_id),
    ])
  );

  const templateAnswer = buildTemplateOpsAnswer(
    params.question,
    metrics,
    delayed,
    trace
  );

  if (!config.LLM_API_KEY) {
    return {
      answer: templateAnswer,
      source: 'template',
      latency_ms: Date.now() - start,
      referenced_order_ids: referencedOrderIds,
      metrics_snapshot: metrics,
      delayed_summary: delayedSummary,
    };
  }

  const deadline = start + config.LLM_TIMEOUT_MS;
  const tools = [
    {
      type: 'function',
      function: {
        name: 'get_admin_metrics',
        description: 'Get live fleet metrics, queue depth, time-to-offer p50/p95, and SQL invariant counts',
        parameters: { type: 'object', properties: {}, required: [] },
      },
    },
    {
      type: 'function',
      function: {
        name: 'get_delayed_orders',
        description: 'List active delayed orders grouped by delay reason',
        parameters: { type: 'object', properties: {}, required: [] },
      },
    },
    {
      type: 'function',
      function: {
        name: 'get_order_dispatch_trace',
        description: 'Inspect dispatch rounds and candidate skip/chosen reasons for a specific order UUID',
        parameters: {
          type: 'object',
          properties: { order_id: { type: 'string' } },
          required: ['order_id'],
        },
      },
    },
  ];

  const messages: Array<Record<string, unknown>> = [
    {
      role: 'system',
      content:
        'You are the Tomato Live Ops Copilot for dispatch engineers. Always call tools for live state before answering concisely (under 90 words). Never invent order IDs, counts, or metrics not returned by tools.',
    },
    {
      role: 'user',
      content: params.orderId
        ? `Order ID: ${params.orderId}. Question: ${params.question}`
        : params.question,
    },
  ];

  try {
    for (let round = 0; round < 3; round++) {
      const remaining = deadline - Date.now();
      if (remaining <= 200) break;

      const resp = await fetch(`${config.LLM_BASE_URL}/chat/completions`, {
        method: 'POST',
        headers: {
          'Content-Type': 'application/json',
          Authorization: `Bearer ${config.LLM_API_KEY}`,
        },
        body: JSON.stringify({
          model: config.LLM_MODEL,
          messages,
          tools,
          temperature: 0.1,
          max_tokens: 220,
        }),
        signal: AbortSignal.timeout(remaining),
      });

      if (!resp.ok) break;
      const json = (await resp.json()) as {
        choices?: Array<{
          message?: {
            content?: string | null;
            tool_calls?: Array<{
              id: string;
              function?: { name: string; arguments?: string };
            }>;
          };
        }>;
      };
      const msg = json.choices?.[0]?.message;
      if (!msg) break;

      if (msg.tool_calls && msg.tool_calls.length > 0) {
        messages.push({
          role: 'assistant',
          content: msg.content ?? '',
          tool_calls: msg.tool_calls,
        });
        for (const tc of msg.tool_calls) {
          const fn = tc.function?.name;
          let toolResult: unknown = { error: 'unknown tool' };
          if (fn === 'get_admin_metrics') {
            toolResult = metrics;
          } else if (fn === 'get_delayed_orders') {
            toolResult = {
              total: delayed.orders.length,
              by_reason: delayed.summary,
              sample: delayed.orders.slice(0, 5),
            };
          } else if (fn === 'get_order_dispatch_trace') {
            let oid = params.orderId;
            try {
              const parsedArgs = JSON.parse(tc.function?.arguments ?? '{}') as {
                order_id?: string;
              };
              if (parsedArgs.order_id) oid = parsedArgs.order_id;
            } catch {
              // ignore malformed args
            }
            toolResult = oid
              ? await getOrderDispatchTrace(oid).catch(() => ({ error: 'not found' }))
              : { error: 'order_id required' };
          }
          messages.push({
            role: 'tool',
            tool_call_id: tc.id,
            content: JSON.stringify(toolResult),
          });
        }
        continue;
      }

      const content = (msg.content ?? '').trim();
      if (content.length > 0) {
        return {
          answer: content,
          source: 'llm',
          latency_ms: Date.now() - start,
          referenced_order_ids: referencedOrderIds,
          metrics_snapshot: metrics,
          delayed_summary: delayedSummary,
        };
      }
      break;
    }
  } catch {
    // Fall back to deterministic template answer
  }

  return {
    answer: templateAnswer,
    source: 'template',
    latency_ms: Date.now() - start,
    referenced_order_ids: referencedOrderIds,
    metrics_snapshot: metrics,
    delayed_summary: delayedSummary,
  };
}
