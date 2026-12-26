import { Queue } from 'bullmq';
import Redis from 'ioredis';
import { createBullConnection } from '../../redis/client';

export const DISPATCH_QUEUE_NAME = 'tomato-dispatch';

export interface DispatchOrderJob {
  orderId: string;
}

export interface ExpireOfferJob {
  offerId: string;
  orderId: string;
}

export interface CapacityFreedJob {
  riderId: string;
}

export interface JitReadyJob {
  orderId: string;
}

let queueInstance: Queue | null = null;
let queueConn: Redis | null = null;

export function getDispatchQueue(): Queue {
  if (!queueInstance) {
    queueConn = createBullConnection();
    queueInstance = new Queue(DISPATCH_QUEUE_NAME, {
      connection: queueConn,
      defaultJobOptions: {
        removeOnComplete: true,
        removeOnFail: true,
      },
    });
  }
  return queueInstance;
}

export async function closeDispatchQueue(): Promise<void> {
  if (queueInstance) {
    await queueInstance.close();
    queueInstance = null;
  }
  if (queueConn) {
    await queueConn.quit().catch(() => {});
    queueConn = null;
  }
}

export async function enqueueOrderDispatch(orderId: string): Promise<void> {
  const queue = getDispatchQueue();
  await queue.add(
    'dispatch-order',
    { orderId } satisfies DispatchOrderJob,
    {
      // At most one queued/active dispatch job per order
      jobId: `dispatch-${orderId}`,
      attempts: 2,
      backoff: { type: 'fixed', delay: 500 },
    }
  );
}

export async function enqueueOfferExpiry(
  offerId: string,
  orderId: string,
  ttlMs: number
): Promise<void> {
  const queue = getDispatchQueue();
  await queue.add(
    'expire-offer',
    { offerId, orderId } satisfies ExpireOfferJob,
    {
      jobId: `expire-${offerId}`,
      delay: ttlMs,
      attempts: 5,
      backoff: { type: 'exponential', delay: 500 },
    }
  );
}

export async function enqueueCapacityFreed(riderId: string): Promise<void> {
  const queue = getDispatchQueue();
  await queue.add(
    'capacity-freed',
    { riderId } satisfies CapacityFreedJob,
    {
      // Deduplicate capacity-freed wakeups globally
      jobId: 'capacity-freed',
      attempts: 2,
    }
  );
}

export async function enqueueJitReady(
  orderId: string,
  delayMs: number
): Promise<void> {
  const queue = getDispatchQueue();
  await queue.add(
    'jit-ready',
    { orderId } satisfies JitReadyJob,
    {
      jobId: `jit-${orderId}`,
      delay: Math.max(0, Math.round(delayMs)),
      attempts: 3,
      backoff: { type: 'fixed', delay: 500 },
    }
  );
}
