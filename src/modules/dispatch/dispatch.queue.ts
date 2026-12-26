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

let queueInstance: Queue | null = null;
let queueConn: Redis | null = null;

export function getDispatchQueue(): Queue {
  if (!queueInstance) {
    queueConn = createBullConnection();
    queueInstance = new Queue(DISPATCH_QUEUE_NAME, {
      connection: queueConn,
      defaultJobOptions: {
        removeOnComplete: true,
        removeOnFail: 200,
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

export async function enqueueOrderDispatch(
  orderId: string,
  delayMs = 0
): Promise<void> {
  const queue = getDispatchQueue();
  await queue.add(
    'dispatch-order',
    { orderId } satisfies DispatchOrderJob,
    {
      delay: delayMs,
      attempts: 3,
      backoff: { type: 'exponential', delay: 500 },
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
      attempts: 2,
    }
  );
}
