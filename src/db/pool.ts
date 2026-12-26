import { Pool, PoolClient } from 'pg';
import { config } from '../config';

export const pool = new Pool({
  connectionString: config.DATABASE_URL,
  max: 30,
  idleTimeoutMillis: 30000,
  connectionTimeoutMillis: 5000,
});

export async function withTx<T>(
  fn: (client: PoolClient) => Promise<T>,
  isolationLevel?: 'READ COMMITTED' | 'SERIALIZABLE'
): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query(
      isolationLevel ? `BEGIN ISOLATION LEVEL ${isolationLevel}` : 'BEGIN'
    );
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch {
      // ignore rollback errors
    }
    throw err;
  } finally {
    client.release();
  }
}

function isRetryablePgError(err: unknown): boolean {
  if (!err || typeof err !== 'object') return false;
  const code = (err as { code?: string }).code;
  // 40001 = serialization_failure, 40P01 = deadlock_detected
  return code === '40001' || code === '40P01';
}

let txRetryCount = 0;

export function getTxRetryCount(): number {
  return txRetryCount;
}

export async function withTxRetry<T>(
  fn: (client: PoolClient) => Promise<T>,
  options: { maxAttempts?: number; isolationLevel?: 'READ COMMITTED' | 'SERIALIZABLE' } = {}
): Promise<T> {
  const maxAttempts = options.maxAttempts ?? 5;
  let lastErr: unknown;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      return await withTx(fn, options.isolationLevel);
    } catch (err) {
      lastErr = err;
      if (!isRetryablePgError(err) || attempt === maxAttempts) {
        throw err;
      }
      txRetryCount++;
      const jitterMs = Math.floor(Math.random() * 25 * attempt) + 5;
      await new Promise((r) => setTimeout(r, jitterMs));
    }
  }
  throw lastErr;
}
