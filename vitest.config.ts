import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    fileParallelism: false,
    testTimeout: 30000,
    hookTimeout: 30000,
    env: {
      NODE_ENV: process.env.NODE_ENV ?? 'test',
      DATABASE_URL:
        process.env.DATABASE_URL ??
        'postgres://postgres:postgres@localhost:5432/tomato_live',
      REDIS_URL: process.env.REDIS_URL ?? 'redis://localhost:6379',
      JWT_SECRET: process.env.JWT_SECRET ?? 'test_jwt_secret_123456',
      PAYMENT_WEBHOOK_SECRET:
        process.env.PAYMENT_WEBHOOK_SECRET ?? 'whsec_aiopen_r2_test',
      ENABLE_EVAL_HOOKS: process.env.ENABLE_EVAL_HOOKS ?? 'true',
      RATE_LIMIT_MAX_PER_MIN: process.env.RATE_LIMIT_MAX_PER_MIN ?? '3000',
    },
  },
});
