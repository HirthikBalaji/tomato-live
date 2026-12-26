import dotenv from 'dotenv';
import { z } from 'zod';

dotenv.config();

const envSchema = z.object({
  PORT: z.coerce.number().int().positive().default(3000),
  HOST: z.string().default('0.0.0.0'),
  NODE_ENV: z.enum(['development', 'test', 'production']).default('development'),
  DATABASE_URL: z
    .string()
    .default('postgres://postgres:postgres@localhost:5432/tomato_live'),
  REDIS_URL: z.string().default('redis://localhost:6379'),
  JWT_SECRET: z.string().min(8).default('dev_jwt_secret_change_in_prod'),
  PAYMENT_WEBHOOK_SECRET: z.string().default('whsec_aiopen_r2_test'),
  ENABLE_EVAL_HOOKS: z
    .string()
    .optional()
    .transform((v) => v === 'true'),
  LLM_API_KEY: z.string().optional().default(''),
  NVIDIA_API_KEY: z.string().optional().default(''),
  LLM_MODEL: z
    .string()
    .optional()
    .default('nvidia/nemotron-3.5-super-vl-120b-a12b'),
  LLM_BASE_URL: z
    .string()
    .optional()
    .default('https://integrate.api.nvidia.com/v1'),
  LLM_TIMEOUT_MS: z.coerce.number().int().positive().default(8000),
  ADMIN_EMAIL: z.string().email().optional().or(z.literal('')).default(''),
  ADMIN_PASSWORD: z.string().optional().default(''),
  DISPATCH_RADIUS_METERS: z.coerce.number().positive().default(5000),
  DISPATCH_SURGE_RADIUS_METERS: z.coerce.number().positive().default(10000),
  OFFER_TTL_SECONDS: z.coerce.number().int().positive().default(30),
  OFFER_TTL_MS: z.coerce.number().int().positive().optional(),
  EXCLUSION_COOLDOWN_SECONDS: z.coerce.number().int().positive().default(60),
  RIDER_OFFLINE_SECONDS: z.coerce.number().int().positive().default(60),
  UNPAID_ORDER_TTL_SECONDS: z.coerce.number().int().positive().default(900),
  DISPATCH_USE_ZONE_SHARDING: z
    .string()
    .optional()
    .transform((v) => v === 'true'),
  DEFAULT_RIDER_SPEED_KMH: z.coerce.number().positive().default(20),
  RATE_LIMIT_MAX_PER_MIN: z.coerce.number().int().positive().default(3000),
});

export type Config = z.infer<typeof envSchema>;

export function loadConfig(): Config {
  const parsed = envSchema.parse(process.env);
  if (!parsed.LLM_API_KEY && parsed.NVIDIA_API_KEY) {
    parsed.LLM_API_KEY = parsed.NVIDIA_API_KEY;
  }
  return parsed;
}

export const config = loadConfig();

export function getOfferTtlMs(): number {
  return config.OFFER_TTL_MS ?? config.OFFER_TTL_SECONDS * 1000;
}
