import { config } from './config';
import { runMigrations } from './db/migrate';
import { pool } from './db/pool';
import { buildApp } from './app';
import { seedAdminFromEnv } from './modules/auth/auth.service';
import { closeDispatchQueue } from './modules/dispatch/dispatch.queue';
import { startDispatchWorker } from './modules/dispatch/dispatch.worker';
import { trackingBroker } from './modules/tracking/tracking.routes';
import { redis } from './redis/client';

async function main() {
  await runMigrations();
  await seedAdminFromEnv();

  const app = await buildApp();
  const dispatchRuntime = startDispatchWorker();

  const shutdown = async (signal: string) => {
    app.log.info({ signal }, 'Shutting down gracefully');
    await dispatchRuntime.stop();
    await closeDispatchQueue();
    await trackingBroker.close();
    await app.close();
    await redis.quit().catch(() => {});
    await pool.end();
    process.exit(0);
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));

  await app.listen({ port: config.PORT, host: config.HOST });
}

main().catch((err) => {
  console.error('Fatal startup error:', err);
  process.exit(1);
});
