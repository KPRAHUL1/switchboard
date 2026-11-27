import express, { type NextFunction, type Request, type Response } from 'express';
import { createServer } from 'node:http';
import { config } from './config.js';
import { closeDb, getCollections } from './db.js';
import { startOutboundWorker, stopOutboundWorker } from './pigeon/worker.js';
import { closeRedis, getRedis } from './redis.js';
import { createGraderRouter } from './routes/grader.js';
import { createWebhookRouter } from './routes/webhooks.js';

const app = express();

app.get('/healthz', (_req, res) => {
  res.json({ ok: true });
});

app.use('/webhooks', createWebhookRouter());
app.use('/__grader', createGraderRouter());

app.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
  if (
    typeof err === 'object' &&
    err !== null &&
    'type' in err &&
    (err as { type?: string }).type === 'entity.parse.failed'
  ) {
    res.status(400).json({ error: 'invalid json' });
    return;
  }
  console.error('[server] unhandled error:', err);
  res.status(500).json({ error: 'internal server error' });
});

const server = createServer(app);

async function start(): Promise<void> {
  await getCollections();
  await getRedis().ping();
  startOutboundWorker();

  server.listen(config.port, () => {
    console.log(`server on http://localhost:${config.port}`);
  });
}

async function shutdown(): Promise<void> {
  await stopOutboundWorker();
  await Promise.allSettled([closeDb(), closeRedis()]);
  server.close(() => process.exit(0));
}

process.on('SIGTERM', () => void shutdown());
process.on('SIGINT', () => void shutdown());

start().catch((err) => {
  console.error('[server] failed to start:', err);
  process.exit(1);
});
