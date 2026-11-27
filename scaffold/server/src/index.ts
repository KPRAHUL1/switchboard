import express, { type NextFunction, type Request, type Response } from 'express';
import { createServer } from 'node:http';
import { config } from './config.js';
import { closeDb, getCollections } from './db.js';
import { startOutboundWorker, stopOutboundWorker } from './pigeon/worker.js';
import { closeRedis, ensureWsSubscriber, getRedis } from './redis.js';
import { createApiRouter } from './routes/api.js';
import { createAuthRouter } from './routes/auth.js';
import { createGraderRouter } from './routes/grader.js';
import { createWebhookRouter } from './routes/webhooks.js';
import { attachWebSocketServer } from './ws/hub.js';

const app = express();

app.use((req, res, next) => {
  const origin = req.headers.origin;
  if (origin && origin === config.webOrigin) {
    res.setHeader('access-control-allow-origin', origin);
    res.setHeader('access-control-allow-credentials', 'true');
    res.setHeader('access-control-allow-headers', 'content-type');
    res.setHeader('access-control-allow-methods', 'GET,POST,PUT,PATCH,DELETE,OPTIONS');
    res.setHeader('vary', 'Origin');
  }
  if (req.method === 'OPTIONS') {
    res.status(204).end();
    return;
  }
  next();
});

app.get('/healthz', (_req, res) => {
  res.json({ ok: true });
});

app.use('/auth', createAuthRouter());
app.use('/api', createApiRouter());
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
const wss = attachWebSocketServer(server);

async function start(): Promise<void> {
  await getCollections();
  await getRedis().ping();
  await ensureWsSubscriber();
  startOutboundWorker();

  server.listen(config.port, () => {
    console.log(`server on http://localhost:${config.port}`);
  });
}

async function shutdown(): Promise<void> {
  await stopOutboundWorker();
  wss.close();
  await Promise.allSettled([closeDb(), closeRedis()]);
  server.close(() => process.exit(0));
}

process.on('SIGTERM', () => void shutdown());
process.on('SIGINT', () => void shutdown());

start().catch((err) => {
  console.error('[server] failed to start:', err);
  process.exit(1);
});
