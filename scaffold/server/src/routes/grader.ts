import express, { type NextFunction, type Request, type Response, Router } from 'express';
import { config, isKnownWorkspace } from '../config.js';
import { wakeOutboundWorker } from '../pigeon/worker.js';
import { buildSnapshot, claimConversation, enqueueReply, resetAllAppData } from '../services/inbox.js';

function requireGraderToken(req: Request, res: Response, next: NextFunction): void {
  const expected = process.env.GRADER_TOKEN ?? config.graderToken;
  const provided = req.header('x-grader-token');
  if (!expected || typeof provided !== 'string' || provided !== expected) {
    res.status(401).json({ error: 'unauthorized' });
    return;
  }
  next();
}

function nonEmptyString(val: unknown): string | null {
  return typeof val === 'string' && val.trim().length > 0 ? val : null;
}

export function createGraderRouter(): Router {
  const router = Router();

  router.use(requireGraderToken);
  router.use(express.json({ limit: '1mb' }));

  router.post('/reset', async (_req: Request, res: Response, next: NextFunction) => {
    try {
      await resetAllAppData();
      res.status(200).json({ ok: true });
    } catch (err) {
      next(err);
    }
  });

  router.get('/snapshot', async (_req: Request, res: Response, next: NextFunction) => {
    try {
      const snapshot = await buildSnapshot();
      res.status(200).json(snapshot);
    } catch (err) {
      next(err);
    }
  });

  router.post('/claim', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const body = (req.body ?? {}) as Record<string, unknown>;
      const workspace = nonEmptyString(body.workspace);
      const contact = nonEmptyString(body.contact);
      const agent = nonEmptyString(body.agent);

      if (!workspace || !contact || !agent) {
        res.status(400).json({ error: 'workspace, contact, and agent are required' });
        return;
      }
      if (!isKnownWorkspace(workspace)) {
        res.status(400).json({ error: 'unknown workspace' });
        return;
      }

      const result = await claimConversation({ workspace, contact, agent });
      if (result.outcome === 'conflict') {
        res.status(409).json({ error: 'already claimed', assignee: result.assignee });
        return;
      }

      res.status(200).json({ ok: true, workspace, contact, assignee: result.assignee });
    } catch (err) {
      next(err);
    }
  });

  router.post('/reply', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const body = (req.body ?? {}) as Record<string, unknown>;
      const workspace = nonEmptyString(body.workspace);
      const contact = nonEmptyString(body.contact);
      const text = typeof body.text === 'string' && body.text.length > 0 ? body.text : null;
      const clientRef = nonEmptyString(body.client_ref);

      if (!workspace || !contact || !text || !clientRef) {
        res.status(400).json({ error: 'workspace, contact, text, and client_ref are required' });
        return;
      }
      if (!isKnownWorkspace(workspace)) {
        res.status(400).json({ error: 'unknown workspace' });
        return;
      }

      await enqueueReply({ workspace, contact, text, clientRef });
      wakeOutboundWorker();
      res.status(202).json({ ok: true, client_ref: clientRef, status: 'queued' });
    } catch (err) {
      next(err);
    }
  });

  return router;
}
