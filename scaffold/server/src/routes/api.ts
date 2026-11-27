import crypto from 'node:crypto';
import express, { type NextFunction, type Request, type Response, Router } from 'express';
import { isKnownWorkspace } from '../config.js';
import { wakeOutboundWorker } from '../pigeon/worker.js';
import {
  claimConversation,
  enqueueReply,
  getConversationMessages,
  listConversations,
  setConversationStatus,
} from '../services/inbox.js';
import { getWorkspaceRole, requireSession } from '../services/session.js';

function getRequestedWorkspace(req: Request): string {
  const fromQuery = typeof req.query.workspace === 'string' ? req.query.workspace.trim() : '';
  if (fromQuery) return fromQuery;
  const body = req.body as Record<string, unknown> | undefined;
  return typeof body?.workspace === 'string' ? body.workspace.trim() : '';
}

function authorizeWorkspace(req: Request, res: Response): string | null {
  const user = req.user;
  if (!user) {
    res.status(401).json({ error: 'unauthorized' });
    return null;
  }
  const workspace = getRequestedWorkspace(req);
  if (!workspace) {
    res.status(400).json({ error: 'workspace is required' });
    return null;
  }
  if (!getWorkspaceRole(user, workspace)) {
    res.status(403).json({ error: 'forbidden' });
    return null;
  }
  return workspace;
}

export function createApiRouter(): Router {
  const router = Router();

  router.use(requireSession);
  router.use(express.json({ limit: '1mb' }));

  router.get('/me', (req: Request, res: Response) => {
    const user = req.user!;
    res.status(200).json({
      sub: user.sub,
      ...(user.name ? { name: user.name } : {}),
      ...(user.email ? { email: user.email } : {}),
      workspaces: user.workspaces,
    });
  });

  router.get('/conversations', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const workspace = authorizeWorkspace(req, res);
      if (!workspace) return;

      const limit = req.query.limit ? Number(req.query.limit) : undefined;
      const offset = req.query.offset ? Number(req.query.offset) : undefined;
      const page = await listConversations({
        workspace,
        limit: Number.isFinite(limit) ? limit : undefined,
        offset: Number.isFinite(offset) ? offset : undefined,
      });

      res.status(200).json({ workspace, ...page });
    } catch (err) {
      next(err);
    }
  });

  router.get('/conversations/:contact/messages', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const workspace = authorizeWorkspace(req, res);
      if (!workspace) return;

      const contact = decodeURIComponent(req.params.contact);
      if (!contact) {
        res.status(400).json({ error: 'contact is required' });
        return;
      }

      const result = await getConversationMessages({ workspace, contact });
      res.status(200).json(result);
    } catch (err) {
      next(err);
    }
  });

  router.post('/conversations/:contact/claim', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const workspace = authorizeWorkspace(req, res);
      if (!workspace) return;

      const contact = decodeURIComponent(req.params.contact);
      if (!contact) {
        res.status(400).json({ error: 'contact is required' });
        return;
      }

      const result = await claimConversation({
        workspace,
        contact,
        agent: req.user!.sub,
      });

      if (result.outcome === 'conflict') {
        res.status(409).json({ error: 'already claimed', assignee: result.assignee });
        return;
      }
      res.status(200).json({ ok: true, workspace, contact, assignee: result.assignee });
    } catch (err) {
      next(err);
    }
  });

  router.post('/conversations/:contact/reply', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const workspace = authorizeWorkspace(req, res);
      if (!workspace) return;

      if (!isKnownWorkspace(workspace)) {
        res.status(400).json({ error: 'unknown workspace' });
        return;
      }

      const contact = decodeURIComponent(req.params.contact);
      const body = (req.body ?? {}) as Record<string, unknown>;
      const text = typeof body.text === 'string' && body.text.length > 0 ? body.text : null;
      const clientRef =
        typeof body.client_ref === 'string' && body.client_ref.trim().length > 0
          ? body.client_ref.trim()
          : `ref_${crypto.randomUUID()}`;

      if (!contact || !text) {
        res.status(400).json({ error: 'contact and text are required' });
        return;
      }

      await enqueueReply({ workspace, contact, text, clientRef });
      wakeOutboundWorker();
      res.status(202).json({
        ok: true,
        client_ref: clientRef,
        status: 'queued',
        text,
        timestamp: new Date().toISOString(),
      });
    } catch (err) {
      next(err);
    }
  });

  router.post('/conversations/:contact/status', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const workspace = authorizeWorkspace(req, res);
      if (!workspace) return;

      const contact = decodeURIComponent(req.params.contact);
      const body = (req.body ?? {}) as Record<string, unknown>;
      const status = body.status === 'open' || body.status === 'closed' ? body.status : null;
      if (!contact || !status) {
        res.status(400).json({ error: 'valid contact and status (open|closed) required' });
        return;
      }

      const updated = await setConversationStatus({ workspace, contact, status });
      if (!updated) {
        res.status(404).json({ error: 'conversation not found' });
        return;
      }
      res.status(200).json({ ok: true, workspace, contact, status });
    } catch (err) {
      next(err);
    }
  });

  return router;
}
