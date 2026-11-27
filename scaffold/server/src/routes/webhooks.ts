import crypto from 'node:crypto';
import express, { type NextFunction, type Request, type Response, Router } from 'express';
import { config, isKnownWorkspace } from '../config.js';
import { type OutboundStatus } from '../db.js';
import {
  hasProcessedWebhookEvent,
  markWebhookEventProcessed,
  recordInboundMessage,
  updateOutboundStatus,
} from '../services/inbox.js';

const REPLAY_WINDOW_SEC = 300;
const VALID_STATUSES = new Set<OutboundStatus>(['queued', 'sent', 'delivered', 'failed']);

function parseSignatureHeader(headerValue: string | undefined): { tStr: string; ts: number; v1Hex: string } | null {
  if (!headerValue) return null;
  let tStr: string | undefined;
  let v1Hex: string | undefined;

  for (const part of headerValue.split(',')) {
    const eqIdx = part.indexOf('=');
    if (eqIdx === -1) continue;
    const key = part.slice(0, eqIdx).trim();
    const val = part.slice(eqIdx + 1).trim();
    if (key === 't') tStr = val;
    else if (key === 'v1') v1Hex = val;
  }

  if (!tStr || !v1Hex) return null;
  if (!/^\d+$/.test(tStr)) return null;
  if (!/^[0-9a-f]{64}$/i.test(v1Hex)) return null;

  const ts = Number(tStr);
  if (!Number.isSafeInteger(ts)) return null;
  return { tStr, ts, v1Hex };
}

function verifyPigeonSignature(rawBody: Buffer, sigHeader: string | undefined): boolean {
  const parsed = parseSignatureHeader(sigHeader);
  if (!parsed) return false;

  const nowSec = Math.floor(Date.now() / 1000);
  if (nowSec - parsed.ts > REPLAY_WINDOW_SEC || parsed.ts - nowSec > REPLAY_WINDOW_SEC) {
    return false;
  }

  const hmac = crypto.createHmac('sha256', config.pigeon.webhookSecret);
  hmac.update(`${parsed.tStr}.`);
  hmac.update(rawBody);
  const expected = hmac.digest();
  const provided = Buffer.from(parsed.v1Hex, 'hex');

  return expected.length === provided.length && crypto.timingSafeEqual(expected, provided);
}

export function createWebhookRouter(): Router {
  const router = Router();

  router.post(
    '/pigeon',
    express.raw({ type: '*/*', limit: '2mb' }),
    async (req: Request, res: Response, next: NextFunction) => {
      try {
        const rawBody = Buffer.isBuffer(req.body) ? req.body : Buffer.alloc(0);
        if (!verifyPigeonSignature(rawBody, req.header('x-pigeon-signature'))) {
          res.status(401).json({ error: 'invalid or stale signature' });
          return;
        }

        let event: Record<string, unknown>;
        try {
          const parsed: unknown = JSON.parse(rawBody.toString('utf8'));
          if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
            res.status(400).json({ error: 'invalid event payload' });
            return;
          }
          event = parsed as Record<string, unknown>;
        } catch {
          res.status(400).json({ error: 'invalid json' });
          return;
        }

        const workspace = typeof event.workspace === 'string' ? event.workspace : '';
        if (!isKnownWorkspace(workspace)) {
          res.status(200).json({ ok: true, ignored: 'unknown_workspace' });
          return;
        }

        const type = typeof event.type === 'string' ? event.type : '';
        if (type !== 'message.inbound' && type !== 'message.status') {
          res.status(200).json({ ok: true, ignored: 'unknown_type' });
          return;
        }

        const eventId =
          typeof event.id === 'string' && event.id.length > 0
            ? event.id
            : req.header('x-pigeon-event-id') || '';

        if (eventId && (await hasProcessedWebhookEvent(eventId))) {
          res.status(200).json({ ok: true, duplicate: true });
          return;
        }

        const data =
          event.data && typeof event.data === 'object' && !Array.isArray(event.data)
            ? (event.data as Record<string, unknown>)
            : null;

        if (!data) {
          res.status(400).json({ error: 'missing event data' });
          return;
        }

        if (type === 'message.inbound') {
          const messageId = typeof data.message_id === 'string' ? data.message_id : '';
          const from = typeof data.from === 'string' ? data.from : '';
          if (!messageId || !from) {
            res.status(400).json({ error: 'missing inbound message_id or from' });
            return;
          }

          const occurredAtMs = typeof event.occurred_at === 'string' ? Date.parse(event.occurred_at) : NaN;
          const occurredAt = Number.isFinite(occurredAtMs) ? new Date(occurredAtMs) : new Date();

          await recordInboundMessage({
            workspace,
            contact: from,
            messageId,
            eventId: eventId || messageId,
            text: typeof data.text === 'string' ? data.text : '',
            occurredAt,
          });
        } else if (type === 'message.status') {
          const status = typeof data.status === 'string' ? (data.status as OutboundStatus) : null;
          if (status && VALID_STATUSES.has(status)) {
            await updateOutboundStatus({
              workspace,
              clientRef: typeof data.client_ref === 'string' ? data.client_ref : undefined,
              messageId: typeof data.message_id === 'string' ? data.message_id : undefined,
              status,
            });
          }
        }

        if (eventId) {
          await markWebhookEventProcessed({ eventId, workspace, type });
        }

        res.status(200).json({ ok: true });
      } catch (err) {
        next(err);
      }
    }
  );

  // Ensure raw body parsing errors never produce a 5xx on the webhook endpoint.
  router.use((err: unknown, _req: Request, res: Response, _next: NextFunction) => {
    console.error('[webhooks/pigeon] error:', err);
    res.status(400).json({ error: 'malformed webhook request' });
  });

  return router;
}
