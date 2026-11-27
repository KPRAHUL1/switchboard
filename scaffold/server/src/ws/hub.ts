import type { IncomingMessage, Server as HttpServer } from 'node:http';
import type { Duplex } from 'node:stream';
import { WebSocket, WebSocketServer } from 'ws';
import { getCollections } from '../db.js';
import { addWorkspaceListener, getBufferedWorkspaceFramesAfter } from '../redis.js';
import { getSessionFromCookieHeader, getWorkspaceRole } from '../services/session.js';

function rejectUpgrade(socket: Duplex, statusCode: number, reason: string): void {
  socket.write(`HTTP/1.1 ${statusCode} ${reason}\r\nConnection: close\r\n\r\n`);
  socket.destroy();
}

async function loadCatchUpFrames(
  workspace: string,
  afterSeq: number
): Promise<Array<{ seq: number; frame: string }>> {
  const bySeq = new Map<number, string>();

  const redisFrames = await getBufferedWorkspaceFramesAfter(workspace, afterSeq);
  for (const frame of redisFrames) {
    try {
      const parsed = JSON.parse(frame) as { seq?: number };
      if (typeof parsed.seq === 'number' && parsed.seq > afterSeq) {
        bySeq.set(parsed.seq, frame);
      }
    } catch {
      // ignore malformed
    }
  }

  // Fallback/backfill from MongoDB if Redis buffer did not cover the full gap.
  const firstRedisSeq = bySeq.size > 0 ? Math.min(...bySeq.keys()) : Infinity;
  if (firstRedisSeq > afterSeq + 1) {
    const { wsEvents } = await getCollections();
    const docs = await wsEvents
      .find({ workspace, seq: { $gt: afterSeq } })
      .sort({ seq: 1 })
      .toArray();
    for (const d of docs) {
      if (!bySeq.has(d.seq)) {
        bySeq.set(d.seq, d.frame);
      }
    }
  }

  return Array.from(bySeq.entries())
    .sort((a, b) => a[0] - b[0])
    .map(([seq, frame]) => ({ seq, frame }));
}

/**
 * Attaches authenticated, tenant-isolated, seq-ordered WebSocket handling at GET /ws.
 */
export function attachWebSocketServer(server: HttpServer): WebSocketServer {
  const wss = new WebSocketServer({ noServer: true });

  server.on('upgrade', (req: IncomingMessage, socket: Duplex, head: Buffer) => {
    void (async () => {
      try {
        const url = new URL(req.url ?? '/', 'http://localhost');
        if (url.pathname !== '/ws') {
          rejectUpgrade(socket, 404, 'Not Found');
          return;
        }

        const user = await getSessionFromCookieHeader(req.headers.cookie);
        if (!user) {
          rejectUpgrade(socket, 401, 'Unauthorized');
          return;
        }

        const workspace = (url.searchParams.get('workspace') ?? '').trim();
        if (!workspace) {
          rejectUpgrade(socket, 400, 'Bad Request');
          return;
        }

        if (!getWorkspaceRole(user, workspace)) {
          rejectUpgrade(socket, 403, 'Forbidden');
          return;
        }

        const afterParam = url.searchParams.get('after');
        let afterSeq: number | null = null;
        if (afterParam !== null && afterParam !== '') {
          if (!/^\d+$/.test(afterParam)) {
            rejectUpgrade(socket, 400, 'Bad Request');
            return;
          }
          afterSeq = Number(afterParam);
        }

        wss.handleUpgrade(req, socket, head, (ws) => {
          void handleConnection(ws, workspace, afterSeq);
        });
      } catch (err) {
        console.error('[ws] upgrade error:', err);
        rejectUpgrade(socket, 500, 'Internal Server Error');
      }
    })();
  });

  return wss;
}

async function handleConnection(ws: WebSocket, workspace: string, afterSeq: number | null): Promise<void> {
  let closed = false;
  let catchingUp = afterSeq !== null;
  let lastSentSeq = afterSeq ?? -1;
  const pendingLive: Array<{ seq: number; frame: string }> = [];

  const unsubscribe = addWorkspaceListener(workspace, (frame, seq) => {
    if (closed) return;
    if (catchingUp) {
      pendingLive.push({ seq, frame });
      return;
    }
    if (seq > lastSentSeq && ws.readyState === WebSocket.OPEN) {
      lastSentSeq = seq;
      ws.send(frame);
    }
  });

  const pingInterval = setInterval(() => {
    if (ws.readyState === WebSocket.OPEN) {
      ws.ping();
    }
  }, 25_000);

  const cleanup = () => {
    closed = true;
    clearInterval(pingInterval);
    unsubscribe();
  };

  ws.on('close', cleanup);
  ws.on('error', cleanup);

  if (afterSeq !== null) {
    try {
      const missed = await loadCatchUpFrames(workspace, afterSeq);
      if (closed || ws.readyState !== WebSocket.OPEN) return;

      for (const item of missed) {
        if (item.seq > lastSentSeq) {
          lastSentSeq = item.seq;
          ws.send(item.frame);
        }
      }

      pendingLive.sort((a, b) => a.seq - b.seq);
      for (const item of pendingLive) {
        if (item.seq > lastSentSeq && ws.readyState === WebSocket.OPEN) {
          lastSentSeq = item.seq;
          ws.send(item.frame);
        }
      }
      pendingLive.length = 0;
      catchingUp = false;
    } catch (err) {
      console.error('[ws] catch-up replay error:', err);
      ws.close(1011, 'catch-up failed');
    }
  }
}
