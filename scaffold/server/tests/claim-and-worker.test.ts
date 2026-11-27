import assert from 'node:assert/strict';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { after, before, beforeEach, describe, it } from 'node:test';
import { config } from '../src/config.js';
import { closeDb, getCollections } from '../src/db.js';
import { startOutboundWorker, stopOutboundWorker, wakeOutboundWorker } from '../src/pigeon/worker.js';
import { closeRedis, getRedis } from '../src/redis.js';
import { buildSnapshot, claimConversation, enqueueReply, resetAllAppData } from '../src/services/inbox.js';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

describe('Atomic conversation claims & outbound Pigeon worker resilience', () => {
  let mockPigeon: Server;
  let originalPigeonUrl: string;
  let requests: Array<{ at: number; key: string | undefined; clientRef: string; outcome: string }> = [];
  let coolOffUntil = 0;
  let sentDuringCoolOff = 0;
  let mode: 'normal' | 'force_429_once' | 'outage_3' = 'normal';
  let failureCounter = 0;
  const acceptedKeys = new Map<string, { id: string; status: string }>();

  before(async () => {
    await getCollections();
    await getRedis().ping();
    originalPigeonUrl = config.pigeon.url;

    mockPigeon = createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on('data', (c: Buffer) => chunks.push(c));
      req.on('end', () => {
        const body = JSON.parse(Buffer.concat(chunks).toString('utf8') || '{}') as {
          client_ref?: string;
        };
        const key = typeof req.headers['idempotency-key'] === 'string' ? req.headers['idempotency-key'] : undefined;
        const now = Date.now();
        const sendJson = (status: number, payload: unknown, headers: Record<string, string> = {}) => {
          res.writeHead(status, { 'content-type': 'application/json', ...headers });
          res.end(JSON.stringify(payload));
        };

        if (key && acceptedKeys.has(key)) {
          requests.push({ at: now, key, clientRef: body.client_ref ?? '', outcome: 'replay' });
          return sendJson(200, acceptedKeys.get(key));
        }

        if (coolOffUntil > now) {
          sentDuringCoolOff++;
          requests.push({ at: now, key, clientRef: body.client_ref ?? '', outcome: '429-violation' });
          return sendJson(429, { error: 'rate limited' }, { 'retry-after': '1' });
        }

        if (mode === 'force_429_once' && failureCounter === 0) {
          failureCounter++;
          coolOffUntil = now + 1000;
          requests.push({ at: now, key, clientRef: body.client_ref ?? '', outcome: '429' });
          return sendJson(429, { error: 'rate limited' }, { 'retry-after': '1' });
        }

        if (mode === 'outage_3' && failureCounter < 3) {
          failureCounter++;
          requests.push({ at: now, key, clientRef: body.client_ref ?? '', outcome: '503' });
          return sendJson(503, { error: 'unavailable' });
        }

        const resp = { id: `pm_${acceptedKeys.size + 1}`, status: 'accepted' };
        if (key) acceptedKeys.set(key, resp);
        requests.push({ at: now, key, clientRef: body.client_ref ?? '', outcome: 'accepted' });
        sendJson(200, resp);
      });
    });

    await new Promise<void>((resolve) => mockPigeon.listen(0, '127.0.0.1', resolve));
    const addr = mockPigeon.address() as AddressInfo;
    config.pigeon.url = `http://127.0.0.1:${addr.port}`;
  });

  beforeEach(async () => {
    await stopOutboundWorker();
    await resetAllAppData();
    requests = [];
    coolOffUntil = 0;
    sentDuringCoolOff = 0;
    mode = 'normal';
    failureCounter = 0;
    acceptedKeys.clear();
  });

  after(async () => {
    config.pigeon.url = originalPigeonUrl;
    await stopOutboundWorker();
    await new Promise<void>((resolve) => mockPigeon.close(() => resolve()));
    await Promise.allSettled([closeDb(), closeRedis()]);
  });

  it('allows exactly one winner out of six concurrent claims and supports re-claim by holder', async () => {
    const outcomes = await Promise.all(
      Array.from({ length: 6 }, (_, i) =>
        claimConversation({
          workspace: 'ws_globex',
          contact: '+442079460201',
          agent: `agent_${i + 1}`,
        })
      )
    );

    const winners = outcomes.filter((o) => o.outcome === 'claimed');
    const conflicts = outcomes.filter((o) => o.outcome === 'conflict');
    assert.equal(winners.length, 1);
    assert.equal(conflicts.length, 5);

    const holder = winners[0].assignee!;
    const reclaim = await claimConversation({
      workspace: 'ws_globex',
      contact: '+442079460201',
      agent: holder,
    });
    assert.equal(reclaim.outcome, 'claimed');

    const snap = await buildSnapshot();
    assert.equal(snap.workspaces.ws_globex.contacts['+442079460201'].assignee, holder);
  });

  it('deduplicates concurrent enqueueReply requests on client_ref', async () => {
    const [r1, r2] = await Promise.all([
      enqueueReply({ workspace: 'ws_acme', contact: '+14155550101', text: 'Hello', clientRef: 'dup_ref_1' }),
      enqueueReply({ workspace: 'ws_acme', contact: '+14155550101', text: 'Hello', clientRef: 'dup_ref_1' }),
    ]);

    assert.equal(Number(r1.created) + Number(r2.created), 1);
    const { outboundMessages } = await getCollections();
    const count = await outboundMessages.countDocuments({ workspace: 'ws_acme', clientRef: 'dup_ref_1' });
    assert.equal(count, 1);
  });

  it('honours 429 Retry-After cool-off windows with Idempotency-Key', async () => {
    mode = 'force_429_once';
    startOutboundWorker();

    await enqueueReply({ workspace: 'ws_acme', contact: '+14155550101', text: 'Msg 1', clientRef: 'ra_1' });
    await enqueueReply({ workspace: 'ws_acme', contact: '+14155550102', text: 'Msg 2', clientRef: 'ra_2' });
    wakeOutboundWorker();

    const deadline = Date.now() + 8000;
    while (Date.now() < deadline && acceptedKeys.size < 2) {
      await sleep(100);
    }

    assert.equal(acceptedKeys.size, 2);
    assert.equal(sentDuringCoolOff, 0);
    assert.ok(requests.every((r) => Boolean(r.key)));
  });

  it('recovers from consecutive 503 outages without losing or duplicating replies', async () => {
    mode = 'outage_3';
    startOutboundWorker();

    await enqueueReply({ workspace: 'ws_globex', contact: '+442079460202', text: 'Outage test', clientRef: 'out_1' });
    wakeOutboundWorker();

    const deadline = Date.now() + 12000;
    while (Date.now() < deadline && acceptedKeys.size < 1) {
      await sleep(100);
    }

    assert.equal(acceptedKeys.size, 1);
    assert.equal(requests.filter((r) => r.outcome === 'accepted').length, 1);
    assert.equal(requests.filter((r) => r.outcome === '503').length, 3);
  });
});
