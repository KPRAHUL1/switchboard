import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { after, before, beforeEach, describe, it } from 'node:test';
import express from 'express';
import { config } from '../src/config.js';
import { closeDb, getCollections } from '../src/db.js';
import { closeRedis, getRedis } from '../src/redis.js';
import { createGraderRouter } from '../src/routes/grader.js';
import { createWebhookRouter } from '../src/routes/webhooks.js';
import { buildSnapshot, enqueueReply, resetAllAppData } from '../src/services/inbox.js';

function sign(rawBody: string, ts = Math.floor(Date.now() / 1000), secret = config.pigeon.webhookSecret): string {
  const mac = crypto.createHmac('sha256', secret).update(`${ts}.${rawBody}`).digest('hex');
  return `t=${ts},v1=${mac}`;
}

describe('Pigeon webhook verification, deduplication, and ordering', () => {
  let server: Server;
  let baseUrl: string;

  before(async () => {
    await getCollections();
    await getRedis().ping();
    const app = express();
    app.use('/webhooks', createWebhookRouter());
    app.use('/__grader', createGraderRouter());
    server = createServer(app);
    await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
    const addr = server.address() as AddressInfo;
    baseUrl = `http://127.0.0.1:${addr.port}`;
  });

  beforeEach(async () => {
    await resetAllAppData();
  });

  after(async () => {
    await new Promise<void>((resolve) => server.close(() => resolve()));
    await Promise.allSettled([closeDb(), closeRedis()]);
  });

  it('rejects missing, forged, malformed, and stale (>5m) signatures with 401', async () => {
    const body = JSON.stringify({
      id: 'evt_1',
      type: 'message.inbound',
      workspace: 'ws_acme',
      occurred_at: new Date().toISOString(),
      data: { message_id: 'pmsg_1', from: '+14155550101', text: 'hi' },
    });

    const missing = await fetch(`${baseUrl}/webhooks/pigeon`, { method: 'POST', body });
    assert.equal(missing.status, 401);

    const forged = await fetch(`${baseUrl}/webhooks/pigeon`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-pigeon-signature': sign(body, Math.floor(Date.now() / 1000), 'wrong-secret') },
      body,
    });
    assert.equal(forged.status, 401);

    const stale = await fetch(`${baseUrl}/webhooks/pigeon`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-pigeon-signature': sign(body, Math.floor(Date.now() / 1000) - 301) },
      body,
    });
    assert.equal(stale.status, 401);

    const boundaryValid = await fetch(`${baseUrl}/webhooks/pigeon`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-pigeon-signature': sign(body, Math.floor(Date.now() / 1000) - 300) },
      body,
    });
    assert.equal(boundaryValid.status, 200);
  });

  it('returns 400 on invalid JSON with valid signature, and 200 on unknown type/workspace/unmatched status', async () => {
    const badJson = '{broken-json';
    const badRes = await fetch(`${baseUrl}/webhooks/pigeon`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-pigeon-signature': sign(badJson) },
      body: badJson,
    });
    assert.equal(badRes.status, 400);

    for (const payload of [
      { id: 'evt_ut', type: 'contact.updated', workspace: 'ws_acme', data: {} },
      { id: 'evt_uw', type: 'message.inbound', workspace: 'ws_unknown', data: { message_id: 'p1', from: '+1', text: 'x' } },
      { id: 'evt_us', type: 'message.status', workspace: 'ws_acme', data: { message_id: 'pm_x', client_ref: 'unknown_ref', status: 'delivered' } },
    ]) {
      const raw = JSON.stringify(payload);
      const res = await fetch(`${baseUrl}/webhooks/pigeon`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-pigeon-signature': sign(raw) },
        body: raw,
      });
      assert.equal(res.status, 200);
    }
  });

  it('deduplicates repeated inbound events and orders messages by occurred_at', async () => {
    const tEarly = new Date(Date.now() - 10_000).toISOString();
    const tLate = new Date(Date.now() - 2_000).toISOString();

    const lateBody = JSON.stringify({
      id: 'evt_late',
      type: 'message.inbound',
      workspace: 'ws_acme',
      occurred_at: tLate,
      data: { message_id: 'pmsg_late', from: '+14155550101', text: 'second' },
    });
    const earlyBody = JSON.stringify({
      id: 'evt_early',
      type: 'message.inbound',
      workspace: 'ws_acme',
      occurred_at: tEarly,
      data: { message_id: 'pmsg_early', from: '+14155550101', text: 'first' },
    });

    // Deliver late before early, plus a duplicate of late
    for (const raw of [lateBody, earlyBody, lateBody]) {
      const res = await fetch(`${baseUrl}/webhooks/pigeon`, {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'x-pigeon-signature': sign(raw) },
        body: raw,
      });
      assert.equal(res.status, 200);
    }

    const snap = await buildSnapshot();
    assert.deepEqual(snap.workspaces.ws_acme.contacts['+14155550101'].inbound, ['pmsg_early', 'pmsg_late']);
  });

  it('prevents out-of-order status regressions (delivered before sent)', async () => {
    await enqueueReply({
      workspace: 'ws_acme',
      contact: '+14155550101',
      text: 'Reply text',
      clientRef: 'ref_ooo_1',
    });

    const deliveredRaw = JSON.stringify({
      id: 'evt_deliv',
      type: 'message.status',
      workspace: 'ws_acme',
      occurred_at: new Date().toISOString(),
      data: { message_id: 'pm_100', client_ref: 'ref_ooo_1', status: 'delivered' },
    });
    const sentRaw = JSON.stringify({
      id: 'evt_sent',
      type: 'message.status',
      workspace: 'ws_acme',
      occurred_at: new Date().toISOString(),
      data: { message_id: 'pm_100', client_ref: 'ref_ooo_1', status: 'sent' },
    });

    const r1 = await fetch(`${baseUrl}/webhooks/pigeon`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-pigeon-signature': sign(deliveredRaw) },
      body: deliveredRaw,
    });
    assert.equal(r1.status, 200);

    const r2 = await fetch(`${baseUrl}/webhooks/pigeon`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', 'x-pigeon-signature': sign(sentRaw) },
      body: sentRaw,
    });
    assert.equal(r2.status, 200);

    const snap = await buildSnapshot();
    assert.equal(snap.workspaces.ws_acme.outbound.ref_ooo_1, 'delivered');
  });
});
