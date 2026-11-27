import { config, isKnownWorkspace } from '../config.js';
import { getCollections, resetAppDataMongo, STATUS_RANK, type OutboundStatus } from '../db.js';
import { resetAppDataRedis } from '../redis.js';

let resetEpoch = 0;

export function getResetEpoch(): number {
  return resetEpoch;
}

function isDuplicateKeyError(err: unknown): boolean {
  return typeof err === 'object' && err !== null && 'code' in err && (err as { code?: number }).code === 11000;
}

/**
 * Ensures a conversation document exists for (workspace, contact), safe under concurrency.
 */
async function ensureConversation(workspace: string, contact: string, now: Date): Promise<void> {
  const { conversations } = await getCollections();
  for (let attempt = 0; attempt < 2; attempt++) {
    try {
      await conversations.updateOne(
        { workspace, contact },
        {
          $set: { updatedAt: now },
          $setOnInsert: {
            workspace,
            contact,
            assignee: null,
            status: 'open',
            createdAt: now,
          },
        },
        { upsert: true }
      );
      return;
    } catch (err) {
      if (!isDuplicateKeyError(err) || attempt === 1) throw err;
    }
  }
}

/**
 * Atomically claims a conversation for `agent`.
 * Returns 'claimed' if this agent now holds it, or 'conflict' if another agent already holds it.
 */
export async function claimConversation(params: {
  workspace: string;
  contact: string;
  agent: string;
}): Promise<{ outcome: 'claimed'; assignee: string } | { outcome: 'conflict'; assignee: string | null }> {
  const { conversations } = await getCollections();
  const { workspace, contact, agent } = params;
  const now = new Date();

  for (let attempt = 0; attempt < 4; attempt++) {
    try {
      const updated = await conversations.findOneAndUpdate(
        {
          workspace,
          contact,
          $or: [{ assignee: null }, { assignee: agent }],
        },
        {
          $set: { assignee: agent, updatedAt: now },
          $setOnInsert: {
            workspace,
            contact,
            status: 'open',
            createdAt: now,
          },
        },
        { upsert: true, returnDocument: 'after' }
      );
      if (updated) {
        return { outcome: 'claimed', assignee: agent };
      }
    } catch (err) {
      if (!isDuplicateKeyError(err)) throw err;
    }

    const existing = await conversations.findOne({ workspace, contact });
    if (existing && existing.assignee !== null && existing.assignee !== agent) {
      return { outcome: 'conflict', assignee: existing.assignee };
    }
  }

  const finalDoc = await conversations.findOne({ workspace, contact });
  if (finalDoc?.assignee === agent) {
    return { outcome: 'claimed', assignee: agent };
  }
  return { outcome: 'conflict', assignee: finalDoc?.assignee ?? null };
}

/**
 * Durably stores an outbound reply (idempotent on workspace + clientRef).
 */
export async function enqueueReply(params: {
  workspace: string;
  contact: string;
  text: string;
  clientRef: string;
}): Promise<{ created: boolean }> {
  const { outboundMessages } = await getCollections();
  const now = new Date();

  await ensureConversation(params.workspace, params.contact, now);

  try {
    await outboundMessages.insertOne({
      workspace: params.workspace,
      contact: params.contact,
      text: params.text,
      clientRef: params.clientRef,
      status: 'queued',
      statusRank: STATUS_RANK.queued,
      pigeonMessageId: null,
      dispatched: false,
      attempts: 0,
      nextAttemptAt: now,
      lockedUntil: null,
      lockedBy: null,
      lastError: null,
      createdAt: now,
      updatedAt: now,
    });
    return { created: true };
  } catch (err) {
    if (isDuplicateKeyError(err)) {
      return { created: false };
    }
    throw err;
  }
}

/**
 * Idempotently stores an inbound message from Pigeon.
 */
export async function recordInboundMessage(params: {
  workspace: string;
  contact: string;
  messageId: string;
  eventId: string;
  text: string;
  occurredAt: Date;
}): Promise<void> {
  const { inboundMessages } = await getCollections();
  const now = new Date();

  await ensureConversation(params.workspace, params.contact, now);

  try {
    await inboundMessages.insertOne({
      workspace: params.workspace,
      contact: params.contact,
      messageId: params.messageId,
      eventId: params.eventId,
      text: params.text,
      occurredAt: params.occurredAt,
      occurredAtMs: params.occurredAt.getTime(),
      createdAt: now,
    });
  } catch (err) {
    if (!isDuplicateKeyError(err)) throw err;
  }
}

/**
 * Applies an out-of-order-safe status transition (queued -> sent -> delivered/failed).
 */
export async function updateOutboundStatus(params: {
  workspace: string;
  clientRef?: string;
  messageId?: string;
  status: OutboundStatus;
}): Promise<void> {
  const { outboundMessages } = await getCollections();
  const incomingRank = STATUS_RANK[params.status];

  const filter: Record<string, unknown> = {
    workspace: params.workspace,
    statusRank: { $lt: incomingRank },
  };
  if (params.clientRef) {
    filter.clientRef = params.clientRef;
  } else if (params.messageId) {
    filter.pigeonMessageId = params.messageId;
  } else {
    return;
  }

  const updateFields: Record<string, unknown> = {
    status: params.status,
    statusRank: incomingRank,
    updatedAt: new Date(),
  };
  if (params.messageId) {
    updateFields.pigeonMessageId = params.messageId;
  }

  await outboundMessages.updateOne(filter, { $set: updateFields });
}

/**
 * Checks whether a Pigeon webhook event ID was already processed.
 */
export async function hasProcessedWebhookEvent(eventId: string): Promise<boolean> {
  const { webhookEvents } = await getCollections();
  const found = await webhookEvents.findOne({ _id: eventId }, { projection: { _id: 1 } });
  return found !== null;
}

/**
 * Records a processed Pigeon webhook event ID (idempotent).
 */
export async function markWebhookEventProcessed(params: {
  eventId: string;
  workspace: string;
  type: string;
}): Promise<void> {
  const { webhookEvents } = await getCollections();
  try {
    await webhookEvents.insertOne({
      _id: params.eventId,
      workspace: params.workspace,
      type: params.type,
      receivedAt: new Date(),
    });
  } catch (err) {
    if (!isDuplicateKeyError(err)) throw err;
  }
}

export interface SnapshotResponse {
  workspaces: Record<
    string,
    {
      contacts: Record<string, { inbound: string[]; assignee: string | null }>;
      outbound: Record<string, OutboundStatus>;
    }
  >;
}

/**
 * Builds the grader snapshot of all workspaces, contacts (ordered inbound), assignees, and outbound statuses.
 */
export async function buildSnapshot(): Promise<SnapshotResponse> {
  const { conversations, inboundMessages, outboundMessages } = await getCollections();
  const [convDocs, inboundDocs, outboundDocs] = await Promise.all([
    conversations.find({}).toArray(),
    inboundMessages.find({}, { sort: { occurredAtMs: 1, messageId: 1 } }).toArray(),
    outboundMessages.find({}).toArray(),
  ]);

  const workspaces: SnapshotResponse['workspaces'] = {};
  const ensureWs = (ws: string) => {
    if (!workspaces[ws]) {
      workspaces[ws] = { contacts: {}, outbound: {} };
    }
    return workspaces[ws];
  };

  for (const ws of Object.keys(config.pigeon.apiKeys)) {
    if (isKnownWorkspace(ws)) ensureWs(ws);
  }

  for (const conv of convDocs) {
    const wsObj = ensureWs(conv.workspace);
    wsObj.contacts[conv.contact] = {
      inbound: [],
      assignee: conv.assignee ?? null,
    };
  }

  for (const msg of inboundDocs) {
    const wsObj = ensureWs(msg.workspace);
    if (!wsObj.contacts[msg.contact]) {
      wsObj.contacts[msg.contact] = { inbound: [], assignee: null };
    }
    wsObj.contacts[msg.contact].inbound.push(msg.messageId);
  }

  for (const out of outboundDocs) {
    const wsObj = ensureWs(out.workspace);
    wsObj.outbound[out.clientRef] = out.status;
  }

  return { workspaces };
}

/**
 * Resets all application data in MongoDB and Redis while preserving sessions.
 */
export async function resetAllAppData(): Promise<void> {
  resetEpoch++;
  await Promise.all([resetAppDataMongo(), resetAppDataRedis()]);
}
