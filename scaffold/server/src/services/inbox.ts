import { config, isKnownWorkspace } from '../config.js';
import { getCollections, resetAppDataMongo, STATUS_RANK, type OutboundStatus } from '../db.js';
import {
  bumpResetEpoch,
  getClusterResetEpoch,
  getLatestWorkspaceSeq,
  publishWorkspaceEvent,
  resetAppDataRedis,
} from '../redis.js';

export async function getResetEpoch(): Promise<number> {
  return getClusterResetEpoch();
}

function isDuplicateKeyError(err: unknown): boolean {
  return typeof err === 'object' && err !== null && 'code' in err && (err as { code?: number }).code === 11000;
}

/**
 * Publishes a strictly-ordered per-workspace WebSocket event and persists it for replay.
 */
async function emitWorkspaceEvent(workspace: string, payloadWithoutSeq: Record<string, unknown>): Promise<void> {
  const { seq, frame } = await publishWorkspaceEvent(workspace, payloadWithoutSeq);
  const { wsEvents } = await getCollections();
  await wsEvents.insertOne({ workspace, seq, frame, createdAt: new Date() }).catch((err) => {
    if (!isDuplicateKeyError(err)) {
      console.error('[wsEvents] insert failed:', err);
    }
  });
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
      const before = await conversations.findOneAndUpdate(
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
        { upsert: true, returnDocument: 'before' }
      );

      // Note: with upsert:true and returnDocument:'before', `before` is null when newly inserted,
      // or the pre-update doc when matched. Either way, this agent now holds the conversation.
      if (before === null || before.assignee !== agent) {
        await emitWorkspaceEvent(workspace, {
          type: 'conversation.assigned',
          workspace,
          contact,
          assignee: agent,
        });
      }
      return { outcome: 'claimed', assignee: agent };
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

    await emitWorkspaceEvent(params.workspace, {
      type: 'message.status',
      workspace: params.workspace,
      contact: params.contact,
      client_ref: params.clientRef,
      status: 'queued',
      text: params.text,
      timestamp: now.toISOString(),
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

    await emitWorkspaceEvent(params.workspace, {
      type: 'message.inbound',
      workspace: params.workspace,
      contact: params.contact,
      message_id: params.messageId,
      text: params.text,
      occurred_at: params.occurredAt.toISOString(),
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

  const updated = await outboundMessages.findOneAndUpdate(
    filter,
    { $set: updateFields },
    { returnDocument: 'after' }
  );

  if (updated) {
    await emitWorkspaceEvent(params.workspace, {
      type: 'message.status',
      workspace: params.workspace,
      contact: updated.contact,
      client_ref: updated.clientRef,
      status: updated.status,
      ...(updated.pigeonMessageId ? { message_id: updated.pigeonMessageId } : {}),
    });
  }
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

/**
 * Lists conversations for a single workspace, newest activity first.
 */
export async function listConversations(params: {
  workspace: string;
  limit?: number;
  offset?: number;
}) {
  const { conversations, inboundMessages, outboundMessages } = await getCollections();
  const limit = Math.min(100, Math.max(1, params.limit ?? 50));
  const offset = Math.max(0, params.offset ?? 0);

  const [docs, seq] = await Promise.all([
    conversations
      .find({ workspace: params.workspace })
      .sort({ updatedAt: -1, contact: 1 })
      .skip(offset)
      .limit(limit + 1)
      .toArray(),
    getLatestWorkspaceSeq(params.workspace),
  ]);

  const hasMore = docs.length > limit;
  const page = hasMore ? docs.slice(0, limit) : docs;
  const contacts = page.map((d) => d.contact);

  const [latestInbound, latestOutbound] =
    contacts.length > 0
      ? await Promise.all([
          inboundMessages
            .aggregate<{ _id: string; text: string; occurredAtMs: number }>([
              { $match: { workspace: params.workspace, contact: { $in: contacts } } },
              { $sort: { occurredAtMs: -1, messageId: -1 } },
              { $group: { _id: '$contact', text: { $first: '$text' }, occurredAtMs: { $first: '$occurredAtMs' } } },
            ])
            .toArray(),
          outboundMessages
            .aggregate<{ _id: string; text: string; createdAt: Date }>([
              { $match: { workspace: params.workspace, contact: { $in: contacts } } },
              { $sort: { createdAt: -1, clientRef: -1 } },
              { $group: { _id: '$contact', text: { $first: '$text' }, createdAt: { $first: '$createdAt' } } },
            ])
            .toArray(),
        ])
      : [[], []];

  const inMap = new Map(latestInbound.map((m) => [m._id, m]));
  const outMap = new Map(latestOutbound.map((m) => [m._id, m]));

  return {
    seq,
    hasMore,
    conversations: page.map((d) => {
      const inM = inMap.get(d.contact);
      const outM = outMap.get(d.contact);
      let lastMessage = '';
      if (inM && outM) {
        lastMessage = inM.occurredAtMs >= outM.createdAt.getTime() ? inM.text : outM.text;
      } else if (inM) {
        lastMessage = inM.text;
      } else if (outM) {
        lastMessage = outM.text;
      }
      return {
        workspace: d.workspace,
        contact: d.contact,
        assignee: d.assignee,
        status: d.status,
        lastMessage,
        createdAt: d.createdAt.toISOString(),
        updatedAt: d.updatedAt.toISOString(),
      };
    }),
  };
}

/**
 * Returns chronological inbound and outbound messages for one conversation in a workspace.
 */
export async function getConversationMessages(params: { workspace: string; contact: string }) {
  const { conversations, inboundMessages, outboundMessages } = await getCollections();
  const [conversation, inbound, outbound] = await Promise.all([
    conversations.findOne({ workspace: params.workspace, contact: params.contact }),
    inboundMessages
      .find({ workspace: params.workspace, contact: params.contact })
      .sort({ occurredAtMs: 1, messageId: 1 })
      .toArray(),
    outboundMessages
      .find({ workspace: params.workspace, contact: params.contact })
      .sort({ createdAt: 1, clientRef: 1 })
      .toArray(),
  ]);

  const combined = [
    ...inbound.map((m) => ({
      direction: 'inbound' as const,
      id: m.messageId,
      text: m.text,
      timestamp: m.occurredAt.toISOString(),
      sortMs: m.occurredAtMs,
    })),
    ...outbound.map((m) => ({
      direction: 'outbound' as const,
      id: m.clientRef,
      client_ref: m.clientRef,
      message_id: m.pigeonMessageId,
      status: m.status,
      text: m.text,
      timestamp: m.createdAt.toISOString(),
      sortMs: m.createdAt.getTime(),
    })),
  ].sort((a, b) => a.sortMs - b.sortMs);

  return {
    conversation: conversation
      ? {
          workspace: conversation.workspace,
          contact: conversation.contact,
          assignee: conversation.assignee,
          status: conversation.status,
          updatedAt: conversation.updatedAt.toISOString(),
        }
      : null,
    messages: combined.map(({ sortMs: _s, ...rest }) => rest),
  };
}

/**
 * Updates open/closed status of a conversation within a workspace.
 */
export async function setConversationStatus(params: {
  workspace: string;
  contact: string;
  status: 'open' | 'closed';
}): Promise<boolean> {
  const { conversations } = await getCollections();
  const res = await conversations.updateOne(
    { workspace: params.workspace, contact: params.contact },
    { $set: { status: params.status, updatedAt: new Date() } }
  );
  if (res.matchedCount > 0) {
    await emitWorkspaceEvent(params.workspace, {
      type: 'conversation.status',
      workspace: params.workspace,
      contact: params.contact,
      status: params.status,
    });
    return true;
  }
  return false;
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
  await bumpResetEpoch();
  await Promise.all([resetAppDataMongo(), resetAppDataRedis()]);
}
