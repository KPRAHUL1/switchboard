import { MongoClient, type Collection, type Db, type ObjectId } from 'mongodb';
import { config } from './config.js';

export type OutboundStatus = 'queued' | 'sent' | 'delivered' | 'failed';

export const STATUS_RANK: Record<OutboundStatus, number> = {
  queued: 1,
  sent: 2,
  delivered: 3,
  failed: 3,
};

export interface WorkspaceMembership {
  id: string;
  role: 'admin' | 'agent' | string;
}

export interface SessionDoc {
  _id: string;
  sub: string;
  name?: string;
  email?: string;
  workspaces: WorkspaceMembership[];
  createdAt: Date;
  expiresAt: Date;
}

export interface ConversationDoc {
  _id?: ObjectId;
  workspace: string;
  contact: string;
  assignee: string | null;
  status: 'open' | 'closed';
  createdAt: Date;
  updatedAt: Date;
}

export interface InboundMessageDoc {
  _id?: ObjectId;
  workspace: string;
  contact: string;
  messageId: string;
  eventId: string;
  text: string;
  occurredAt: Date;
  occurredAtMs: number;
  createdAt: Date;
}

export interface OutboundMessageDoc {
  _id?: ObjectId;
  workspace: string;
  contact: string;
  text: string;
  clientRef: string;
  status: OutboundStatus;
  statusRank: number;
  pigeonMessageId: string | null;
  dispatched: boolean;
  attempts: number;
  nextAttemptAt: Date;
  lockedUntil: Date | null;
  lockedBy: string | null;
  lastError: string | null;
  createdAt: Date;
  updatedAt: Date;
}

export interface WebhookEventDoc {
  _id: string;
  workspace: string;
  type: string;
  receivedAt: Date;
}

export interface WsEventDoc {
  _id?: ObjectId;
  workspace: string;
  seq: number;
  frame: string;
  createdAt: Date;
}

let client: MongoClient | undefined;
let indexesPromise: Promise<void> | undefined;

/**
 * Connects to MongoDB on first use and returns the configured database.
 */
export async function getDb(): Promise<Db> {
  if (!client) {
    client = new MongoClient(config.mongoUrl);
    await client.connect();
  }
  return client.db();
}

export interface Collections {
  sessions: Collection<SessionDoc>;
  conversations: Collection<ConversationDoc>;
  inboundMessages: Collection<InboundMessageDoc>;
  outboundMessages: Collection<OutboundMessageDoc>;
  webhookEvents: Collection<WebhookEventDoc>;
  wsEvents: Collection<WsEventDoc>;
}

/**
 * Returns typed MongoDB collection handles, ensuring required indexes exist.
 */
export async function getCollections(): Promise<Collections> {
  const db = await getDb();
  if (!indexesPromise) {
    indexesPromise = ensureIndexes(db).catch((err) => {
      indexesPromise = undefined;
      throw err;
    });
  }
  await indexesPromise;
  return {
    sessions: db.collection<SessionDoc>('sessions'),
    conversations: db.collection<ConversationDoc>('conversations'),
    inboundMessages: db.collection<InboundMessageDoc>('inbound_messages'),
    outboundMessages: db.collection<OutboundMessageDoc>('outbound_messages'),
    webhookEvents: db.collection<WebhookEventDoc>('webhook_events'),
    wsEvents: db.collection<WsEventDoc>('ws_events'),
  };
}

async function ensureIndexes(db: Db): Promise<void> {
  await Promise.all([
    db.collection('sessions').createIndexes([
      { key: { expiresAt: 1 }, expireAfterSeconds: 0 },
    ]),
    db.collection('conversations').createIndexes([
      { key: { workspace: 1, contact: 1 }, unique: true },
      { key: { workspace: 1, updatedAt: -1 } },
    ]),
    db.collection('inbound_messages').createIndexes([
      { key: { workspace: 1, messageId: 1 }, unique: true },
      { key: { workspace: 1, contact: 1, occurredAtMs: 1, messageId: 1 } },
    ]),
    db.collection('outbound_messages').createIndexes([
      { key: { workspace: 1, clientRef: 1 }, unique: true },
      { key: { workspace: 1, pigeonMessageId: 1 } },
      { key: { dispatched: 1, nextAttemptAt: 1, lockedUntil: 1 } },
    ]),
    db.collection('ws_events').createIndexes([
      { key: { workspace: 1, seq: 1 }, unique: true },
    ]),
  ]);
}

/**
 * Deletes all application data in MongoDB while preserving sessions and indexes.
 */
export async function resetAppDataMongo(): Promise<void> {
  const { conversations, inboundMessages, outboundMessages, webhookEvents, wsEvents } = await getCollections();
  await Promise.all([
    conversations.deleteMany({}),
    inboundMessages.deleteMany({}),
    outboundMessages.deleteMany({}),
    webhookEvents.deleteMany({}),
    wsEvents.deleteMany({}),
  ]);
}

export async function closeDb(): Promise<void> {
  if (client) {
    await client.close();
    client = undefined;
    indexesPromise = undefined;
  }
}
