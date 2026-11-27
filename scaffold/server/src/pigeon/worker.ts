import { randomUUID } from 'node:crypto';
import { getCollections } from '../db.js';
import { acquireSendSlot, clearPigeonOutage, recordCoolOff, recordPigeon503, releaseSendSlot } from '../redis.js';
import { getResetEpoch } from '../services/inbox.js';
import { sendViaPigeon } from './client.js';

const INSTANCE_ID = randomUUID();
const WORKER_CONCURRENCY = 4;
const LOCK_TTL_MS = 8_000;
const IDLE_POLL_MS = 400;

let running = false;
let wakeResolvers: Array<() => void> = [];
let workerPromises: Promise<void>[] = [];

function sleepOrWake(ms: number): Promise<void> {
  return new Promise((resolve) => {
    let settled = false;
    const done = () => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      resolve();
    };
    const timer = setTimeout(done, ms);
    wakeResolvers.push(done);
  });
}

/**
 * Wakes idle outbound worker loops immediately after a reply is queued.
 */
export function wakeOutboundWorker(): void {
  const resolvers = wakeResolvers;
  wakeResolvers = [];
  for (const fn of resolvers) fn();
}

async function processOneJob(slotId: number): Promise<'processed' | 'deferred' | 'empty'> {
  const { outboundMessages } = await getCollections();
  const now = new Date();

  const job = await outboundMessages.findOneAndUpdate(
    {
      dispatched: false,
      nextAttemptAt: { $lte: now },
      $or: [{ lockedUntil: null }, { lockedUntil: { $lte: now } }],
    },
    {
      $set: {
        lockedUntil: new Date(now.getTime() + LOCK_TTL_MS),
        lockedBy: `${INSTANCE_ID}:${slotId}`,
        updatedAt: now,
      },
    },
    {
      sort: { nextAttemptAt: 1, createdAt: 1 },
      returnDocument: 'after',
    }
  );

  if (!job || !job._id) {
    return 'empty';
  }

  // If a status webhook already confirmed Pigeon accepted the message, mark dispatched.
  if (job.statusRank >= 2) {
    await outboundMessages.updateOne(
      { _id: job._id },
      { $set: { dispatched: true, lockedUntil: null, lockedBy: null, updatedAt: new Date() } }
    );
    return 'processed';
  }

  const epoch = await getResetEpoch();
  const slotToken = randomUUID();
  const slot = await acquireSendSlot(job.workspace, slotToken);
  if (!slot.ok) {
    const deferUntil = new Date(Date.now() + slot.waitMs);
    await outboundMessages.updateOne(
      { _id: job._id },
      { $set: { nextAttemptAt: deferUntil, lockedUntil: null, lockedBy: null, updatedAt: new Date() } }
    );
    if (slot.waitMs >= 300) {
      await outboundMessages.updateMany(
        {
          workspace: job.workspace,
          dispatched: false,
          lockedUntil: null,
          nextAttemptAt: { $lt: deferUntil },
        },
        { $set: { nextAttemptAt: deferUntil } }
      );
    }
    return 'deferred';
  }

  let result;
  try {
    result = await sendViaPigeon({
      workspace: job.workspace,
      to: job.contact,
      text: job.text,
      clientRef: job.clientRef,
    });

    if ((await getResetEpoch()) !== epoch) {
      return 'processed';
    }

    const finishedAt = new Date();

    switch (result.kind) {
      case 'ok': {
        await clearPigeonOutage().catch(() => {});
        const setFields: Record<string, unknown> = {
          dispatched: true,
          lockedUntil: null,
          lockedBy: null,
          lastError: null,
          updatedAt: finishedAt,
        };
        if (result.messageId) {
          setFields.pigeonMessageId = result.messageId;
        }
        await outboundMessages.updateOne({ _id: job._id }, { $set: setFields });
        return 'processed';
      }

      case 'rate_limited': {
        const waitMs = result.retryAfterMs + 250;
        await recordCoolOff(job.workspace, waitMs);
        const deferUntil = new Date(Date.now() + waitMs);
        await Promise.all([
          outboundMessages.updateOne(
            { _id: job._id },
            {
              $set: {
                nextAttemptAt: deferUntil,
                attempts: job.attempts + 1,
                lockedUntil: null,
                lockedBy: null,
                lastError: '429 rate limited',
                updatedAt: finishedAt,
              },
            }
          ),
          outboundMessages.updateMany(
            {
              workspace: job.workspace,
              dispatched: false,
              _id: { $ne: job._id },
              nextAttemptAt: { $lt: deferUntil },
            },
            { $set: { nextAttemptAt: deferUntil } }
          ),
        ]);
        return 'deferred';
      }

      case 'unavailable': {
        const outageWaitMs = await recordPigeon503();
        const attemptBackoff = Math.min(8000, 1000 * Math.pow(2, Math.min(job.attempts, 3))) + Math.floor(Math.random() * 300);
        const waitMs = Math.max(attemptBackoff, outageWaitMs);
        await outboundMessages.updateOne(
          { _id: job._id },
          {
            $set: {
              nextAttemptAt: new Date(Date.now() + waitMs),
              attempts: job.attempts + 1,
              lockedUntil: null,
              lockedBy: null,
              lastError: '503 unavailable',
              updatedAt: finishedAt,
            },
          }
        );
        return 'deferred';
      }

      case 'timeout':
      case 'network': {
        const waitMs = Math.min(5000, 1000 * Math.pow(2, Math.min(job.attempts, 2))) + Math.floor(Math.random() * 250);
        await outboundMessages.updateOne(
          { _id: job._id },
          {
            $set: {
              nextAttemptAt: new Date(Date.now() + waitMs),
              attempts: job.attempts + 1,
              lockedUntil: null,
              lockedBy: null,
              lastError: result.kind === 'timeout' ? 'request timeout' : result.reason,
              updatedAt: finishedAt,
            },
          }
        );
        return 'deferred';
      }

      case 'rejected': {
        await outboundMessages.updateOne(
          { _id: job._id, statusRank: { $lt: 3 } },
          { $set: { status: 'failed', statusRank: 3 } }
        );
        await outboundMessages.updateOne(
          { _id: job._id },
          {
            $set: {
              dispatched: true,
              lockedUntil: null,
              lockedBy: null,
              lastError: result.reason,
              updatedAt: finishedAt,
            },
          }
        );
        return 'processed';
      }
    }
  } finally {
    await releaseSendSlot(job.workspace, slotToken).catch(() => {});
  }
}

async function workerLoop(slotId: number): Promise<void> {
  let consecutiveDeferrals = 0;
  while (running) {
    try {
      const outcome = await processOneJob(slotId);
      if (!running) break;
      if (outcome === 'empty') {
        consecutiveDeferrals = 0;
        await sleepOrWake(IDLE_POLL_MS);
      } else if (outcome === 'deferred') {
        consecutiveDeferrals++;
        if (consecutiveDeferrals >= 4) {
          consecutiveDeferrals = 0;
          await sleepOrWake(100);
        }
      } else {
        consecutiveDeferrals = 0;
      }
    } catch (err) {
      console.error(`[outbound-worker:${slotId}] error:`, err);
      await sleepOrWake(500);
    }
  }
}

/**
 * Starts background outbound dispatch workers.
 */
export function startOutboundWorker(): void {
  if (running) return;
  running = true;
  workerPromises = Array.from({ length: WORKER_CONCURRENCY }, (_, i) => workerLoop(i));
}

export async function stopOutboundWorker(): Promise<void> {
  running = false;
  wakeOutboundWorker();
  await Promise.allSettled(workerPromises);
  workerPromises = [];
}
