import { config, getPigeonApiKey } from '../config.js';

export type PigeonSendResult =
  | { kind: 'ok'; messageId: string | null }
  | { kind: 'rate_limited'; retryAfterMs: number }
  | { kind: 'unavailable' }
  | { kind: 'timeout' }
  | { kind: 'network'; reason: string }
  | { kind: 'rejected'; status: number; reason: string };

const REQUEST_TIMEOUT_MS = 4000;

function parseRetryAfterMs(headerVal: string | null): number {
  if (!headerVal) return 2000;
  const trimmed = headerVal.trim();
  const seconds = Number(trimmed);
  if (Number.isFinite(seconds) && seconds >= 0) {
    return Math.max(500, Math.ceil(seconds * 1000));
  }
  const dateMs = Date.parse(trimmed);
  if (Number.isFinite(dateMs)) {
    return Math.max(500, dateMs - Date.now());
  }
  return 2000;
}

/**
 * Sends a single outbound message via Pigeon POST /v1/messages with Idempotency-Key.
 */
export async function sendViaPigeon(params: {
  workspace: string;
  to: string;
  text: string;
  clientRef: string;
}): Promise<PigeonSendResult> {
  const apiKey = getPigeonApiKey(params.workspace);
  if (!apiKey) {
    return { kind: 'rejected', status: 400, reason: `unknown workspace ${params.workspace}` };
  }

  try {
    const res = await fetch(`${config.pigeon.url}/v1/messages`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${apiKey}`,
        'idempotency-key': params.clientRef,
      },
      body: JSON.stringify({
        to: params.to,
        text: params.text,
        client_ref: params.clientRef,
      }),
      signal: AbortSignal.timeout(REQUEST_TIMEOUT_MS),
    });

    if (res.status === 429) {
      await res.arrayBuffer().catch(() => {});
      return {
        kind: 'rate_limited',
        retryAfterMs: parseRetryAfterMs(res.headers.get('retry-after')),
      };
    }

    if (res.status === 503 || res.status >= 500) {
      await res.arrayBuffer().catch(() => {});
      return { kind: 'unavailable' };
    }

    if (res.status >= 400) {
      const bodyText = await res.text().catch(() => '');
      return { kind: 'rejected', status: res.status, reason: bodyText || `HTTP ${res.status}` };
    }

    const data = (await res.json().catch(() => ({}))) as { id?: string };
    return {
      kind: 'ok',
      messageId: typeof data.id === 'string' ? data.id : null,
    };
  } catch (err: unknown) {
    if (err instanceof Error && (err.name === 'TimeoutError' || err.name === 'AbortError')) {
      return { kind: 'timeout' };
    }
    return {
      kind: 'network',
      reason: err instanceof Error ? err.message : String(err),
    };
  }
}
