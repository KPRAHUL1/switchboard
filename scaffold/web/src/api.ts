import type {
  Conversation,
  ConversationStatus,
  MessageItem,
  OutboundStatus,
  UserProfile,
} from './types';

export class ApiError extends Error {
  status: number;
  data: Record<string, unknown>;

  constructor(status: number, message: string, data: Record<string, unknown> = {}) {
    super(message);
    this.status = status;
    this.data = data;
  }
}

async function requestJson<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    ...init,
    credentials: 'include',
    headers: {
      ...(init?.body ? { 'content-type': 'application/json' } : {}),
      ...(init?.headers ?? {}),
    },
  });

  const data = (await res.json().catch(() => ({}))) as Record<string, unknown>;
  if (!res.ok) {
    const msg = typeof data.error === 'string' ? data.error : `HTTP ${res.status}`;
    throw new ApiError(res.status, msg, data);
  }
  return data as T;
}

export async function checkHealth(): Promise<boolean> {
  try {
    const res = await fetch('/healthz', { credentials: 'include' });
    return res.ok;
  } catch {
    return false;
  }
}

export async function getMe(): Promise<UserProfile | null> {
  try {
    return await requestJson<UserProfile>('/api/me');
  } catch (err) {
    if (err instanceof ApiError && err.status === 401) {
      return null;
    }
    throw err;
  }
}

export async function logout(): Promise<void> {
  await requestJson<{ ok: boolean }>('/auth/logout', { method: 'POST' });
}

export async function listConversations(params: {
  workspace: string;
  limit?: number;
  offset?: number;
}): Promise<{ workspace: string; conversations: Conversation[]; seq: number; hasMore: boolean }> {
  const qs = new URLSearchParams({ workspace: params.workspace });
  if (params.limit !== undefined) qs.set('limit', String(params.limit));
  if (params.offset !== undefined) qs.set('offset', String(params.offset));
  return requestJson(`/api/conversations?${qs.toString()}`);
}

export async function getConversationMessages(params: {
  workspace: string;
  contact: string;
}): Promise<{ conversation: Conversation | null; messages: MessageItem[] }> {
  const qs = new URLSearchParams({ workspace: params.workspace });
  return requestJson(`/api/conversations/${encodeURIComponent(params.contact)}/messages?${qs.toString()}`);
}

export async function claimConversation(params: {
  workspace: string;
  contact: string;
}): Promise<{ ok: boolean; assignee: string }> {
  const qs = new URLSearchParams({ workspace: params.workspace });
  return requestJson(`/api/conversations/${encodeURIComponent(params.contact)}/claim?${qs.toString()}`, {
    method: 'POST',
  });
}

export async function replyToConversation(params: {
  workspace: string;
  contact: string;
  text: string;
  clientRef: string;
}): Promise<{ ok: boolean; client_ref: string; status: OutboundStatus; text: string; timestamp: string }> {
  const qs = new URLSearchParams({ workspace: params.workspace });
  return requestJson(`/api/conversations/${encodeURIComponent(params.contact)}/reply?${qs.toString()}`, {
    method: 'POST',
    body: JSON.stringify({ text: params.text, client_ref: params.clientRef }),
  });
}

export async function setConversationStatus(params: {
  workspace: string;
  contact: string;
  status: ConversationStatus;
}): Promise<{ ok: boolean; status: ConversationStatus }> {
  const qs = new URLSearchParams({ workspace: params.workspace });
  return requestJson(`/api/conversations/${encodeURIComponent(params.contact)}/status?${qs.toString()}`, {
    method: 'POST',
    body: JSON.stringify({ status: params.status }),
  });
}
