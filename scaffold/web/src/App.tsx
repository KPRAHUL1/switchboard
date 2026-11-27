import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import {
  ApiError,
  checkHealth,
  claimConversation,
  getConversationMessages,
  getMe,
  listConversations,
  logout,
  replyToConversation,
  setConversationStatus,
} from './api';
import {
  STATUS_RANK,
  type Conversation,
  type MessageItem,
  type OutboundStatus,
  type UserProfile,
  type WsFrame,
} from './types';
import { useWorkspaceSocket } from './useWorkspaceSocket';

type FilterTab = 'all' | 'open' | 'mine' | 'unassigned';
const PAGE_SIZE = 30;

function formatTime(iso: string): string {
  const ms = Date.parse(iso);
  if (!Number.isFinite(ms)) return '';
  return new Date(ms).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

function deliveryStatusBadge(status: OutboundStatus): string {
  switch (status) {
    case 'delivered':
      return 'text-emerald-700 font-semibold';
    case 'failed':
      return 'text-red-600 font-semibold';
    case 'sent':
      return 'text-blue-600 font-semibold';
    default:
      return 'text-slate-500 font-medium';
  }
}

export function App() {
  const [serverUp, setServerUp] = useState<boolean | null>(null);
  const [authLoading, setAuthLoading] = useState(true);
  const [user, setUser] = useState<UserProfile | null>(null);
  const [workspace, setWorkspace] = useState<string | null>(null);
  const [wsInitialSeq, setWsInitialSeq] = useState<number | null>(null);

  const [conversations, setConversations] = useState<Conversation[]>([]);
  const [hasMore, setHasMore] = useState(false);
  const [filterTab, setFilterTab] = useState<FilterTab>('all');
  const [selectedContact, setSelectedContact] = useState<string | null>(null);
  const [newContactInput, setNewContactInput] = useState('');
  const [showNewContact, setShowNewContact] = useState(false);

  const [messages, setMessages] = useState<MessageItem[]>([]);
  const [threadLoading, setThreadLoading] = useState(false);
  const [replyText, setReplyText] = useState('');
  const [sending, setSending] = useState(false);
  const [actionBusy, setActionBusy] = useState(false);
  const [bannerError, setBannerError] = useState<string | null>(null);

  const threadEndRef = useRef<HTMLDivElement | null>(null);
  const selectedContactRef = useRef<string | null>(null);
  selectedContactRef.current = selectedContact;

  const handleApiError = useCallback((err: unknown) => {
    if (err instanceof ApiError) {
      if (err.status === 401) {
        setUser(null);
        setWorkspace(null);
        setWsInitialSeq(null);
        setBannerError('Your session expired. Please sign in again.');
        return;
      }
      if (err.status === 403) {
        setBannerError('You do not have access to this workspace (403).');
        return;
      }
      setBannerError(err.message);
      return;
    }
    setBannerError(err instanceof Error ? err.message : 'Request failed');
  }, []);

  useEffect(() => {
    let cancelled = false;
    void (async () => {
      const [healthy, me] = await Promise.all([
        checkHealth(),
        getMe().catch((err) => {
          handleApiError(err);
          return null;
        }),
      ]);
      if (cancelled) return;
      setServerUp(healthy);
      setUser(me);
      if (me && me.workspaces.length > 0) {
        setWorkspace((prev) =>
          prev && me.workspaces.some((w) => w.id === prev) ? prev : me.workspaces[0].id
        );
      }
      setAuthLoading(false);
    })();
    return () => {
      cancelled = true;
    };
  }, [handleApiError]);

  useEffect(() => {
    if (!user || !workspace) {
      setConversations([]);
      setSelectedContact(null);
      setWsInitialSeq(null);
      return;
    }

    let cancelled = false;
    setWsInitialSeq(null);
    setSelectedContact(null);
    setMessages([]);
    setBannerError(null);

    void (async () => {
      try {
        const res = await listConversations({ workspace, limit: PAGE_SIZE, offset: 0 });
        if (cancelled) return;
        setConversations(res.conversations);
        setHasMore(res.hasMore);
        setWsInitialSeq(res.seq);
        if (res.conversations.length > 0) {
          setSelectedContact(res.conversations[0].contact);
        }
      } catch (err) {
        if (!cancelled) handleApiError(err);
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [user, workspace, handleApiError]);

  useEffect(() => {
    if (!user || !workspace || !selectedContact) {
      setMessages([]);
      return;
    }

    let cancelled = false;
    setThreadLoading(true);
    void (async () => {
      try {
        const res = await getConversationMessages({ workspace, contact: selectedContact });
        if (cancelled) return;
        setMessages(res.messages);
        if (res.conversation) {
          const conv = res.conversation;
          setConversations((prev) =>
            prev.some((c) => c.contact === conv.contact)
              ? prev.map((c) => (c.contact === conv.contact ? { ...c, ...conv } : c))
              : [conv, ...prev]
          );
        }
      } catch (err) {
        if (!cancelled) handleApiError(err);
      } finally {
        if (!cancelled) setThreadLoading(false);
      }
    })();

    return () => {
      cancelled = true;
    };
  }, [user, workspace, selectedContact, handleApiError]);

  useEffect(() => {
    threadEndRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [messages.length, selectedContact]);

  const handleWsFrame = useCallback(
    (frame: WsFrame) => {
      const nowIso = new Date().toISOString();

      if (frame.type === 'message.inbound') {
        const ts = frame.occurred_at ?? nowIso;
        const text = frame.text ?? '';
        setConversations((prev) => {
          const existing = prev.find((c) => c.contact === frame.contact);
          const updated: Conversation = existing
            ? { ...existing, lastMessage: text, updatedAt: ts }
            : {
                workspace: workspace ?? '',
                contact: frame.contact,
                assignee: null,
                status: 'open',
                lastMessage: text,
                updatedAt: ts,
              };
          return [updated, ...prev.filter((c) => c.contact !== frame.contact)];
        });

        if (selectedContactRef.current === frame.contact) {
          setMessages((prev) => {
            if (prev.some((m) => m.id === frame.message_id)) return prev;
            const next: MessageItem = {
              direction: 'inbound',
              id: frame.message_id,
              message_id: frame.message_id,
              text,
              timestamp: ts,
            };
            return [...prev, next].sort((a, b) => Date.parse(a.timestamp) - Date.parse(b.timestamp));
          });
        }
        return;
      }

      if (frame.type === 'message.status') {
        const ts = frame.timestamp ?? nowIso;
        if (frame.text) {
          setConversations((prev) => {
            const existing = prev.find((c) => c.contact === frame.contact);
            const updated: Conversation = existing
              ? { ...existing, lastMessage: frame.text, updatedAt: ts }
              : {
                  workspace: workspace ?? '',
                  contact: frame.contact,
                  assignee: null,
                  status: 'open',
                  lastMessage: frame.text,
                  updatedAt: ts,
                };
            return [updated, ...prev.filter((c) => c.contact !== frame.contact)];
          });
        }

        if (selectedContactRef.current === frame.contact) {
          setMessages((prev) => {
            const idx = prev.findIndex(
              (m) =>
                m.direction === 'outbound' &&
                (m.client_ref === frame.client_ref || m.id === frame.client_ref)
            );
            if (idx >= 0) {
              const cur = prev[idx];
              const curRank = cur.status ? STATUS_RANK[cur.status] : 0;
              const nextRank = STATUS_RANK[frame.status];
              if (nextRank <= curRank && !(frame.message_id && !cur.message_id)) {
                return prev;
              }
              const copy = prev.slice();
              copy[idx] = {
                ...cur,
                status: nextRank > curRank ? frame.status : cur.status,
                message_id: frame.message_id ?? cur.message_id,
              };
              return copy;
            }
            if (frame.text) {
              return [
                ...prev,
                {
                  direction: 'outbound',
                  id: frame.client_ref,
                  client_ref: frame.client_ref,
                  message_id: frame.message_id ?? null,
                  status: frame.status,
                  text: frame.text,
                  timestamp: ts,
                },
              ];
            }
            return prev;
          });
        }
        return;
      }

      if (frame.type === 'conversation.assigned') {
        setConversations((prev) => {
          const existing = prev.find((c) => c.contact === frame.contact);
          if (existing) {
            return prev.map((c) =>
              c.contact === frame.contact ? { ...c, assignee: frame.assignee } : c
            );
          }
          return [
            {
              workspace: workspace ?? '',
              contact: frame.contact,
              assignee: frame.assignee,
              status: 'open',
              updatedAt: nowIso,
            },
            ...prev,
          ];
        });
        return;
      }

      if (frame.type === 'conversation.status') {
        setConversations((prev) =>
          prev.map((c) => (c.contact === frame.contact ? { ...c, status: frame.status } : c))
        );
      }
    },
    [workspace]
  );

  const { status: wsStatus, lastSeq } = useWorkspaceSocket({
    workspace: user ? workspace : null,
    initialSeq: wsInitialSeq,
    onFrame: handleWsFrame,
    onUnauthorized: () => {
      setUser(null);
      setBannerError('Session expired or unauthorized for workspace.');
    },
  });

  const activeMembership = useMemo(
    () => user?.workspaces.find((w) => w.id === workspace) ?? null,
    [user, workspace]
  );

  const filteredConversations = useMemo(() => {
    return conversations.filter((c) => {
      if (filterTab === 'open') return c.status === 'open';
      if (filterTab === 'mine') return c.assignee === user?.sub;
      if (filterTab === 'unassigned') return c.assignee === null;
      return true;
    });
  }, [conversations, filterTab, user?.sub]);

  const activeConversation = useMemo(
    () => conversations.find((c) => c.contact === selectedContact) ?? null,
    [conversations, selectedContact]
  );

  const handleLoadMore = async () => {
    if (!workspace || !hasMore) return;
    try {
      const res = await listConversations({
        workspace,
        limit: PAGE_SIZE,
        offset: conversations.length,
      });
      setConversations((prev) => {
        const seen = new Set(prev.map((c) => c.contact));
        return [...prev, ...res.conversations.filter((c) => !seen.has(c.contact))];
      });
      setHasMore(res.hasMore);
    } catch (err) {
      handleApiError(err);
    }
  };

  const handleClaim = async () => {
    if (!workspace || !selectedContact || actionBusy) return;
    setActionBusy(true);
    setBannerError(null);
    try {
      const res = await claimConversation({ workspace, contact: selectedContact });
      setConversations((prev) =>
        prev.map((c) => (c.contact === selectedContact ? { ...c, assignee: res.assignee } : c))
      );
    } catch (err) {
      if (err instanceof ApiError && err.status === 409) {
        const holder = typeof err.data.assignee === 'string' ? err.data.assignee : 'another agent';
        setBannerError(`Conversation is already claimed by ${holder}.`);
        setConversations((prev) =>
          prev.map((c) =>
            c.contact === selectedContact && typeof err.data.assignee === 'string'
              ? { ...c, assignee: err.data.assignee as string }
              : c
          )
        );
      } else {
        handleApiError(err);
      }
    } finally {
      setActionBusy(false);
    }
  };

  const handleToggleStatus = async () => {
    if (!workspace || !activeConversation || actionBusy) return;
    const nextStatus = activeConversation.status === 'open' ? 'closed' : 'open';
    setActionBusy(true);
    setBannerError(null);
    try {
      await setConversationStatus({
        workspace,
        contact: activeConversation.contact,
        status: nextStatus,
      });
      setConversations((prev) =>
        prev.map((c) =>
          c.contact === activeConversation.contact ? { ...c, status: nextStatus } : c
        )
      );
    } catch (err) {
      handleApiError(err);
    } finally {
      setActionBusy(false);
    }
  };

  const handleSendReply = async () => {
    if (!workspace || !selectedContact || sending) return;
    const text = replyText.trim();
    if (!text) return;

    const clientRef = `ui_${crypto.randomUUID()}`;
    const optimisticTs = new Date().toISOString();
    setSending(true);
    setBannerError(null);
    setReplyText('');

    setMessages((prev) => [
      ...prev,
      {
        direction: 'outbound',
        id: clientRef,
        client_ref: clientRef,
        status: 'queued',
        text,
        timestamp: optimisticTs,
      },
    ]);

    try {
      await replyToConversation({
        workspace,
        contact: selectedContact,
        text,
        clientRef,
      });
      setConversations((prev) => {
        const existing = prev.find((c) => c.contact === selectedContact);
        const updated: Conversation = existing
          ? { ...existing, lastMessage: text, updatedAt: optimisticTs }
          : {
              workspace,
              contact: selectedContact,
              assignee: null,
              status: 'open',
              lastMessage: text,
              updatedAt: optimisticTs,
            };
        return [updated, ...prev.filter((c) => c.contact !== selectedContact)];
      });
    } catch (err) {
      setMessages((prev) =>
        prev.map((m) => (m.id === clientRef ? { ...m, status: 'failed' } : m))
      );
      handleApiError(err);
    } finally {
      setSending(false);
    }
  };

  const handleStartNewConversation = (e: React.FormEvent) => {
    e.preventDefault();
    const contact = newContactInput.trim();
    if (!contact || !workspace) return;
    setConversations((prev) => {
      if (prev.some((c) => c.contact === contact)) return prev;
      return [
        {
          workspace,
          contact,
          assignee: null,
          status: 'open',
          updatedAt: new Date().toISOString(),
        },
        ...prev,
      ];
    });
    setSelectedContact(contact);
    setNewContactInput('');
    setShowNewContact(false);
  };

  const handleLogout = async () => {
    try {
      await logout();
    } finally {
      setUser(null);
      setWorkspace(null);
      setWsInitialSeq(null);
      setBannerError(null);
    }
  };

  if (authLoading) {
    return (
      <div className="min-h-full grid place-items-center bg-slate-100 p-6">
        <div className="w-full max-w-md rounded-2xl border border-slate-200 bg-white p-8 shadow-sm">
          <h1 className="text-2xl font-bold tracking-tight text-slate-900">Switchboard</h1>
          <p className="mt-2 text-sm text-slate-500">Checking session…</p>
        </div>
      </div>
    );
  }

  if (!user) {
    return (
      <div className="min-h-full grid place-items-center bg-slate-100 p-6">
        <div className="w-full max-w-md rounded-2xl border border-slate-200 bg-white p-8 shadow-sm">
          <h1 className="text-2xl font-bold tracking-tight text-slate-900">Switchboard</h1>
          <p className="mt-2 mb-6 text-sm leading-relaxed text-slate-600">
            Shared team inbox. Sign in with the workspace identity provider to view and reply to
            conversations.
          </p>
          {bannerError && (
            <div className="mb-4 rounded-lg border border-red-200 bg-red-50 px-3 py-2 text-xs text-red-700">
              {bannerError}
            </div>
          )}
          <div className="flex items-center justify-between gap-3">
            <a
              href="/auth/login"
              className="inline-flex items-center justify-center rounded-lg bg-blue-600 px-4 py-2 text-sm font-medium text-white transition hover:bg-blue-700"
            >
              Sign in with Switchboard IdP
            </a>
            <span
              className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-1 text-xs font-semibold ${
                serverUp
                  ? 'border-emerald-200 bg-emerald-50 text-emerald-700'
                  : 'border-amber-200 bg-amber-50 text-amber-700'
              }`}
            >
              <span className="h-1.5 w-1.5 rounded-full bg-current" />
              {serverUp ? 'Server online' : 'Server unreachable'}
            </span>
          </div>
        </div>
      </div>
    );
  }

  const wsBadgeStyle =
    wsStatus === 'connected'
      ? 'border-emerald-200 bg-emerald-50 text-emerald-700'
      : wsStatus === 'reconnecting'
      ? 'border-amber-200 bg-amber-50 text-amber-700'
      : 'border-slate-200 bg-slate-100 text-slate-600';

  return (
    <div className="flex h-full flex-col bg-slate-100 text-slate-900">
      <header className="flex h-14 shrink-0 items-center justify-between gap-4 border-b border-slate-200 bg-white px-4">
        <div className="flex items-center gap-3">
          <span className="text-base font-bold tracking-tight text-slate-900">Switchboard</span>
          <select
            aria-label="Workspace"
            className="rounded-lg border border-slate-200 bg-slate-50 px-2.5 py-1.5 text-sm font-medium text-slate-800 focus:border-blue-500 focus:outline-none"
            value={workspace ?? ''}
            onChange={(e) => setWorkspace(e.target.value)}
          >
            {user.workspaces.map((w) => (
              <option key={w.id} value={w.id}>
                {w.id} ({w.role})
              </option>
            ))}
          </select>
          <span
            className={`inline-flex items-center gap-1.5 rounded-full border px-2.5 py-0.5 text-xs font-semibold ${wsBadgeStyle}`}
          >
            <span className="h-1.5 w-1.5 rounded-full bg-current" />
            {wsStatus === 'connected'
              ? `Live · seq ${lastSeq}`
              : wsStatus === 'reconnecting'
              ? `Reconnecting (after ${lastSeq})…`
              : 'Connecting…'}
          </span>
        </div>

        <div className="flex items-center gap-2.5">
          <span className="rounded-full border border-slate-200 bg-slate-50 px-3 py-1 text-xs font-medium text-slate-600">
            {user.name ?? user.sub}
            {activeMembership ? ` · ${activeMembership.role}` : ''}
          </span>
          <button
            type="button"
            onClick={handleLogout}
            className="rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 transition hover:bg-slate-50 cursor-pointer"
          >
            Sign out
          </button>
        </div>
      </header>

      {bannerError && (
        <div className="flex items-center justify-between border-b border-red-200 bg-red-50 px-4 py-2 text-xs text-red-700">
          <span>{bannerError}</span>
          <button
            type="button"
            onClick={() => setBannerError(null)}
            className="rounded border border-red-200 bg-white px-2 py-0.5 text-xs font-medium text-red-700 hover:bg-red-100 cursor-pointer"
          >
            Dismiss
          </button>
        </div>
      )}

      <div className="grid min-h-0 flex-1 grid-cols-1 md:grid-cols-[340px_1fr]">
        <aside className="flex min-h-0 flex-col border-b border-slate-200 bg-white md:border-r md:border-b-0">
          <div className="flex flex-col gap-2.5 border-b border-slate-200 p-3">
            <div className="flex items-center justify-between">
              <strong className="text-sm font-semibold text-slate-900">
                Inbox ({filteredConversations.length})
              </strong>
              <button
                type="button"
                onClick={() => setShowNewContact((v) => !v)}
                className="rounded-md border border-slate-200 bg-white px-2.5 py-1 text-xs font-medium text-slate-700 hover:bg-slate-50 cursor-pointer"
              >
                {showNewContact ? 'Cancel' : '+ New'}
              </button>
            </div>

            {showNewContact && (
              <form className="flex gap-1.5" onSubmit={handleStartNewConversation}>
                <input
                  type="text"
                  placeholder="+14155550101"
                  value={newContactInput}
                  onChange={(e) => setNewContactInput(e.target.value)}
                  className="min-w-0 flex-1 rounded-md border border-slate-200 px-2.5 py-1 text-xs focus:border-blue-500 focus:outline-none"
                />
                <button
                  type="submit"
                  className="rounded-md bg-blue-600 px-2.5 py-1 text-xs font-medium text-white hover:bg-blue-700 cursor-pointer"
                >
                  Open
                </button>
              </form>
            )}

            <div className="grid grid-cols-4 gap-1">
              {(['all', 'open', 'mine', 'unassigned'] as FilterTab[]).map((tab) => (
                <button
                  key={tab}
                  type="button"
                  onClick={() => setFilterTab(tab)}
                  className={`rounded-md border px-1.5 py-1 text-xs font-semibold transition cursor-pointer ${
                    filterTab === tab
                      ? 'border-blue-200 bg-blue-50 text-blue-600'
                      : 'border-transparent text-slate-500 hover:bg-slate-50'
                  }`}
                >
                  {tab === 'all'
                    ? 'All'
                    : tab === 'open'
                    ? 'Open'
                    : tab === 'mine'
                    ? 'Mine'
                    : 'Unassigned'}
                </button>
              ))}
            </div>
          </div>

          <div className="flex-1 overflow-y-auto">
            {filteredConversations.length === 0 ? (
              <div className="p-8 text-center text-sm text-slate-500">
                No conversations in this view yet.
              </div>
            ) : (
              filteredConversations.map((conv) => (
                <button
                  key={conv.contact}
                  type="button"
                  onClick={() => setSelectedContact(conv.contact)}
                  className={`flex w-full flex-col gap-1 border-b border-slate-100 px-3.5 py-3 text-left transition cursor-pointer ${
                    selectedContact === conv.contact
                      ? 'bg-blue-50/80'
                      : 'bg-white hover:bg-slate-50'
                  }`}
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="text-sm font-semibold text-slate-900">{conv.contact}</span>
                    <span className="text-[11px] text-slate-400">{formatTime(conv.updatedAt)}</span>
                  </div>
                  <div className="truncate text-xs text-slate-500">
                    {conv.lastMessage || 'No messages yet'}
                  </div>
                  <div className="flex items-center gap-1.5 text-[11px] text-slate-400">
                    <span className={conv.status === 'open' ? 'text-emerald-600 font-medium' : ''}>
                      {conv.status}
                    </span>
                    <span>·</span>
                    <span>{conv.assignee ? `Assigned: ${conv.assignee}` : 'Unassigned'}</span>
                  </div>
                </button>
              ))
            )}
            {hasMore && (
              <div className="p-3 text-center">
                <button
                  type="button"
                  onClick={handleLoadMore}
                  className="rounded-md border border-slate-200 bg-white px-3 py-1 text-xs font-medium text-slate-700 hover:bg-slate-50 cursor-pointer"
                >
                  Load more
                </button>
              </div>
            )}
          </div>
        </aside>

        <main className="flex min-h-0 flex-col bg-slate-50">
          {!selectedContact ? (
            <div className="grid flex-1 place-items-center p-6 text-center text-slate-500">
              <div>
                <strong className="block text-sm font-semibold text-slate-700">
                  Select a conversation
                </strong>
                <p className="mt-1 text-xs">
                  Incoming customer messages appear automatically in real time.
                </p>
              </div>
            </div>
          ) : (
            <>
              <div className="flex items-center justify-between gap-3 border-b border-slate-200 bg-white px-5 py-3">
                <div>
                  <strong className="text-base font-semibold text-slate-900">
                    {selectedContact}
                  </strong>
                  <div className="mt-0.5 text-xs text-slate-500">
                    {activeConversation?.assignee
                      ? `Held by ${activeConversation.assignee}`
                      : 'Unassigned'}
                    {' · '}
                    Status: {activeConversation?.status ?? 'open'}
                  </div>
                </div>
                <div className="flex items-center gap-2">
                  <button
                    type="button"
                    disabled={actionBusy || activeConversation?.assignee === user.sub}
                    onClick={handleClaim}
                    className="rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 transition hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
                  >
                    {activeConversation?.assignee === user.sub ? 'Claimed by you' : 'Claim'}
                  </button>
                  {activeConversation && (
                    <button
                      type="button"
                      disabled={actionBusy}
                      onClick={handleToggleStatus}
                      className="rounded-lg border border-slate-200 bg-white px-3 py-1.5 text-xs font-medium text-slate-700 transition hover:bg-slate-50 disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
                    >
                      {activeConversation.status === 'open' ? 'Close' : 'Reopen'}
                    </button>
                  )}
                </div>
              </div>

              <div className="flex flex-1 flex-col gap-2.5 overflow-y-auto p-5">
                {threadLoading && messages.length === 0 ? (
                  <div className="grid flex-1 place-items-center text-sm text-slate-500">
                    Loading messages…
                  </div>
                ) : messages.length === 0 ? (
                  <div className="grid flex-1 place-items-center text-sm text-slate-500">
                    No messages yet. Send a reply below.
                  </div>
                ) : (
                  messages.map((msg) => (
                    <div
                      key={msg.id}
                      className={`flex max-w-[70%] flex-col ${
                        msg.direction === 'outbound'
                          ? 'self-end items-end'
                          : 'self-start items-start'
                      }`}
                    >
                      <div
                        className={`rounded-xl px-3.5 py-2.5 text-sm leading-relaxed whitespace-pre-wrap break-words ${
                          msg.direction === 'outbound'
                            ? 'bg-blue-600 text-white'
                            : 'border border-slate-200 bg-white text-slate-900'
                        }`}
                      >
                        {msg.text}
                      </div>
                      <div className="mt-1 flex items-center gap-1.5 text-[11px] text-slate-400">
                        <span>{formatTime(msg.timestamp)}</span>
                        {msg.direction === 'outbound' && msg.status && (
                          <span className={deliveryStatusBadge(msg.status)}>{msg.status}</span>
                        )}
                      </div>
                    </div>
                  ))
                )}
                <div ref={threadEndRef} />
              </div>

              <div className="flex items-end gap-2.5 border-t border-slate-200 bg-white px-4 py-3">
                <textarea
                  placeholder={`Reply to ${selectedContact}… (Enter to send)`}
                  value={replyText}
                  onChange={(e) => setReplyText(e.target.value)}
                  onKeyDown={(e) => {
                    if (e.key === 'Enter' && !e.shiftKey) {
                      e.preventDefault();
                      void handleSendReply();
                    }
                  }}
                  className="max-h-36 min-h-11 flex-1 resize-none rounded-lg border border-slate-200 px-3 py-2 text-sm text-slate-900 focus:border-blue-500 focus:outline-none"
                />
                <button
                  type="button"
                  disabled={sending || !replyText.trim()}
                  onClick={() => void handleSendReply()}
                  className="rounded-lg bg-blue-600 px-4 py-2.5 text-sm font-medium text-white transition hover:bg-blue-700 disabled:cursor-not-allowed disabled:opacity-50 cursor-pointer"
                >
                  {sending ? 'Sending…' : 'Send'}
                </button>
              </div>
            </>
          )}
        </main>
      </div>
    </div>
  );
}
