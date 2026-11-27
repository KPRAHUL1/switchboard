import crypto from 'node:crypto';
import type { NextFunction, Request, Response } from 'express';
import { getCollections, type WorkspaceMembership } from '../db.js';
import { cacheSession, deleteCachedSession, getCachedSession } from '../redis.js';

export const SESSION_COOKIE_NAME = 'sb_session';
export const SESSION_TTL_SEC = 86_400; // 24 hours

export interface AuthenticatedUser {
  sid: string;
  sub: string;
  name?: string;
  email?: string;
  workspaces: WorkspaceMembership[];
}

declare global {
  namespace Express {
    interface Request {
      user?: AuthenticatedUser;
    }
  }
}

/**
 * Parses an HTTP Cookie header string into a key-value map.
 */
export function parseCookies(headerValue: string | undefined): Record<string, string> {
  const cookies: Record<string, string> = {};
  if (!headerValue) return cookies;
  for (const part of headerValue.split(';')) {
    const eqIdx = part.indexOf('=');
    if (eqIdx <= 0) continue;
    const key = part.slice(0, eqIdx).trim();
    const rawVal = part.slice(eqIdx + 1).trim();
    try {
      cookies[key] = decodeURIComponent(rawVal);
    } catch {
      cookies[key] = rawVal;
    }
  }
  return cookies;
}

/**
 * Creates a durable login session in MongoDB and caches it in Redis.
 */
export async function createSession(params: {
  sub: string;
  name?: string;
  email?: string;
  workspaces: WorkspaceMembership[];
}): Promise<string> {
  const sid = crypto.randomBytes(32).toString('base64url');
  const now = new Date();
  const expiresAt = new Date(now.getTime() + SESSION_TTL_SEC * 1000);

  const { sessions } = await getCollections();
  await sessions.insertOne({
    _id: sid,
    sub: params.sub,
    name: params.name,
    email: params.email,
    workspaces: params.workspaces,
    createdAt: now,
    expiresAt,
  });

  await cacheSession(
    sid,
    {
      sub: params.sub,
      name: params.name,
      email: params.email,
      workspaces: params.workspaces,
      expiresAtMs: expiresAt.getTime(),
    },
    SESSION_TTL_SEC
  );

  return sid;
}

/**
 * Loads an active session from Redis cache or MongoDB.
 */
export async function getSessionFromCookieHeader(
  cookieHeader: string | undefined
): Promise<AuthenticatedUser | null> {
  const cookies = parseCookies(cookieHeader);
  const sid = cookies[SESSION_COOKIE_NAME];
  if (!sid || sid.length < 16) return null;

  const nowMs = Date.now();
  const cached = await getCachedSession(sid);
  if (cached) {
    if (cached.expiresAtMs <= nowMs) return null;
    return {
      sid,
      sub: cached.sub,
      name: cached.name,
      email: cached.email,
      workspaces: cached.workspaces,
    };
  }

  const { sessions } = await getCollections();
  const doc = await sessions.findOne({ _id: sid });
  if (!doc || doc.expiresAt.getTime() <= nowMs) {
    return null;
  }

  const remainingSec = Math.max(1, Math.floor((doc.expiresAt.getTime() - nowMs) / 1000));
  await cacheSession(
    sid,
    {
      sub: doc.sub,
      name: doc.name,
      email: doc.email,
      workspaces: doc.workspaces,
      expiresAtMs: doc.expiresAt.getTime(),
    },
    remainingSec
  );

  return {
    sid,
    sub: doc.sub,
    name: doc.name,
    email: doc.email,
    workspaces: doc.workspaces,
  };
}

export async function destroySession(sid: string): Promise<void> {
  const { sessions } = await getCollections();
  await Promise.all([sessions.deleteOne({ _id: sid }), deleteCachedSession(sid)]);
}

export function getWorkspaceRole(user: AuthenticatedUser, workspace: string): string | null {
  const membership = user.workspaces.find((w) => w.id === workspace);
  return membership ? membership.role : null;
}

/**
 * Express middleware requiring an authenticated session cookie.
 */
export async function requireSession(req: Request, res: Response, next: NextFunction): Promise<void> {
  try {
    const user = await getSessionFromCookieHeader(req.headers.cookie);
    if (!user) {
      res.status(401).json({ error: 'unauthorized' });
      return;
    }
    req.user = user;
    next();
  } catch (err) {
    next(err);
  }
}
