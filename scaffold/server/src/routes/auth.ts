import crypto from 'node:crypto';
import { type NextFunction, type Request, type Response, Router } from 'express';
import { config } from '../config.js';
import type { WorkspaceMembership } from '../db.js';
import { consumeOidcTx, saveOidcTx } from '../redis.js';
import {
  createSession,
  destroySession,
  parseCookies,
  SESSION_COOKIE_NAME,
  SESSION_TTL_SEC,
} from '../services/session.js';

const OIDC_COOKIE_NAME = 'sb_oidc';

interface OidcDiscovery {
  issuer: string;
  authorization_endpoint: string;
  token_endpoint: string;
  userinfo_endpoint?: string;
  jwks_uri: string;
}

interface JwkEntry extends crypto.JsonWebKey {
  kid?: string;
  use?: string;
  alg?: string;
}

let cachedDiscovery: OidcDiscovery | undefined;
let cachedJwks: Map<string, crypto.KeyObject> = new Map();

async function getOidcDiscovery(): Promise<OidcDiscovery> {
  if (cachedDiscovery) return cachedDiscovery;
  const res = await fetch(`${config.oidc.issuer}/.well-known/openid-configuration`, {
    signal: AbortSignal.timeout(5000),
  });
  if (!res.ok) {
    throw new Error(`OIDC discovery failed with HTTP ${res.status}`);
  }
  const doc = (await res.json()) as OidcDiscovery;
  cachedDiscovery = doc;
  return doc;
}

async function fetchJwks(jwksUri: string): Promise<Map<string, crypto.KeyObject>> {
  const res = await fetch(jwksUri, { signal: AbortSignal.timeout(5000) });
  if (!res.ok) {
    throw new Error(`JWKS fetch failed with HTTP ${res.status}`);
  }
  const body = (await res.json()) as { keys?: JwkEntry[] };
  const map = new Map<string, crypto.KeyObject>();
  for (const jwk of body.keys ?? []) {
    if (!jwk.kid) continue;
    try {
      map.set(jwk.kid, crypto.createPublicKey({ key: jwk, format: 'jwk' }));
    } catch {
      // skip invalid/unsupported key
    }
  }
  cachedJwks = map;
  return map;
}

async function getSigningKey(jwksUri: string, kid: string): Promise<crypto.KeyObject | null> {
  let key = cachedJwks.get(kid);
  if (key) return key;
  await fetchJwks(jwksUri);
  key = cachedJwks.get(kid);
  return key ?? null;
}

function normalizeWorkspaces(raw: unknown): WorkspaceMembership[] {
  if (!Array.isArray(raw)) return [];
  const out: WorkspaceMembership[] = [];
  for (const item of raw) {
    if (
      item &&
      typeof item === 'object' &&
      typeof (item as { id?: unknown }).id === 'string' &&
      typeof (item as { role?: unknown }).role === 'string'
    ) {
      out.push({
        id: (item as { id: string }).id,
        role: (item as { role: string }).role,
      });
    }
  }
  return out;
}

async function verifyIdToken(
  idToken: string,
  discovery: OidcDiscovery,
  expectedNonce: string
): Promise<Record<string, unknown>> {
  const parts = idToken.split('.');
  if (parts.length !== 3) {
    throw new Error('malformed id_token');
  }
  const [headerB64, payloadB64, sigB64] = parts;
  const header = JSON.parse(Buffer.from(headerB64, 'base64url').toString('utf8')) as {
    alg?: string;
    kid?: string;
  };
  if (header.alg !== 'RS256' || !header.kid) {
    throw new Error('unsupported id_token alg or missing kid');
  }

  const publicKey = await getSigningKey(discovery.jwks_uri, header.kid);
  if (!publicKey) {
    throw new Error('unknown signing key');
  }

  const validSig = crypto.verify(
    'RSA-SHA256',
    Buffer.from(`${headerB64}.${payloadB64}`),
    publicKey,
    Buffer.from(sigB64, 'base64url')
  );
  if (!validSig) {
    throw new Error('invalid id_token signature');
  }

  const claims = JSON.parse(Buffer.from(payloadB64, 'base64url').toString('utf8')) as Record<
    string,
    unknown
  >;
  const nowSec = Math.floor(Date.now() / 1000);
  const iss = claims.iss;
  if (iss !== discovery.issuer && iss !== config.oidc.issuer) {
    throw new Error('invalid id_token issuer');
  }

  const aud = claims.aud;
  const audValid = Array.isArray(aud)
    ? aud.includes(config.oidc.clientId)
    : aud === config.oidc.clientId;
  if (!audValid) {
    throw new Error('invalid id_token audience');
  }

  if (typeof claims.exp !== 'number' || claims.exp <= nowSec) {
    throw new Error('expired id_token');
  }
  if (typeof claims.iat === 'number' && claims.iat > nowSec + 60) {
    throw new Error('id_token issued in future');
  }
  if (claims.nonce !== expectedNonce) {
    throw new Error('invalid id_token nonce');
  }
  if (typeof claims.sub !== 'string' || !claims.sub) {
    throw new Error('missing id_token sub');
  }

  return claims;
}

export function createAuthRouter(): Router {
  const router = Router();

  router.get('/login', async (_req: Request, res: Response, next: NextFunction) => {
    try {
      const discovery = await getOidcDiscovery();
      const state = crypto.randomBytes(16).toString('base64url');
      const nonce = crypto.randomBytes(16).toString('base64url');
      const codeVerifier = crypto.randomBytes(32).toString('base64url');
      const codeChallenge = crypto.createHash('sha256').update(codeVerifier).digest('base64url');
      const cookieToken = crypto.randomBytes(16).toString('base64url');

      await saveOidcTx(state, { codeVerifier, nonce, cookieToken });

      res.cookie(OIDC_COOKIE_NAME, cookieToken, {
        httpOnly: true,
        sameSite: 'lax',
        path: '/',
        maxAge: 600_000,
      });

      const authUrl = new URL(discovery.authorization_endpoint);
      authUrl.searchParams.set('response_type', 'code');
      authUrl.searchParams.set('client_id', config.oidc.clientId);
      authUrl.searchParams.set('redirect_uri', config.oidc.redirectUri);
      authUrl.searchParams.set('scope', 'openid profile email');
      authUrl.searchParams.set('state', state);
      authUrl.searchParams.set('nonce', nonce);
      authUrl.searchParams.set('code_challenge', codeChallenge);
      authUrl.searchParams.set('code_challenge_method', 'S256');

      res.redirect(302, authUrl.toString());
    } catch (err) {
      next(err);
    }
  });

  router.get('/callback', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const code = typeof req.query.code === 'string' ? req.query.code : '';
      const state = typeof req.query.state === 'string' ? req.query.state : '';
      const errParam = typeof req.query.error === 'string' ? req.query.error : '';

      if (errParam) {
        res.status(400).json({ error: errParam });
        return;
      }
      if (!code || !state) {
        res.status(400).json({ error: 'missing code or state' });
        return;
      }

      const tx = await consumeOidcTx(state);
      const cookies = parseCookies(req.headers.cookie);
      const oidcCookie = cookies[OIDC_COOKIE_NAME] ?? '';

      const cookieMatches =
        tx !== null &&
        oidcCookie.length === tx.cookieToken.length &&
        crypto.timingSafeEqual(Buffer.from(oidcCookie), Buffer.from(tx.cookieToken));

      if (!tx || !cookieMatches) {
        res.status(401).json({ error: 'invalid or expired login state' });
        return;
      }

      const discovery = await getOidcDiscovery();
      const form = new URLSearchParams({
        grant_type: 'authorization_code',
        code,
        redirect_uri: config.oidc.redirectUri,
        client_id: config.oidc.clientId,
        client_secret: config.oidc.clientSecret,
        code_verifier: tx.codeVerifier,
      });

      const tokenRes = await fetch(discovery.token_endpoint, {
        method: 'POST',
        headers: { 'content-type': 'application/x-www-form-urlencoded' },
        body: form.toString(),
        signal: AbortSignal.timeout(5000),
      });

      if (!tokenRes.ok) {
        res.status(401).json({ error: 'token exchange failed' });
        return;
      }

      const tokenBody = (await tokenRes.json()) as {
        id_token?: string;
        access_token?: string;
      };
      if (typeof tokenBody.id_token !== 'string') {
        res.status(401).json({ error: 'missing id_token' });
        return;
      }

      const claims = await verifyIdToken(tokenBody.id_token, discovery, tx.nonce);
      let workspaces = normalizeWorkspaces(claims.workspaces);

      if (workspaces.length === 0 && discovery.userinfo_endpoint && tokenBody.access_token) {
        const uiRes = await fetch(discovery.userinfo_endpoint, {
          headers: { authorization: `Bearer ${tokenBody.access_token}` },
          signal: AbortSignal.timeout(5000),
        }).catch(() => null);
        if (uiRes?.ok) {
          const ui = (await uiRes.json().catch(() => ({}))) as { workspaces?: unknown };
          workspaces = normalizeWorkspaces(ui.workspaces);
        }
      }

      const sid = await createSession({
        sub: String(claims.sub),
        name: typeof claims.name === 'string' ? claims.name : undefined,
        email: typeof claims.email === 'string' ? claims.email : undefined,
        workspaces,
      });

      res.clearCookie(OIDC_COOKIE_NAME, { path: '/' });
      res.cookie(SESSION_COOKIE_NAME, sid, {
        httpOnly: true,
        sameSite: 'lax',
        path: '/',
        maxAge: SESSION_TTL_SEC * 1000,
      });

      res.redirect(302, config.webOrigin);
    } catch (err) {
      next(err);
    }
  });

  router.post('/logout', async (req: Request, res: Response, next: NextFunction) => {
    try {
      const cookies = parseCookies(req.headers.cookie);
      const sid = cookies[SESSION_COOKIE_NAME];
      if (sid) {
        await destroySession(sid);
      }
      res.clearCookie(SESSION_COOKIE_NAME, { path: '/' });
      res.status(200).json({ ok: true });
    } catch (err) {
      next(err);
    }
  });

  return router;
}
