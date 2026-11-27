# Switchboard

A multi-tenant shared team inbox built with **Node.js 22 + Express + TypeScript** (`scaffold/server`), **MongoDB**, **Redis**, and **React + Vite + Tailwind CSS v4** (`scaffold/web`).

## Prerequisites

- **Node.js** `>= 22`
- **Docker** (with Compose) for MongoDB, Redis, Pigeon, Mock IdP, and Paybox — or `npm run mocks` if running MongoDB/Redis locally

## Clean-Clone Setup

```bash
# 1. Start MongoDB, Redis, and mock providers (Pigeon :4010, IdP :4020, Paybox :4030)
npm run up
npm run doctor

# 2. Install backend and frontend dependencies
npm run scaffold:install
```

No `.env` file is required for local defaults (`scaffold/server/src/config.ts` falls back to the values in `.env.example` and loads `.env` if present).

## Running the App

```bash
# Terminal 1: API & WebSocket server on http://localhost:4000
npm run scaffold:server

# Terminal 2: React inbox app on http://localhost:5173 (proxies /api, /auth, /ws, /healthz to :4000)
npm run scaffold:web
```

Open `http://localhost:5173` and click **Sign in with Switchboard IdP** to authenticate via OIDC + PKCE (`S256`) using any test user (e.g., `u_ben`, `u_asha`, `u_chloe`, `u_dev`, `u_eli`).

## Verification & Checks

Stop any manual dev server on `:4000` before running the check harness:

```bash
# Typecheck & production build
npm --prefix scaffold/server run typecheck
npm --prefix scaffold/web run typecheck
npm --prefix scaffold/web run build

# Backend unit/integration tests (requires MongoDB & Redis running)
npm --prefix scaffold/server test

# Level 1 automated harness check
npm run check

# Individual levels (e.g. Level 5)
node harness/check.js --levels 5

# Full check (Levels 1, 2, 3, and 5; writes CHECK_REPORT.json; Linux/devcontainer recommended)
npm run check:full
```

> **Windows note:** `harness/check.js` spawns `sh -c ...` and uses `process.kill(-pid, 'SIGKILL')`. Run with Git's `bin` directory (`sh.exe`) on `PATH` for Level 1/5, and run `npm run check:full` in Linux/Docker/WSL2 so POSIX process-group `SIGKILL` works for Levels 2 and 3.

## `switchboard.json`

```json
{
  "install": "npm run scaffold:install",
  "start": "npm --prefix scaffold/server start",
  "health": "/healthz"
}
```
