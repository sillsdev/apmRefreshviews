# refresh-materialized-view

AWS Lambda (Node.js 24) that refreshes PostgreSQL materialized views when messages arrive on an SQS queue.

## Overview

Trigger function enqueue_akuo_change send messages to **`APMRefreshmaterializedQueue-{stage}`** when data changes. This function:

1. Tries to acquire a Postgres **session advisory lock** (only one refresh at a time).
2. If the lock is not available, exits successfully so SQS deletes the message (another invocation is already refreshing).
3. Records **`current_timestamp`**, then runs **`SELECT refreshmaterialized()`**.
4. Checks **`mviewchangerequest`** for rows with **`datecreated`** after that timestamp.
5. Releases the lock, then enqueues a follow-up SQS message if new change requests arrived during the refresh.

SQS is configured to batch up to **10 messages** with a **20 second** batching window, so a burst of signals typically triggers **one** Lambda invocation and **one** refresh.

Lambda **`reservedConcurrency`** is set in `serverless.yml` (currently `2`). Only one refresh runs at a time because of the Postgres advisory lock; extra invocations skip and their SQS messages are removed.

## Prerequisites

- Node.js 18+ (Node 20+ recommended)
- AWS credentials with permission to deploy Lambda, IAM, and use the target SQS queue
- [Serverless Framework v4](https://www.serverless.com/) (installed locally via `npm install`)
- An existing SQS queue per stage: `APMRefreshmaterializedQueue-dev`, `-qa`, `-prod`
- PostgreSQL with `refreshmaterialized()` and table `mviewchangerequest`

### Queue settings

Set the queue **visibility timeout** to at least **900 seconds** (match the Lambda timeout). If it is shorter than a refresh duration, messages can reappear while a refresh is still running and cause duplicate invocations.

## Configuration

Copy or create **`serverless.env.yml`** (gitignored) with per-stage Postgres settings:

```yaml
dev:
  PGHOST: your-host
  PGPORT: "5432"
  PGUSER: your-user
  PGPASSWORD: your-password
  PGDATABASE: your-database
  PGSSL: "true"
```

Repeat for `qa` and `prod`.

Project **`.npmrc`** sets `node-options=--use-system-ca` for corporate SSL environments.

## Setup

```powershell
npm install
npm run build
```

## Deploy

```powershell
npm run deploydev
npm run deployqa
npm run deployprod
```

Each deploy script runs `tsc` then Serverless deploy for the given stage.

If deploy fails with a missing `serverless` module or corrupt `node_modules`:

```powershell
Remove-Item -Recurse -Force node_modules
npm install
```

## Handler

- **Entry:** `handler.ts` → compiled to `dist/handler.js`
- **Export:** `refreshMaterialized`
- **Advisory lock key:** `0x41504d52` (`APMR`)

## Useful operations

**Release a stuck advisory lock** (if Lambda timed out before unlock):

```sql
SELECT pg_terminate_backend(l.pid)
FROM pg_locks l
WHERE l.locktype = 'advisory'
  AND l.classid = 0
  AND l.objid = 1096045906;
```

Review `pg_stat_activity` before terminating backends.

**Purge a backed-up queue** (drops all pending messages):

```powershell
aws sqs purge-queue --queue-url <url>
```

## Project layout

```
handler.ts           Lambda source
serverless.yml       Serverless service definition
serverless.env.yml   Stage env vars (not committed)
package.json         Dependencies and deploy scripts
tsconfig.json        TypeScript config
```
