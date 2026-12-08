# refresh-materialized-view

AWS Lambda (Node.js 24) that refreshes PostgreSQL materialized views when messages arrive on an SQS queue.

## Overview

Trigger function enqueue_akuo_change send messages to **`APMRefreshmaterializedQueue-{stage}`** when data changes. This function:

1. Tries to acquire a Postgres **session advisory lock** (only one refresh at a time).
2. If the lock is not available, exits successfully so SQS deletes the message (another invocation is already refreshing).
3. Records **`current_timestamp`**, then refreshes materialized views (`vwplan_book`, `vwmpublishedbibles`, `vwmpublished`, `vwmpublishedgroups`).
4. Before refreshing **`vwmpublished`**, snapshots its keys into **`vwmpublished_snapshot`**. After refresh, records summarized deletions in **`vwmpublished_deleted`** (rolled up to bid/book/movement/section when an entire parent is gone).
5. Checks **`mviewchangerequest`** for rows with **`datecreated`** after that timestamp.
6. Releases the lock, then enqueues a follow-up SQS message (30s delay) if new change requests arrived during the refresh.

SQS is configured to batch up to **10 messages** with a **20 second** batching window, so a burst of signals typically triggers **one** Lambda invocation and **one** refresh.

Lambda **`reservedConcurrency`** is set in `serverless.yml` (currently `2`). Only one refresh runs at a time because of the Postgres advisory lock; extra invocations skip and their SQS messages are removed.

Follow-up messages write back to the same queue that triggers this Lambda. That is intentional, so **`recursiveLoop: Allow`** is set in `serverless.yml` (AWS otherwise stops the function after ~16 self-triggers — common on fast refreshes in lower environments).

## Prerequisites

- Node.js 18+ (Node 20+ recommended)
- AWS credentials with permission to deploy Lambda, IAM, and use the target SQS queue
- [Serverless Framework v4](https://www.serverless.com/) (installed locally via `npm install`)
- An existing SQS queue per stage: `APMRefreshmaterializedQueue-dev`, `-qa`, `-prod`
- PostgreSQL with tables `mviewrefresh`, `mviewchangerequest`, and (after running DDL) `vwmpublished_snapshot`, `vwmpublished_deleted`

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

## Database setup

Run [`sql/vwmpublished_deleted.sql`](sql/vwmpublished_deleted.sql) in each environment before deploying deletion tracking:

- **`vwmpublished_snapshot`** — ephemeral staging of `vwmpublished` keys per refresh (cleared after each run)
- **`vwmpublished_deleted`** — permanent audit of summarized deletions (passages and rollups)

**Rollup semantics** in `vwmpublished_deleted` (NULLs indicate level). Each row also has **`visibility`**: `public`, `beta`, or `obthelps` — the channel that lost the content.

| Row shape | Meaning |
|-----------|---------|
| `(bid, NULL book/bookid/chapter/movement/section/passage, visibility)` | Entire bid gone from that channel |
| `(bid, book, bookid, NULL chapter/movement/section/passage, visibility)` | Entire book gone from that channel |
| `(bid, book, bookid, chapter, NULL movement/section/passage, visibility)` | Entire chapter gone from that channel (no passages left covering it) |
| `(bid, book, bookid, NULL chapter, movementid, NULL section/passage, visibility)` | Entire movement gone — `movementid` set; `sectionid`, `passageid`, `passagetype` NULL |
| `(bid, book, bookid, NULL chapter, movementid, sectionid, NULL passage, visibility)` | Entire section gone — `movementid`, `sectionid` set; `passageid`, `passagetype` NULL |
| `(bid, book, bookid, chapter, movementid, sectionid, passageid, passagetype, visibility)` | Single passage gone — all ids set (`chapter` from snapshot when `startchapter = endchapter`, else NULL) |

**Chapter rollups** use `startchapter`/`endchapter` from the snapshot (expanded per chapter number). Chapter is **not** part of the passage key for matching snapshot ↔ view. Passage rows store `chapter` for context when the snapshot row is single-chapter. A chapter rollup row is added when no refreshed row in that channel still covers that chapter. Query chapter removals with `WHERE chapter IS NOT NULL AND movementid IS NULL AND passageid IS NULL`.

**Visibility channels** (a row can generate deletions in more than one channel per refresh):

| Channel | Visible when | Deleted when |
|---------|----------------|--------------|
| `public` | `ispublic` | Was public and no longer is (row gone or flag off) |
| `beta` | `isbeta OR ispublic` | Was in beta and no longer is — public→beta-only is **not** a beta deletion |
| `obthelps` | `isobthelps` | Was in obthelps and no longer is (independent of public/beta) |

Only **deletions** are detected (not inserts or updates). After each refresh, rows in **`vwmpublished_deleted`** are **removed** when the corresponding entity is visible again in that channel.

**Snapshot chapters:** `startchapter` and `endchapter` are stored for chapter rollup detection only. They are not part of the passage key.

**Nullable keys:** `bookid` and `movementid` may be NULL in `vwmpublished`. The snapshot stores `COALESCE(bookid/movementid, 0)`; `vwmpublished_deleted` stores NULL again via `NULLIF(..., 0)`. Book rollup uses `book IS NOT NULL`; bid rollup uses `book IS NULL`. Movement-level rollup is skipped when `movementid` is NULL.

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

## Failure handling and alarms

A problem with deletion tracking never blocks the refresh itself:

- If rows in `vwmpublished` collide on the `vwmpublished_snapshot` primary key, the extra rows are skipped and a `SNAPSHOT_DUPLICATES` warning is logged. Deletions for those rows may be missed.
- If the snapshot fails for any other reason, `SNAPSHOT_FAILED` is logged, the views are still refreshed, and deletion recording is skipped for that run.

`serverless.yml` creates two CloudWatch alarms per stage: `refresh-materialized-view-{stage}-errors` (3+ Lambda errors in 15 minutes) and `refresh-materialized-view-{stage}-snapshot-problems` (any `SNAPSHOT_*` log line in an hour). To be notified, set `ALARM_TOPIC_ARN` to an SNS topic ARN before deploying:

```powershell
$env:ALARM_TOPIC_ARN = "arn:aws:sns:us-east-1:<account>:<topic>"
npm run deployprod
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
handler.ts                    Lambda source
sql/vwmpublished_deleted.sql  DDL for snapshot + deleted tables
serverless.yml                Serverless service definition
serverless.env.yml            Stage env vars (not committed)
package.json                  Dependencies and deploy scripts
tsconfig.json                 TypeScript config
```
