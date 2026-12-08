import {
  SQSClient,
  SendMessageCommand,
} from "@aws-sdk/client-sqs";
import { Client } from "pg";
import type { SQSEvent, SQSHandler } from "aws-lambda";

/** Session advisory lock for refreshmaterialized(); must not collide with other locks in this DB. */
const REFRESH_MATERIALIZED_ADVISORY_LOCK_KEY = 0x41504d52; // 'APMR'

const POST_LOCK_SETTLE_MS = 5000;

/** Delay before a follow-up SQS message becomes visible (avoids tight self-trigger chains on fast refreshes). */
const FOLLOW_UP_DELAY_SECONDS = 30;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
const VWMPUBLISHED_VIEW = "vwmpublished";
const VWMPUBLISHED_GROUPS_VIEW = "vwmpublishedgroups";

const MATERIALIZED_VIEWS = [
  "vwplan_book",
  "vwmpublishedbibles",
  VWMPUBLISHED_VIEW,
  VWMPUBLISHED_GROUPS_VIEW,
] as const;



/** Snapshot row was visible in this channel before refresh. */
const VW_SNAPSHOT_WAS_VISIBLE = (s: string, channel: string) => `(
  (${channel} = 'public' AND ${s}.ispublic = true)
  OR (${channel} = 'beta' AND (${s}.isbeta = true OR ${s}.ispublic = true))
  OR (${channel} = 'obthelps' AND ${s}.isobthelps = true)
)`;

/** View row is visible in this channel after refresh. */
const VW_VIEW_IS_VISIBLE = (v: string, channel: string) => `(
  (${channel} = 'public' AND ${v}.ispublic)
  OR (${channel} = 'beta' AND (${v}.isbeta OR ${v}.ispublic))
  OR (${channel} = 'obthelps' AND ${v}.isobthelps)
)`;

/** View row in this channel covers chapter number ch (inclusive range). */
const VW_VIEW_COVERS_CHAPTER = (v: string, ch: string) => `
  COALESCE(${v}.startchapter, 0) <= ${ch}
  AND COALESCE(${v}.endchapter, 0) >= ${ch}
  AND (COALESCE(${v}.startchapter, 0) <> 0 OR COALESCE(${v}.endchapter, 0) <> 0)
`;

const VW_KEY_MATCH_V_S = `
  v.bid = s.bid
  AND COALESCE(v.book, '') = COALESCE(s.book, '')
  AND COALESCE(v.bookid, 0) = COALESCE(s.bookid, 0)
  AND COALESCE(v.movementid, 0) = COALESCE(s.movementid, 0)
  AND v.sectionid = s.sectionid
  AND v.passageid = s.passageid
  AND COALESCE(v.passagetype, '') = COALESCE(s.passagetype, '')
`;

const VW_KEY_MATCH_V_D = `
  v.bid = d.bid
  AND COALESCE(v.book, '') = COALESCE(d.book, '')
  AND COALESCE(v.bookid, 0) = COALESCE(d.bookid, 0)
  AND COALESCE(v.movementid, 0) = COALESCE(d.movementid, 0)
  AND v.sectionid = d.sectionid
  AND v.passageid = d.passageid
  AND COALESCE(v.passagetype, '') = COALESCE(d.passagetype, '')
`;

const VW_BOOK_PARENT_MATCH = (parent: string) => `
  ${parent}.bid = d.bid
  AND COALESCE(${parent}.book, '') = COALESCE(d.book, '')
  AND COALESCE(${parent}.bookid, 0) = COALESCE(d.bookid, 0)
  AND ${parent}.visibility = d.visibility
`;

/** Snapshot single-chapter number for informational chapter on deleted rows (NULL when span or unset). */
const VW_SNAPSHOT_CHAPTER = (s: string) =>
  `NULLIF(CASE WHEN ${s}.startchapter = ${s}.endchapter THEN ${s}.startchapter END, 0)`;

/** Deleted chapter rollup covers this leaf passage (chapter column or snapshot span). */
const VW_DELETED_CHAPTER_COVERS_LEAF = (ch: string) => `
  ${ch}.bid = d.bid
  AND COALESCE(${ch}.book, '') = COALESCE(d.book, '')
  AND COALESCE(${ch}.bookid, 0) = COALESCE(d.bookid, 0)
  AND ${ch}.visibility = d.visibility
  AND (
    (d.chapter IS NOT NULL AND ${ch}.chapter = d.chapter)
    OR (
      d.chapter IS NULL
      AND EXISTS (
        SELECT 1 FROM vwmpublished_snapshot s
        WHERE s.refresh_id = $1
          AND s.bid = d.bid
          AND COALESCE(s.book, '') = COALESCE(d.book, '')
          AND COALESCE(s.bookid, 0) = COALESCE(d.bookid, 0)
          AND COALESCE(s.movementid, 0) = COALESCE(d.movementid, 0)
          AND s.sectionid = d.sectionid
          AND s.passageid = d.passageid
          AND COALESCE(s.passagetype, '') = COALESCE(d.passagetype, '')
          AND ${ch}.chapter >= COALESCE(NULLIF(s.startchapter, 0), 0)
          AND ${ch}.chapter <= COALESCE(NULLIF(s.endchapter, 0), 0)
      )
    )
  )
`;

const VW_MOVEMENT_PARENT_MATCH = (parent: string) => `
  ${VW_BOOK_PARENT_MATCH(parent)}
  AND COALESCE(${parent}.movementid, 0) = COALESCE(d.movementid, 0)
`;

const VW_SECTION_PARENT_MATCH = (parent: string) => `
  ${VW_MOVEMENT_PARENT_MATCH(parent)}
  AND ${parent}.sectionid = d.sectionid
`;

/**
 * Copies vwmpublished into the snapshot. Rows that collide on the snapshot primary key are skipped
 * (ON CONFLICT DO NOTHING) instead of failing the insert: a duplicate in vwmpublished must never
 * stop the view from being refreshed. Returns how many rows were read and how many were kept.
 */
const SNAPSHOT_VWMPUBLISHED_SQL = `
WITH src AS (
  SELECT $1::integer AS refresh_id, bid, bibleid, COALESCE(book, '') AS book, COALESCE(bookid, 0) AS bookid,
         COALESCE(startchapter, 0) AS startchapter, COALESCE(endchapter, 0) AS endchapter,
         COALESCE(movementid, 0) AS movementid, sectionid, passageid,
         COALESCE(passagetype, '') AS passagetype, ispublic, isbeta, isobthelps
  FROM vwmpublished
),
ins AS (
  INSERT INTO vwmpublished_snapshot (
    refresh_id, bid, bibleid, book, bookid, startchapter, endchapter, movementid, sectionid, passageid, passagetype,
    ispublic, isbeta, isobthelps
  )
  SELECT * FROM src
  ON CONFLICT DO NOTHING
  RETURNING 1
)
SELECT (SELECT count(*) FROM src) AS source_rows, (SELECT count(*) FROM ins) AS inserted_rows`;

/** Log markers matched by the CloudWatch metric filter in serverless.yml. */
const SNAPSHOT_DUPLICATES_MARKER = "SNAPSHOT_DUPLICATES";
const SNAPSHOT_FAILED_MARKER = "SNAPSHOT_FAILED";

const RECORD_VWMPUBLISHED_DELETIONS_SQL = `
WITH channels AS (
  SELECT unnest(ARRAY['public', 'beta', 'obthelps']::varchar[]) AS visibility
),
deleted_leaves AS (
  SELECT s.bid, s.bibleid,s.book, s.bookid, ${VW_SNAPSHOT_CHAPTER("s")} AS chapter,
         s.movementid, s.sectionid, s.passageid, s.passagetype, c.visibility
  FROM vwmpublished_snapshot s
  CROSS JOIN channels c
  WHERE s.refresh_id = $1
    AND ${VW_SNAPSHOT_WAS_VISIBLE("s", "c.visibility")}
    AND NOT EXISTS (
      SELECT 1 FROM vwmpublished v
      WHERE ${VW_KEY_MATCH_V_S}
        AND ${VW_VIEW_IS_VISIBLE("v", "c.visibility")}
    )
),
deleted_bids AS (
  SELECT DISTINCT d.bid, d.bibleid, d.visibility
  FROM deleted_leaves d
  WHERE NOT EXISTS (
    SELECT 1 FROM vwmpublished v
    WHERE v.bid = d.bid
      AND ${VW_VIEW_IS_VISIBLE("v", "d.visibility")}
  )
),
deleted_books AS (
  SELECT DISTINCT d.bid, d.bibleid, d.book, d.bookid, d.visibility
  FROM deleted_leaves d
  WHERE (COALESCE(d.book, '') <> '' OR NULLIF(d.bookid, 0) IS NOT NULL)
    AND NOT EXISTS (
      SELECT 1 FROM vwmpublished v
      WHERE v.bid = d.bid
        AND COALESCE(v.book, '') = COALESCE(d.book, '')
        AND COALESCE(v.bookid, 0) = COALESCE(d.bookid, 0)
        AND ${VW_VIEW_IS_VISIBLE("v", "d.visibility")}
    )
    AND NOT EXISTS (SELECT 1 FROM deleted_bids b WHERE b.bid = d.bid AND b.visibility = d.visibility)
),
snapshot_chapters AS (
  SELECT DISTINCT s.bid, s.bibleid, s.book, s.bookid, ch.chapter, c.visibility
  FROM vwmpublished_snapshot s
  CROSS JOIN channels c
  CROSS JOIN LATERAL generate_series(
    COALESCE(NULLIF(s.startchapter, 0), 0),
    COALESCE(NULLIF(s.endchapter, 0), 0)
  ) AS ch(chapter)
  WHERE s.refresh_id = $1
    AND NULLIF(s.startchapter, 0) IS NOT NULL
    AND NULLIF(s.endchapter, 0) IS NOT NULL
    AND ${VW_SNAPSHOT_WAS_VISIBLE("s", "c.visibility")}
),
deleted_chapters AS (
  SELECT DISTINCT sc.bid, sc.bibleid, sc.book, sc.bookid, sc.chapter, sc.visibility
  FROM snapshot_chapters sc
  WHERE NOT EXISTS (
    SELECT 1 FROM vwmpublished v
    WHERE v.bid = sc.bid
      AND COALESCE(v.book, '') = COALESCE(sc.book, '')
      AND COALESCE(v.bookid, 0) = COALESCE(sc.bookid, 0)
      AND ${VW_VIEW_COVERS_CHAPTER("v", "sc.chapter")}
      AND ${VW_VIEW_IS_VISIBLE("v", "sc.visibility")}
  )
  AND NOT EXISTS (SELECT 1 FROM deleted_bids b WHERE b.bid = sc.bid AND b.visibility = sc.visibility)
  AND NOT EXISTS (
    SELECT 1 FROM deleted_books bk
    WHERE bk.bid = sc.bid
      AND COALESCE(bk.book, '') = COALESCE(sc.book, '')
      AND COALESCE(bk.bookid, 0) = COALESCE(sc.bookid, 0)
      AND bk.visibility = sc.visibility
  )
),
deleted_movements AS (
  SELECT DISTINCT d.bid, d.bibleid, d.book, d.bookid, d.movementid, d.visibility
  FROM deleted_leaves d
  WHERE NULLIF(d.movementid, 0) IS NOT NULL
    AND NOT EXISTS (
      SELECT 1 FROM vwmpublished v
      WHERE v.bid = d.bid
        AND COALESCE(v.book, '') = COALESCE(d.book, '')
        AND COALESCE(v.bookid, 0) = COALESCE(d.bookid, 0)
        AND COALESCE(v.movementid, 0) = COALESCE(d.movementid, 0)
        AND ${VW_VIEW_IS_VISIBLE("v", "d.visibility")}
    )
    AND NOT EXISTS (SELECT 1 FROM deleted_bids b WHERE b.bid = d.bid AND b.visibility = d.visibility)
    AND NOT EXISTS (SELECT 1 FROM deleted_books bk WHERE ${VW_BOOK_PARENT_MATCH("bk")})
),
deleted_sections AS (
  SELECT DISTINCT d.bid, d.bibleid, d.book, d.bookid, d.movementid, d.sectionid, d.visibility
  FROM deleted_leaves d
  WHERE NOT EXISTS (
    SELECT 1 FROM vwmpublished v
    WHERE v.bid = d.bid
      AND COALESCE(v.book, '') = COALESCE(d.book, '')
      AND COALESCE(v.bookid, 0) = COALESCE(d.bookid, 0)
      AND COALESCE(v.movementid, 0) = COALESCE(d.movementid, 0)
      AND v.sectionid = d.sectionid
      AND ${VW_VIEW_IS_VISIBLE("v", "d.visibility")}
  )
  AND NOT EXISTS (SELECT 1 FROM deleted_bids b WHERE b.bid = d.bid AND b.visibility = d.visibility)
  AND NOT EXISTS (SELECT 1 FROM deleted_books bk WHERE ${VW_BOOK_PARENT_MATCH("bk")})
  AND NOT EXISTS (SELECT 1 FROM deleted_movements m WHERE ${VW_MOVEMENT_PARENT_MATCH("m")})
),
deleted_passages AS (
  SELECT DISTINCT d.bid, d.bibleid, d.book, d.bookid, d.chapter, d.movementid, d.sectionid, d.passageid, d.passagetype, d.visibility
  FROM deleted_leaves d
  WHERE NOT EXISTS (SELECT 1 FROM deleted_bids b WHERE b.bid = d.bid AND b.visibility = d.visibility)
  AND NOT EXISTS (SELECT 1 FROM deleted_books bk WHERE ${VW_BOOK_PARENT_MATCH("bk")})
  AND NOT EXISTS (SELECT 1 FROM deleted_chapters ch WHERE ${VW_DELETED_CHAPTER_COVERS_LEAF("ch")})
  AND NOT EXISTS (SELECT 1 FROM deleted_movements m WHERE ${VW_MOVEMENT_PARENT_MATCH("m")})
  AND NOT EXISTS (SELECT 1 FROM deleted_sections sec WHERE ${VW_SECTION_PARENT_MATCH("sec")})
)
INSERT INTO vwmpublished_deleted (
  refresh_id, bid, bibleid, book, bookid, chapter, movementid, sectionid, passageid, passagetype, visibility
)
SELECT $1, bid, bibleid, NULL::varchar, NULL::bigint, NULL::integer, NULL::bigint, NULL::bigint, NULL::bigint, NULL::varchar, visibility FROM deleted_bids
UNION ALL
SELECT $1, bid, bibleid, book, NULLIF(bookid, 0), NULL::integer, NULL::bigint, NULL::bigint, NULL::bigint, NULL::varchar, visibility FROM deleted_books
UNION ALL
SELECT $1, bid, bibleid, book, NULLIF(bookid, 0), chapter, NULL::bigint, NULL::bigint, NULL::bigint, NULL::varchar, visibility FROM deleted_chapters
UNION ALL
SELECT $1, bid, bibleid, book, NULLIF(bookid, 0), NULL::integer, NULLIF(movementid, 0), NULL::bigint, NULL::bigint, NULL::varchar, visibility FROM deleted_movements
UNION ALL
SELECT $1, bid, bibleid, book, NULLIF(bookid, 0), NULL::integer, NULLIF(movementid, 0), sectionid, NULL::bigint, NULL::varchar, visibility FROM deleted_sections
UNION ALL
SELECT $1, bid, bibleid, book, NULLIF(bookid, 0), chapter, NULLIF(movementid, 0), sectionid, passageid, passagetype::varchar, visibility FROM deleted_passages
`;

const CLEAR_REPUBLISHED_DELETIONS_SQL = `
DELETE FROM vwmpublished_deleted d
WHERE (
    d.passageid IS NOT NULL
    AND EXISTS (
      SELECT 1 FROM vwmpublished v
      WHERE ${VW_KEY_MATCH_V_D}
        AND ${VW_VIEW_IS_VISIBLE("v", "d.visibility")}
    )
  )
  OR (
    d.sectionid IS NOT NULL
    AND d.passageid IS NULL
    AND EXISTS (
      SELECT 1 FROM vwmpublished v
      WHERE v.bid = d.bid
        AND COALESCE(v.book, '') = COALESCE(d.book, '')
        AND COALESCE(v.bookid, 0) = COALESCE(d.bookid, 0)
        AND COALESCE(v.movementid, 0) = COALESCE(d.movementid, 0)
        AND v.sectionid = d.sectionid
        AND ${VW_VIEW_IS_VISIBLE("v", "d.visibility")}
    )
  )
  OR (
    d.movementid IS NOT NULL
    AND d.sectionid IS NULL
    AND d.passageid IS NULL
    AND EXISTS (
      SELECT 1 FROM vwmpublished v
      WHERE v.bid = d.bid
        AND COALESCE(v.book, '') = COALESCE(d.book, '')
        AND COALESCE(v.bookid, 0) = COALESCE(d.bookid, 0)
        AND COALESCE(v.movementid, 0) = COALESCE(d.movementid, 0)
        AND ${VW_VIEW_IS_VISIBLE("v", "d.visibility")}
    )
  )
  OR (
    NULLIF(d.chapter, 0) IS NOT NULL
    AND d.movementid IS NULL
    AND d.sectionid IS NULL
    AND d.passageid IS NULL
    AND EXISTS (
      SELECT 1 FROM vwmpublished v
      WHERE v.bid = d.bid
        AND COALESCE(v.book, '') = COALESCE(d.book, '')
        AND COALESCE(v.bookid, 0) = COALESCE(d.bookid, 0)
        AND ${VW_VIEW_COVERS_CHAPTER("v", "d.chapter")}
        AND ${VW_VIEW_IS_VISIBLE("v", "d.visibility")}
    )
  )
  OR (
    d.book IS NOT NULL
    AND NULLIF(d.chapter, 0) IS NULL
    AND d.movementid IS NULL
    AND d.sectionid IS NULL
    AND d.passageid IS NULL
    AND EXISTS (
      SELECT 1 FROM vwmpublished v
      WHERE v.bid = d.bid
        AND COALESCE(v.book, '') = COALESCE(d.book, '')
        AND COALESCE(v.bookid, 0) = COALESCE(d.bookid, 0)
        AND ${VW_VIEW_IS_VISIBLE("v", "d.visibility")}
    )
  )
  OR (
    d.book IS NULL
    AND NULLIF(d.bookid, 0) IS NULL
    AND NULLIF(d.chapter, 0) IS NULL
    AND d.movementid IS NULL
    AND d.sectionid IS NULL
    AND d.passageid IS NULL
    AND EXISTS (
      SELECT 1 FROM vwmpublished v
      WHERE v.bid = d.bid
        AND ${VW_VIEW_IS_VISIBLE("v", "d.visibility")}
    )
  )
`;

async function tryAdvisoryLock(client: Client): Promise<boolean> {
  const { rows } = await client.query<{ acquired: boolean }>(
    "SELECT pg_try_advisory_lock($1::bigint) AS acquired",
    [REFRESH_MATERIALIZED_ADVISORY_LOCK_KEY],
  );
  return rows[0]?.acquired === true;
}

async function releaseAdvisoryLock(client: Client): Promise<void> {
  await client.query("SELECT pg_advisory_unlock($1::bigint)", [REFRESH_MATERIALIZED_ADVISORY_LOCK_KEY]);
}

function queueUrlFromEventSourceArn(arn: string): { queueUrl: string; region: string } {
  const parts = arn.split(":");
  if (parts.length < 6 || parts[2] !== "sqs") {
    throw new Error(`Unexpected SQS eventSourceARN: ${arn}`);
  }
  const region = parts[3];
  const accountId = parts[4];
  const queueName = parts.slice(5).join(":");
  const queueUrl = `https://sqs.${region}.amazonaws.com/${accountId}/${queueName}`;
  return { queueUrl, region };
}

async function hasNewChangeRequests(client: Client, since: Date): Promise<boolean> {
  const { rows } = await client.query<{ exists: boolean }>(
    `SELECT EXISTS (
       SELECT 1 FROM mviewchangerequest WHERE datecreated > $1
     ) AS exists`,
    [since],
  );
  return rows[0]?.exists === true;
}

async function enqueueFollowUpRefresh(sqs: SQSClient, queueUrl: string): Promise<void> {
  await sqs.send(
    new SendMessageCommand({
      QueueUrl: queueUrl,
      MessageBody: JSON.stringify({ reason: "mview-change-request" }),
      DelaySeconds: FOLLOW_UP_DELAY_SECONDS,
    }),
  );
}

/**
 * Takes the pre-refresh snapshot of vwmpublished. Returns true when the snapshot is usable for
 * deletion tracking. Any failure is logged and returns false, so the caller still refreshes the view.
 */
async function snapshotVwmpublished(client: Client, refreshId: number): Promise<boolean> {
  try {
    await clearVwmpublishedSnapshot(client, refreshId);
    const { rows } = await client.query<{ source_rows: string; inserted_rows: string }>(
      SNAPSHOT_VWMPUBLISHED_SQL,
      [refreshId],
    );
    const sourceRows = Number(rows[0]?.source_rows ?? 0);
    const insertedRows = Number(rows[0]?.inserted_rows ?? 0);
    if (insertedRows < sourceRows) {
      console.warn(
        `${SNAPSHOT_DUPLICATES_MARKER}: refresh ${refreshId} skipped ${sourceRows - insertedRows} of ${sourceRows} vwmpublished rows that collide on the vwmpublished_snapshot key; deletions for those rows may not be recorded`,
      );
    }
    return true;
  } catch (err) {
    console.error(
      `${SNAPSHOT_FAILED_MARKER}: refresh ${refreshId} could not snapshot vwmpublished; refreshing without deletion tracking`,
      err,
    );
    try {
      await clearVwmpublishedSnapshot(client, refreshId);
    } catch (cleanupErr) {
      console.error(`${SNAPSHOT_FAILED_MARKER}: could not clear snapshot for refresh ${refreshId}`, cleanupErr);
    }
    return false;
  }
}

async function clearVwmpublishedSnapshot(client: Client, refreshId: number): Promise<void> {
  await client.query("DELETE FROM vwmpublished_snapshot WHERE refresh_id = $1", [refreshId]);
}

type DeletionCounts = {
  total: number;
  bids: number;
  books: number;
  chapters: number;
  movements: number;
  sections: number;
  passages: number;
  publicPassages: number;
  betaPassages: number;
  obthelpsPassages: number;
};

async function recordVwmpublishedDeletions(client: Client, refreshId: number): Promise<DeletionCounts> {
  const insertResult = await client.query(RECORD_VWMPUBLISHED_DELETIONS_SQL, [refreshId]);
  const total = insertResult.rowCount ?? 0;

  const { rows } = await client.query<{
    bids: string;
    books: string;
    chapters: string;
    movements: string;
    sections: string;
    passages: string;
    public_passages: string;
    beta_passages: string;
    obthelps_passages: string;
  }>(
    `SELECT
       count(*) FILTER (
         WHERE book IS NULL
           AND NULLIF(bookid, 0) IS NULL
           AND NULLIF(chapter, 0) IS NULL
           AND movementid IS NULL
           AND sectionid IS NULL
           AND passageid IS NULL
       ) AS bids,
       count(*) FILTER (
         WHERE book IS NOT NULL
           AND NULLIF(chapter, 0) IS NULL
           AND movementid IS NULL
           AND sectionid IS NULL
           AND passageid IS NULL
       ) AS books,
       count(*) FILTER (
         WHERE NULLIF(chapter, 0) IS NOT NULL
           AND movementid IS NULL
           AND sectionid IS NULL
           AND passageid IS NULL
       ) AS chapters,
       count(*) FILTER (
         WHERE movementid IS NOT NULL
           AND sectionid IS NULL
           AND passageid IS NULL
           AND NULLIF(chapter, 0) IS NULL
       ) AS movements,
       count(*) FILTER (
         WHERE sectionid IS NOT NULL
           AND passageid IS NULL
           AND NULLIF(chapter, 0) IS NULL
       ) AS sections,
       count(*) FILTER (WHERE passageid IS NOT NULL) AS passages,
       count(*) FILTER (WHERE passageid IS NOT NULL AND visibility = 'public') AS public_passages,
       count(*) FILTER (WHERE passageid IS NOT NULL AND visibility = 'beta') AS beta_passages,
       count(*) FILTER (WHERE passageid IS NOT NULL AND visibility = 'obthelps') AS obthelps_passages
     FROM vwmpublished_deleted
     WHERE refresh_id = $1`,
    [refreshId],
  );

  const counts = rows[0];
  return {
    total,
    bids: Number(counts?.bids ?? 0),
    books: Number(counts?.books ?? 0),
    chapters: Number(counts?.chapters ?? 0),
    movements: Number(counts?.movements ?? 0),
    sections: Number(counts?.sections ?? 0),
    passages: Number(counts?.passages ?? 0),
    publicPassages: Number(counts?.public_passages ?? 0),
    betaPassages: Number(counts?.beta_passages ?? 0),
    obthelpsPassages: Number(counts?.obthelps_passages ?? 0),
  };
}

async function clearRepublishedDeletions(client: Client): Promise<number> {
  const result = await client.query(CLEAR_REPUBLISHED_DELETIONS_SQL);
  return result.rowCount ?? 0;
}

async function refreshMaterializedView(client: Client, viewName: string): Promise<void> {
  const started = Date.now();
  if (viewName === VWMPUBLISHED_GROUPS_VIEW) 
    await client.query(`REFRESH MATERIALIZED VIEW ${viewName}`);
  else 
    await client.query(`REFRESH MATERIALIZED VIEW CONCURRENTLY ${viewName}`);
  console.log(`refresh ${viewName} completed in ${Date.now() - started}ms`);
}

async function refreshMaterializedViews(client: Client): Promise<void> {
  const {
    rows: [{ id: refreshId }],
  } = await client.query<{ id: number }>(
    "INSERT INTO mviewrefresh (pid) VALUES (pg_backend_pid()) RETURNING id",
  );

  for (const viewName of MATERIALIZED_VIEWS) {
    let snapshotOk = false;
    if (viewName === VWMPUBLISHED_VIEW) {
      snapshotOk = await snapshotVwmpublished(client, refreshId);
    }

    await refreshMaterializedView(client, viewName);

    if (viewName === VWMPUBLISHED_VIEW) {
      // Deletions are found by diffing the snapshot against the refreshed view; skip that without a snapshot.
      const deleted = snapshotOk ? await recordVwmpublishedDeletions(client, refreshId) : undefined;
      const restored = await clearRepublishedDeletions(client);
      if ((deleted?.total ?? 0) > 0 || restored > 0) {
        console.log(
          `vwmpublished deletions: ${deleted?.total ?? 0} recorded, ${restored} cleared (${deleted?.passages ?? 0} passage)`,
        );
      }

      if (snapshotOk) {
        await clearVwmpublishedSnapshot(client, refreshId);
      }
    }
  }

  await client.query("UPDATE mviewrefresh SET dateupdated = clock_timestamp() WHERE id = $1", [refreshId]);
}

export const refreshMaterialized: SQSHandler = async (event: SQSEvent) => {
  if (event.Records.length === 0) {
    return;
  }

  const { queueUrl, region } = queueUrlFromEventSourceArn(event.Records[0].eventSourceARN);
  const sqs = new SQSClient({ region });

  const client = new Client({
    host: process.env.PGHOST,
    port: Number(process.env.PGPORT ?? "5432"),
    user: process.env.PGUSER,
    password: process.env.PGPASSWORD,
    database: process.env.PGDATABASE,
    ssl: process.env.PGSSL === "true" ? { rejectUnauthorized: false } : undefined,
  });

  await client.connect();

  let gotTheLock = false;
  let needsFollowUp = false;
  try {
    gotTheLock = await tryAdvisoryLock(client);
    if (!gotTheLock) {
      console.log("refresh already in progress, skipping (messages will be deleted from queue)");
      return;
    }

    await sleep(POST_LOCK_SETTLE_MS);

    const {
      rows: [{ refresh_start: refreshStart }],
    } = await client.query<{ refresh_start: Date }>("SELECT current_timestamp at time zone 'utc' AS refresh_start");

    const refreshStarted = Date.now();
    await refreshMaterializedViews(client);
    console.log(`refresh completed in ${Date.now() - refreshStarted}ms`);

    needsFollowUp = await hasNewChangeRequests(client, refreshStart);
    if (needsFollowUp) {
      console.log("enqueueing follow-up refresh");
    }
  } finally {
    if (gotTheLock) {
      await releaseAdvisoryLock(client);
      if (needsFollowUp) {
        await enqueueFollowUpRefresh(sqs, queueUrl);
      }
    }
    await client.end();
  }
};
