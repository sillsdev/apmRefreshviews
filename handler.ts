import {
  SQSClient,
  SendMessageCommand,
} from "@aws-sdk/client-sqs";
import { Client } from "pg";
import type { SQSEvent, SQSHandler } from "aws-lambda";

/** Session advisory lock for refreshmaterialized(); must not collide with other locks in this DB. */
const REFRESH_MATERIALIZED_ADVISORY_LOCK_KEY = 0x41504d52; // 'APMR'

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
    }),
  );
}

export const refreshMaterialized: SQSHandler = async (event: SQSEvent) => {
  if (event.Records.length === 0) {
    return;
  }

  console.log(`SQS batch size: ${event.Records.length} (one refresh per invocation)`);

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

    const {
      rows: [{ refresh_start: refreshStart }],
    } = await client.query<{ refresh_start: Date }>("SELECT current_timestamp AS refresh_start");
    console.log("refresh starting at", refreshStart);

    await client.query("SELECT refreshmaterialized()");
    console.log("refreshmaterialized() completed");
 
    needsFollowUp = await hasNewChangeRequests(client, refreshStart);
    if (needsFollowUp) {
      console.log("new mviewchangerequest rows since refresh start, will enqueue follow-up after unlock");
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
