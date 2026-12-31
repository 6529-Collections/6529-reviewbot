"use strict";

const { executeStatement, fieldValue, stringParam, longParam } = require("./data-api.cjs");
const { safeErrorLine } = require("./diagnostics.cjs");
const { REVIEW_KINDS } = require("./github-webhook.cjs");
const { quoteIdent, usageLedgerSettingsFromEnv } = require("./usage-ledger.cjs");

const RETRYABLE_STATUSES = ["received", "retry_pending", "processing"];
const DEFAULT_RETRY_DELAY_SECONDS = 90;
const DEFAULT_MAX_ATTEMPTS = 6;
const DEFAULT_POLL_INTERVAL_MS = 15000;
const DEFAULT_BATCH_SIZE = 2;

function webhookInboxSettingsFromEnv(env = process.env) {
  const usageSettings = usageLedgerSettingsFromEnv(env);
  return {
    enabled: parseBool(env.REVIEWBOT_WEBHOOK_INBOX_ENABLED || "false"),
    failClosed: parseBool(env.REVIEWBOT_WEBHOOK_INBOX_FAIL_CLOSED || "false"),
    region: env.REVIEWBOT_WEBHOOK_INBOX_AWS_REGION || usageSettings.region,
    resourceArn: env.REVIEWBOT_WEBHOOK_INBOX_DB_RESOURCE_ARN || usageSettings.resourceArn,
    secretArn: env.REVIEWBOT_WEBHOOK_INBOX_DB_SECRET_ARN || usageSettings.secretArn,
    database: env.REVIEWBOT_WEBHOOK_INBOX_DB_NAME || usageSettings.database,
    schema: env.REVIEWBOT_WEBHOOK_INBOX_DB_SCHEMA || usageSettings.schema,
    retryDelaySeconds: positiveInt(
      env.REVIEWBOT_WEBHOOK_INBOX_RETRY_DELAY_SECONDS,
      DEFAULT_RETRY_DELAY_SECONDS,
      "REVIEWBOT_WEBHOOK_INBOX_RETRY_DELAY_SECONDS"
    ),
    maxAttempts: positiveInt(
      env.REVIEWBOT_WEBHOOK_INBOX_MAX_ATTEMPTS,
      DEFAULT_MAX_ATTEMPTS,
      "REVIEWBOT_WEBHOOK_INBOX_MAX_ATTEMPTS"
    ),
    pollIntervalMs: positiveInt(
      env.REVIEWBOT_WEBHOOK_INBOX_POLL_INTERVAL_MS,
      DEFAULT_POLL_INTERVAL_MS,
      "REVIEWBOT_WEBHOOK_INBOX_POLL_INTERVAL_MS"
    ),
    batchSize: positiveInt(
      env.REVIEWBOT_WEBHOOK_INBOX_BATCH_SIZE,
      DEFAULT_BATCH_SIZE,
      "REVIEWBOT_WEBHOOK_INBOX_BATCH_SIZE"
    ),
  };
}

function createWebhookInbox(settings = webhookInboxSettingsFromEnv(), options = {}) {
  const execute = options.executeStatement || executeStatement;
  const log = options.log || console.warn;

  function safeWrite(fn, fallback) {
    if (!settings.enabled) {
      return { skipped: true };
    }
    try {
      assertWebhookInboxConfigured(settings);
      return fn();
    } catch (error) {
      if (settings.failClosed) {
        throw error;
      }
      log(`webhook inbox write failed: ${safeError(error)}`);
      return { skipped: false, error, ...fallback };
    }
  }

  return {
    settings,
    recordReceived(event) {
      return safeWrite(
        () => {
          const response = execute(settings, ...queryArgs(buildReceivedUpsert(settings.schema, event, settings.retryDelaySeconds)), {
            tempPrefix: "6529-webhook-inbox-received-",
            maxBuffer: 16 * 1024 * 1024,
          });
          return { retryJobs: parseJson(fieldValue(response?.records?.[0]?.[0])) };
        },
        {}
      );
    },
    markProcessed(deliveryId, result = {}) {
      return safeWrite(
        () => execute(settings, ...queryArgs(buildStatusUpdate(settings.schema, deliveryId, {
          status: "processed",
          reason: result.reason || "",
          lastError: "",
          nextAttemptAt: null,
        })), { tempPrefix: "6529-webhook-inbox-processed-" }),
        {}
      );
    },
    markIgnored(deliveryId, reason = "") {
      return safeWrite(
        () => execute(settings, ...queryArgs(buildStatusUpdate(settings.schema, deliveryId, {
          status: "ignored",
          reason,
          lastError: "",
          nextAttemptAt: null,
        })), { tempPrefix: "6529-webhook-inbox-ignored-" }),
        {}
      );
    },
    markRetryPending(deliveryId, reason = "", options = {}) {
      const retryDelaySeconds = options.retryDelaySeconds || settings.retryDelaySeconds;
      return safeWrite(
        () => execute(settings, ...queryArgs(buildStatusUpdate(settings.schema, deliveryId, {
          status: "retry_pending",
          reason,
          lastError: reason,
          nextAttemptAt: `now() + make_interval(secs => ${Number(retryDelaySeconds)})`,
          retryJobs: options.retryJobs,
        })), { tempPrefix: "6529-webhook-inbox-retry-" }),
        {}
      );
    },
    markFailed(deliveryId, reason = "", options = {}) {
      return safeWrite(
        () => execute(settings, ...queryArgs(buildStatusUpdate(settings.schema, deliveryId, {
          status: "failed",
          reason,
          lastError: reason,
          nextAttemptAt: null,
          retryJobs: options.retryJobs,
        })), { tempPrefix: "6529-webhook-inbox-failed-" }),
        {}
      );
    },
    claimDue(limit = settings.batchSize) {
      if (!settings.enabled) {
        return [];
      }
      try {
        assertWebhookInboxConfigured(settings);
        const response = execute(settings, ...queryArgs(buildClaimDue(settings.schema, limit, settings.maxAttempts)), {
          tempPrefix: "6529-webhook-inbox-claim-",
          maxBuffer: 16 * 1024 * 1024,
        });
        return (response.records || []).map(recordToDelivery);
      } catch (error) {
        if (settings.failClosed) {
          throw error;
        }
        log(`webhook inbox claim failed: ${safeError(error)}`);
        return [];
      }
    },
  };
}

// A delivery can arrive again under the same id. Until it is finished, its retry list stays in the
// row and is returned, so the redelivery runs only the jobs that may still run. A processed or
// ignored delivery starts over with all its jobs. Those and failed ones get new attempts.
function buildReceivedUpsert(schema, event = {}, retryDelaySeconds = DEFAULT_RETRY_DELAY_SECONDS) {
  const deliveryId = requiredDeliveryId(event);
  const normalized = normalizeInboxEvent(event);
  return {
    sql: `
insert into ${quoteIdent(schema)}.ai_review_webhook_inbox (
  delivery_id,
  event_name,
  event_kind,
  repository_full_name,
  pr_number,
  comment_id,
  actor,
  installation_id,
  status,
  next_attempt_at,
  normalized_event,
  reason
) values (
  :delivery_id,
  :event_name,
  :event_kind,
  :repository_full_name,
  :pr_number,
  :comment_id,
  :actor,
  :installation_id,
  'received',
  now() + make_interval(secs => ${Number(retryDelaySeconds)}),
  cast(:normalized_event as jsonb),
  :reason
)
on conflict (delivery_id) do update set
  updated_at = now(),
  event_name = excluded.event_name,
  event_kind = excluded.event_kind,
  repository_full_name = excluded.repository_full_name,
  pr_number = excluded.pr_number,
  comment_id = excluded.comment_id,
  actor = excluded.actor,
  installation_id = excluded.installation_id,
  normalized_event = case
    when ${quoteIdent(schema)}.ai_review_webhook_inbox.status in ('processed', 'ignored')
      then excluded.normalized_event
    else excluded.normalized_event || jsonb_strip_nulls(jsonb_build_object(
      'retryJobs', (
        select jsonb_agg(job - 'runKey' - 'manual')
        from jsonb_array_elements(${quoteIdent(schema)}.ai_review_webhook_inbox.normalized_event->'retryJobs') as job
      )
    ))
  end,
  attempt_count = case
    when ${quoteIdent(schema)}.ai_review_webhook_inbox.status in ('processed', 'ignored', 'failed') then 0
    else ${quoteIdent(schema)}.ai_review_webhook_inbox.attempt_count
  end,
  reason = excluded.reason,
  next_attempt_at = case
    when ${quoteIdent(schema)}.ai_review_webhook_inbox.status in ('processed', 'ignored')
      then ${quoteIdent(schema)}.ai_review_webhook_inbox.next_attempt_at
    else excluded.next_attempt_at
  end,
  status = case
    when ${quoteIdent(schema)}.ai_review_webhook_inbox.status in ('processed', 'ignored')
      then ${quoteIdent(schema)}.ai_review_webhook_inbox.status
    else 'received'
  end
returning (normalized_event->'retryJobs')::text
`,
    parameters: [
      stringParam("delivery_id", deliveryId),
      stringOrNullParam("event_name", event.eventName),
      stringOrNullParam("event_kind", event.kind),
      stringOrNullParam("repository_full_name", event.repository?.fullName),
      longOrNullParam("pr_number", event.prNumber),
      longOrNullParam("comment_id", event.commentId),
      stringOrNullParam("actor", event.actor),
      longOrNullParam("installation_id", event.installationId),
      stringParam("normalized_event", JSON.stringify(normalized)),
      stringOrNullParam("reason", event.reason),
    ],
  };
}

function buildStatusUpdate(schema, deliveryId, update = {}) {
  const nextAttemptSql = update.nextAttemptAt
    ? update.nextAttemptAt
    : update.nextAttemptAt === null
      ? "null"
      : "next_attempt_at";
  // Without a new list, a list stored by an earlier attempt stays in place.
  const retryJobs = update.retryJobs || [];
  return {
    sql: `
update ${quoteIdent(schema)}.ai_review_webhook_inbox
set
  status = :status,
  updated_at = now(),
  processed_at = case when :terminal_status then coalesce(processed_at, now()) else processed_at end,
  next_attempt_at = ${nextAttemptSql},${
    retryJobs.length
      ? "\n  normalized_event = normalized_event || jsonb_build_object('retryJobs', cast(:retry_jobs as jsonb)),"
      : ""
  }
  reason = :reason,
  last_error = :last_error
where delivery_id = :delivery_id
`,
    parameters: [
      stringParam("delivery_id", deliveryId),
      stringParam("status", update.status),
      boolParam("terminal_status", ["processed", "ignored", "failed"].includes(update.status)),
      stringOrNullParam("reason", update.reason),
      stringOrNullParam("last_error", update.lastError),
      ...(retryJobs.length ? [stringParam("retry_jobs", JSON.stringify(retryJobs))] : []),
    ],
  };
}

function buildClaimDue(schema, limit, maxAttempts) {
  return {
    sql: `
with candidate as (
  select delivery_id
  from ${quoteIdent(schema)}.ai_review_webhook_inbox
  where status in (${RETRYABLE_STATUSES.map((_, index) => `:status_${index}`).join(", ")})
    and attempt_count < :max_attempts
    and (next_attempt_at is null or next_attempt_at <= now())
  order by updated_at asc, created_at asc
  limit :limit
  for update skip locked
),
updated as (
  update ${quoteIdent(schema)}.ai_review_webhook_inbox inbox
  set
    status = 'processing',
    attempt_count = attempt_count + 1,
    updated_at = now(),
    next_attempt_at = now() + make_interval(secs => 60)
  from candidate
  where inbox.delivery_id = candidate.delivery_id
  returning
    inbox.delivery_id,
    inbox.event_name,
    inbox.event_kind,
    inbox.repository_full_name,
    inbox.pr_number,
    inbox.comment_id,
    inbox.actor,
    inbox.installation_id,
    inbox.attempt_count,
    inbox.normalized_event::text
)
select * from updated
`,
    parameters: [
      ...RETRYABLE_STATUSES.map((status, index) => stringParam(`status_${index}`, status)),
      longParam("max_attempts", maxAttempts),
      longParam("limit", limit),
    ],
  };
}

function recordToDelivery(record = []) {
  return {
    deliveryId: fieldValue(record[0]),
    eventName: fieldValue(record[1]),
    kind: fieldValue(record[2]),
    repositoryFullName: fieldValue(record[3]),
    prNumber: fieldValue(record[4]),
    commentId: fieldValue(record[5]),
    actor: fieldValue(record[6]),
    installationId: fieldValue(record[7]),
    attemptCount: Number(fieldValue(record[8]) || 0),
    event: parseJson(fieldValue(record[9])),
  };
}

function normalizeInboxEvent(event = {}) {
  return {
    deliveryId: boundedString(event.deliveryId),
    eventName: boundedString(event.eventName),
    action: boundedString(event.action),
    kind: boundedString(event.kind),
    trigger: boundedString(event.trigger),
    shouldEnqueue: Boolean(event.shouldEnqueue),
    reason: boundedString(event.reason),
    retryable: Boolean(event.retryable),
    repository: {
      id: nullableNumber(event.repository?.id),
      fullName: boundedString(event.repository?.fullName),
      private: Boolean(event.repository?.private),
      defaultBranch: boundedString(event.repository?.defaultBranch),
    },
    installationId: nullableNumber(event.installationId),
    prNumber: nullableNumber(event.prNumber),
    prAuthor: boundedString(event.prAuthor),
    actor: boundedString(event.actor),
    sender: boundedString(event.sender),
    headSha: boundedString(event.headSha),
    headRefName: boundedString(event.headRefName),
    baseSha: boundedString(event.baseSha),
    headRepoFullName: boundedString(event.headRepoFullName),
    baseRepoFullName: boundedString(event.baseRepoFullName),
    draft: Boolean(event.draft),
    commentId: nullableNumber(event.commentId),
    command: event.command?.name
      ? {
          name: boundedString(event.command.name),
          // Anything else after the command is free text and may be private.
          args: (Array.isArray(event.command.args) ? event.command.args : [])
            .filter((arg) => arg === "all" || REVIEW_KINDS.includes(arg))
            .slice(0, 16),
        }
      : null,
    reviewKinds: Array.isArray(event.reviewKinds)
      ? event.reviewKinds.map((kind) => boundedString(kind)).filter(Boolean).slice(0, 16)
      : [],
  };
}

function shouldRetryWebhookResult(result = {}) {
  const body = result.body || {};
  const event = body.event || {};
  if (event.retryable) {
    return true;
  }
  return retryJobsFromWebhookResult(result).length > 0;
}

// The jobs that may run again. Accepted jobs and permanent rejections are left out. A `runKey` marks a job
// that GitHub may already have accepted, so an inbox pass needs that key's claim to run it again. With
// `manual`, no inbox pass may run it, only a redelivery. The list is empty when nothing can retry by itself.
function retryJobsFromWebhookResult(result = {}, previousRetryJobs = []) {
  const body = result.body || {};
  const previousJobs = Array.isArray(previousRetryJobs) ? previousRetryJobs : [];
  const sentJobs = body.queue?.jobs || [];
  const retries = [
    ...temporaryDispatchFailures(body),
    ...(body.deniedJobs || []).filter((job) =>
      ["concurrency_limit_exceeded", "run_control_claim_failed"].includes(job?.runControl?.code)
    ),
  ].map((job) => {
    const previous = previousJobs.find((retry) => isSameLane(retry, job));
    const jobRunKey = boundedString(job.runKey || job.runControl?.runKey);
    const uncertain = job.uncertainRunKey || previous?.runKey;
    return retryJob(job, uncertain ? { runKey: jobRunKey } : {});
  });
  if (retries.length === 0) {
    return [];
  }
  const manual = [
    ...sentJobs.filter(isUnretriedDispatch).map((job) => ({ ...job, runKey: job.uncertainRunKey })),
    ...previousJobs.filter((retry) => retry.runKey && !sentJobs.some((job) => isSameLane(retry, job))),
  ].filter((job) => !retries.some((retry) => isSameLane(retry, job)));
  return [
    ...retries,
    ...manual.map((job) => retryJob(job, { runKey: boundedString(job.runKey), manual: true })),
  ];
}

function retryJob(job, extra) {
  return {
    reviewKind: boundedString(job.reviewKind),
    provider: boundedString(job.provider),
    model: boundedString(job.model),
    ...extra,
  };
}

// GitHub may have accepted this dispatch, and no run claim protects a retry.
function isUnretriedDispatch(job) {
  return !job.accepted && !job.retryable && Boolean(job.uncertainRunKey);
}

function temporaryDispatchFailures(body = {}) {
  return (body.queue?.jobs || []).filter((job) => !job.accepted && job.retryable);
}

// Matches on kind and lane, because the PR head can move before the retry. A stored run key must match
// too: a new key would not find the claim of a dispatch that GitHub may have accepted. Receiving the
// delivery again removes the stored keys, because it is a new request.
function filterRetryJobs(jobs, retryJobs) {
  if (!Array.isArray(retryJobs) || retryJobs.length === 0) {
    return jobs;
  }
  return jobs.filter((job) =>
    retryJobs.some(
      (retry) =>
        isSameLane(retry, job) && !retry.manual && (!retry.runKey || retry.runKey === job.runKey)
    )
  );
}

// True when the stored list says that GitHub may have accepted this job already.
function isUncertainRetry(job, retryJobs) {
  return (
    Array.isArray(retryJobs) && retryJobs.some((retry) => retry.runKey && isSameLane(retry, job))
  );
}

function isSameLane(retry, job) {
  return (
    retry.reviewKind === job.reviewKind &&
    retry.provider === job.provider &&
    retry.model === job.model
  );
}

function webhookResultReason(result = {}) {
  const body = result.body || {};
  const [dispatchFailure] = temporaryDispatchFailures(body);
  if (dispatchFailure?.reason) {
    return dispatchFailure.reason;
  }
  const unretried = unretriedDispatchReason(result);
  if (unretried) {
    return unretried;
  }
  if (body.runControl?.allowed === false && body.runControl.reason) {
    return body.runControl.reason;
  }
  // Warn mode allows the batch as a whole, but may still hold back a retry.
  const held = (body.deniedJobs || []).find((job) => job?.runControl?.code);
  if (held) {
    return `Run control held back ${held.reviewKind}: ${held.runControl.code}`;
  }
  if (body.event?.reason) {
    return body.event.reason;
  }
  if (body.runControl?.reason) {
    return body.runControl.reason;
  }
  return body.queue?.reason || "";
}

function unretriedDispatchReason(result = {}) {
  const job = (result.body?.queue?.jobs || []).find(isUnretriedDispatch);
  return job ? `Not retried, because GitHub may have accepted ${job.reviewKind}: ${job.reason}` : "";
}

function requiredDeliveryId(event = {}) {
  const deliveryId = String(event.deliveryId || "").trim();
  if (!deliveryId) {
    throw new Error("Webhook inbox delivery id is required.");
  }
  return deliveryId;
}

function assertWebhookInboxConfigured(settings) {
  if (!settings.enabled) {
    return;
  }
  const missing = [];
  for (const key of ["region", "resourceArn", "secretArn", "database", "schema"]) {
    if (!settings[key]) {
      missing.push(key);
    }
  }
  if (missing.length) {
    throw new Error(`Webhook inbox is enabled but missing settings: ${missing.join(", ")}`);
  }
}

function queryArgs(query) {
  return [query.sql, query.parameters];
}

function parseJson(value) {
  try {
    return JSON.parse(value || "{}");
  } catch {
    return {};
  }
}

function parseBool(value) {
  return ["1", "true", "yes", "on"].includes(String(value).toLowerCase());
}

function positiveInt(value, fallback, name) {
  if (value === undefined || value === "") {
    return fallback;
  }
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) {
    throw new Error(`${name} must be a positive integer.`);
  }
  return parsed;
}

function stringOrNullParam(name, value) {
  return value === undefined || value === null || value === ""
    ? nullParam(name)
    : stringParam(name, value);
}

function longOrNullParam(name, value) {
  return value === undefined || value === null || value === ""
    ? nullParam(name)
    : longParam(name, value);
}

function boolParam(name, value) {
  return { name, value: { booleanValue: Boolean(value) } };
}

function nullParam(name) {
  return { name, value: { isNull: true } };
}

function boundedString(value, maxLength = 2000) {
  if (value === undefined || value === null) {
    return "";
  }
  return String(value).slice(0, maxLength);
}

function nullableNumber(value) {
  if (value === undefined || value === null || value === "") {
    return null;
  }
  const parsed = Number(value);
  return Number.isSafeInteger(parsed) ? parsed : null;
}

function safeError(error) {
  return safeErrorLine(error);
}

module.exports = {
  assertWebhookInboxConfigured,
  createWebhookInbox,
  filterRetryJobs,
  isUncertainRetry,
  normalizeInboxEvent,
  retryJobsFromWebhookResult,
  unretriedDispatchReason,
  shouldRetryWebhookResult,
  webhookInboxSettingsFromEnv,
  webhookResultReason,
};
