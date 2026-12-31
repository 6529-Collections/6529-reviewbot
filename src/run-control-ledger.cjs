"use strict";

const crypto = require("crypto");
const {
  RUN_CONTROL_SCOPES,
  evaluateRunControl,
  runControlPolicyFromEnv,
  runControlScopeKey,
  runControlScopeValue,
  runControlSubjectFromJob,
} = require("./run-control.cjs");
const {
  assertDataApiSettings,
  executeStatement,
  fieldValue,
  longParam,
  stringParam,
} = require("./data-api.cjs");
const { safeErrorLine } = require("./diagnostics.cjs");
const { normalizeLedgerMetadata } = require("./ledger-metadata.cjs");
const { quoteIdent, usageLedgerSettingsFromEnv } = require("./usage-ledger.cjs");

// No worker has taken the claim yet.
const UNSTARTED_STATUSES = ["claimed", "dispatching", "expired", "dispatch_failed", "dispatch_error"];
const STARTED_STATUSES = ["running", "completed", "failed"];

function runControlLedgerSettingsFromEnv(env = process.env) {
  const usageSettings = usageLedgerSettingsFromEnv(env);
  return {
    enabled: parseBool(env.REVIEWBOT_RUN_CONTROL_LEDGER_ENABLED || "false"),
    region: env.REVIEWBOT_RUN_CONTROL_LEDGER_AWS_REGION || usageSettings.region,
    resourceArn:
      env.REVIEWBOT_RUN_CONTROL_LEDGER_DB_RESOURCE_ARN || usageSettings.resourceArn,
    secretArn:
      env.REVIEWBOT_RUN_CONTROL_LEDGER_DB_SECRET_ARN || usageSettings.secretArn,
    database: env.REVIEWBOT_RUN_CONTROL_LEDGER_DB_NAME || usageSettings.database,
    schema: env.REVIEWBOT_RUN_CONTROL_LEDGER_DB_SCHEMA || usageSettings.schema,
    claimTtlSeconds: positiveIntEnv(
      env.REVIEWBOT_RUN_CONTROL_LEDGER_CLAIM_TTL_SECONDS,
      60 * 60,
      "REVIEWBOT_RUN_CONTROL_LEDGER_CLAIM_TTL_SECONDS"
    ),
    // The local adapter runs its jobs while their claims are still `claimed`.
    reclaimOwn: env.REVIEWBOT_WORKER_ADAPTER !== "local",
  };
}

async function claimReviewJobWithLedger(settings, job, context = {}, options = {}) {
  const policy = context.policy || runControlPolicyFromEnv();
  if (policy.mode === "off") {
    return evaluateRunControl({
      job,
      policy,
      snapshot: { unavailable: false, active: {} },
    });
  }

  if (!settings.enabled) {
    return unavailableDecision(job, policy, "Run-control ledger is disabled.");
  }

  try {
    assertDataApiSettings(settings, "Run-control ledger");
    const query = buildRunClaimQuery(settings.schema, job, policy, {
      claimTtlSeconds: settings.claimTtlSeconds,
      reclaimOwn: settings.reclaimOwn,
      inboxPass: context.inboxPass,
      uncertainRetry: context.uncertainRetry,
    });
    const execute = options.executeStatement || executeStatement;
    const response = execute(settings, query.sql, query.parameters, {
      tempPrefix: "6529-run-control-",
      maxBuffer: 16 * 1024 * 1024,
    });
    return runClaimRecordToDecision(response.records?.[0], job, policy);
  } catch (error) {
    const reason = `Run-control claim failed: ${safeError(error)}`;
    return { ...unavailableDecision(job, policy, reason), code: "run_control_claim_failed" };
  }
}

function updateRunClaimStatus(settings, job, status, options = {}) {
  if (!settings.enabled) {
    return { skipped: true };
  }
  try {
    assertDataApiSettings(settings, "Run-control ledger");
    const query = buildRunClaimStatusUpdate(settings.schema, job, status, options);
    const execute = options.executeStatement || executeStatement;
    execute(settings, query.sql, query.parameters, {
      tempPrefix: "6529-run-control-update-",
      maxBuffer: 16 * 1024 * 1024,
    });
    return { skipped: false };
  } catch (error) {
    return { skipped: false, error };
  }
}

// A job that the App dispatched with a run claim may have a second worker. `unconfirmed` means that
// this worker cannot tell whether it is the only one, so it must not start the paid work.
function beginRunClaimWork(settings, job, options = {}) {
  const begin = takeRunClaim(settings, job, options);
  return { ...begin, unconfirmed: Boolean(job.claimRequired) && !begin.claimFound };
}

function unconfirmedClaimReason(begin) {
  const cause = begin.error
    ? "the claim lookup failed"
    : begin.skipped
      ? "REVIEWBOT_RUN_CONTROL_LEDGER_ENABLED is not true for this worker"
      : "the claim was not found";
  return `This job needs its run claim, but ${cause}. The review did not start.`;
}

function takeRunClaim(settings, job, options) {
  if (!settings.enabled) {
    return { skipped: true, duplicate: false, claimFound: false };
  }
  try {
    assertDataApiSettings(settings, "Run-control ledger");
    // The AWS CLI may send the statement twice. With a run id, the second one still finds its own claim.
    const workflowRunId =
      options.metadata?.workflowRunId || `local-${crypto.randomBytes(8).toString("hex")}`;
    const query = buildRunClaimWorkBegin(settings.schema, job, {
      claimTtlSeconds: settings.claimTtlSeconds,
      ...options,
      metadata: { ...options.metadata, workflowRunId },
    });
    const execute = options.executeStatement || executeStatement;
    const response = execute(settings, query.sql, query.parameters, {
      tempPrefix: "6529-run-control-begin-",
      maxBuffer: 16 * 1024 * 1024,
    });
    const record = response.records?.[0];
    if (!record) {
      return { skipped: false, duplicate: false, claimFound: false };
    }
    const priorStatus = String(fieldValue(record[0]) || "");
    const started = Boolean(fieldValue(record[1]));
    return { skipped: false, duplicate: !started, claimFound: true, priorStatus };
  } catch (error) {
    return { skipped: false, duplicate: false, claimFound: false, error };
  }
}

// One worker per claim: a second dispatch of the same job finds it taken, even when the first
// worker starts late. Starting renews the expiry, or a claim that expired in the queue would stay
// open to every later worker. Re-running the same workflow run keeps its id and may continue. With
// `rerunCompleted`, it may also repeat work that completed.
function buildRunClaimWorkBegin(schema, job, options = {}) {
  assertClaimableJob(job);
  const claimTtlSeconds = positiveInteger(
    options.claimTtlSeconds || 60 * 60,
    "claimTtlSeconds"
  );
  const workflowRunId = String(options.metadata?.workflowRunId || "");
  const sameRunSql = `(
        cast(:workflow_run_id as text) <> ''
        and metadata->>'workflowRunId' = cast(:workflow_run_id as text)
      )`;
  return {
    sql: `
with existing as (
  select run_key, status
  from ${quoteIdent(schema)}.ai_review_run_claims
  where run_key = :run_key
),
updated as (
  update ${quoteIdent(schema)}.ai_review_run_claims
  set
    status = 'running',
    updated_at = now(),
    expires_at = greatest(
      expires_at,
      now() + make_interval(secs => cast(:claim_ttl_seconds as integer))
    ),
    metadata = metadata || cast(:metadata as jsonb)
  where run_key = :run_key
    and (
      status in (${sqlList(UNSTARTED_STATUSES)})
      or (status in ('running', 'failed') and expires_at < now())
      or (
        status in (${sqlList(["running", "failed", ...(options.rerunCompleted ? ["completed"] : [])])})
        and ${sameRunSql}
      )
    )
  returning run_key
)
select existing.status, exists (select 1 from updated) as started
from existing
`,
    parameters: [
      stringParam("run_key", job.runKey),
      stringParam("workflow_run_id", workflowRunId),
      longParam("claim_ttl_seconds", claimTtlSeconds),
      stringParam(
        "metadata",
        JSON.stringify(safeMetadata({ ...options.metadata, workflowRunId }))
      ),
    ],
  };
}

function buildRunClaimQuery(schema, job, policy, options = {}) {
  assertClaimableJob(job);
  const schemaIdent = quoteIdent(schema);
  const subject = runControlSubjectFromJob(job);
  const caps = cappedScopes(subject, policy);
  const capSql = caps.length
    ? `values ${caps
        .map((_, index) => `(:scope_type_${index}, :scope_value_${index}, :max_concurrent_${index})`)
        .join(",\n      ")}`
    : "select cast(null as text), cast(null as text), cast(null as integer) where false";
  const claimTtlSeconds = positiveInteger(
    options.claimTtlSeconds || 60 * 60,
    "claimTtlSeconds"
  );

  return {
    sql: `
with claim_lock as (
  select pg_advisory_xact_lock(hashtext(cast(:lock_key as text)))
),
input as (
  select
    cast(:run_key as text) as run_key,
    cast(:job_id as text) as job_id,
    cast(:repo_full_name as text) as repo_full_name,
    cast(:org as text) as org,
    cast(:pr_number as bigint) as pr_number,
    cast(:requestor as text) as requestor,
    cast(:pr_head_sha as text) as pr_head_sha,
    cast(:review_kind as text) as review_kind,
    cast(:provider as text) as provider,
    cast(:model as text) as model,
    cast(:lane as text) as lane,
    cast(:delivery_id as text) as delivery_id,
    cast(:comment_id as text) as comment_id,
    cast(:command_name as text) as command_name,
    cast(:dedupe_enabled as boolean) as dedupe_enabled,
    cast(:dedupe_ttl_seconds as integer) as dedupe_ttl_seconds,
    cast(:claim_ttl_seconds as integer) as claim_ttl_seconds
  from claim_lock
),
caps(scope_type, scope_value, max_concurrent) as (
  ${capSql}
),
blocked as (
  select 1
  from ${schemaIdent}.ai_review_run_claims c
  where c.run_key = :run_key
    and not ${automaticRetrySql("c", options)}
),
duplicate as (
  select c.run_key, c.job_id, c.status, c.created_at
  from ${schemaIdent}.ai_review_run_claims c, input i
  where i.dedupe_enabled
    and not exists (select 1 from blocked)
    and c.run_key = i.run_key
    and not ${reclaimableSql("c", options.reclaimOwn)}
    and (
      c.expires_at is null
      or c.expires_at > now()
      or c.created_at >= now() - make_interval(secs => i.dedupe_ttl_seconds)
    )
  limit 1
),
active_counts as (
  select
    caps.scope_type,
    caps.scope_value,
    caps.max_concurrent,
    count(c.id)::integer as active
  from caps
  left join ${schemaIdent}.ai_review_run_claims c
    on c.status in ('claimed', 'dispatching', 'running')
   and (c.expires_at is null or c.expires_at > now())
   and not (c.run_key = :run_key and ${reclaimableSql("c", options.reclaimOwn)})
   and (
     (caps.scope_type = 'global')
     or (caps.scope_type = 'org' and c.org = caps.scope_value)
     or (caps.scope_type = 'repo' and c.repo_full_name = caps.scope_value)
     or (caps.scope_type = 'requestor' and c.requestor = caps.scope_value)
     or (caps.scope_type = 'pr' and c.repo_full_name || '#' || c.pr_number::text = caps.scope_value)
     or (caps.scope_type = 'provider' and c.provider = caps.scope_value)
     or (caps.scope_type = 'model' and c.model = caps.scope_value)
     or (caps.scope_type = 'review_kind' and c.review_kind = caps.scope_value)
   )
  group by caps.scope_type, caps.scope_value, caps.max_concurrent
),
exceeded as (
  select scope_type, scope_value, active, max_concurrent
  from active_counts
  where active >= max_concurrent
    and not exists (select 1 from blocked)
),
inserted as (
  insert into ${schemaIdent}.ai_review_run_claims (
    run_key,
    job_id,
    status,
    repo_full_name,
    org,
    pr_number,
    requestor,
    pr_head_sha,
    review_kind,
    provider,
    model,
    lane,
    delivery_id,
    comment_id,
    command_name,
    expires_at,
    metadata
  )
  select
    run_key,
    job_id,
    'claimed',
    repo_full_name,
    org,
    pr_number,
    requestor,
    pr_head_sha,
    review_kind,
    provider,
    model,
    lane,
    delivery_id,
    comment_id,
    command_name,
    now() + make_interval(secs => claim_ttl_seconds),
    '{}'::jsonb
  from input
  where not exists (select 1 from duplicate)
    and not exists (select 1 from exceeded)
  on conflict (run_key) do update set
    updated_at = now(),
    completed_at = null,
    expires_at = excluded.expires_at,
    job_id = excluded.job_id,
    status = excluded.status,
    repo_full_name = excluded.repo_full_name,
    org = excluded.org,
    pr_number = excluded.pr_number,
    requestor = excluded.requestor,
    pr_head_sha = excluded.pr_head_sha,
    review_kind = excluded.review_kind,
    provider = excluded.provider,
    model = excluded.model,
    lane = excluded.lane,
    delivery_id = excluded.delivery_id,
    comment_id = excluded.comment_id,
    command_name = excluded.command_name
  where (
      ${reclaimableSql(`${schemaIdent}.ai_review_run_claims`, options.reclaimOwn)}
      or ${schemaIdent}.ai_review_run_claims.expires_at < now()
    )
    and ${automaticRetrySql(`${schemaIdent}.ai_review_run_claims`, options)}
  returning run_key, job_id, status, created_at
),
result as (
  select
    'claimed'::text as result_code,
    run_key,
    job_id,
    status,
    created_at::text as created_at,
    null::text as duplicate_json,
    '[]'::text as exceeded_json
  from inserted
  union all
  select
    'duplicate_run',
    run_key,
    job_id,
    status,
    created_at::text,
    json_build_object(
      'runKey', run_key,
      'jobId', job_id,
      'status', status,
      'createdAt', created_at::text
    )::text,
    '[]'
  from duplicate
  where not exists (select 1 from inserted)
  union all
  select
    'concurrency_limit_exceeded',
    (select c.run_key from ${schemaIdent}.ai_review_run_claims c where c.run_key = :run_key),
    null,
    null,
    null,
    null,
    coalesce(json_agg(json_build_object(
      'scopeType', scope_type,
      'scopeValue', scope_value,
      'active', active,
      'maxConcurrent', max_concurrent
    ))::text, '[]')
  from exceeded
  where exists (select 1 from exceeded)
    and not exists (select 1 from inserted)
    and not exists (select 1 from duplicate)
  having count(*) > 0
  union all
  select
    'claim_conflict',
    null,
    null,
    null,
    null,
    null,
    '[]'
  where not exists (select 1 from inserted)
    and not exists (select 1 from duplicate)
    and not exists (select 1 from exceeded)
)
select result_code, run_key, job_id, status, created_at, duplicate_json, exceeded_json
from result
limit 1
`,
    parameters: [
      stringParam("lock_key", "6529reviewbot-run-control"),
      stringParam("run_key", job.runKey),
      stringParam("job_id", job.id),
      stringParam("repo_full_name", subject.repo),
      stringParam("org", subject.org),
      longOrNullParam("pr_number", subject.prNumber),
      stringParam("requestor", subject.requestor),
      stringParam("pr_head_sha", job.headSha || ""),
      stringParam("review_kind", subject.reviewKind),
      stringParam("provider", subject.provider),
      stringParam("model", subject.model),
      stringParam("lane", job.lane || ""),
      stringOrNullParam("delivery_id", job.deliveryId),
      stringOrNullParam("comment_id", job.commentId),
      stringOrNullParam("command_name", job.commandName),
      boolParam("dedupe_enabled", policy.dedupeEnabled),
      longParam("dedupe_ttl_seconds", policy.dedupeTtlSeconds),
      longParam("claim_ttl_seconds", claimTtlSeconds),
      ...caps.flatMap((cap, index) => [
        stringParam(`scope_type_${index}`, cap.scopeType),
        stringParam(`scope_value_${index}`, cap.scopeValue),
        longParam(`max_concurrent_${index}`, cap.maxConcurrent),
      ]),
    ],
  };
}

function assertClaimableJob(job = {}) {
  const missing = [];
  for (const key of ["id", "runKey"]) {
    if (!job[key]) {
      missing.push(key);
    }
  }
  if (missing.length) {
    throw new Error(`Run-control claim is missing job fields: ${missing.join(", ")}`);
  }
}

function runClaimRecordToDecision(record, job, policy) {
  if (!record) {
    return unavailableDecision(job, policy, "Run-control claim returned no result.");
  }
  const code = fieldValue(record[0]);
  if (code === "claimed") {
    return evaluateRunControl({
      job,
      policy,
      snapshot: { unavailable: false, active: {} },
    });
  }
  if (code === "duplicate_run") {
    return evaluateRunControl({
      job,
      policy,
      snapshot: {
        unavailable: false,
        duplicate: parseJson(fieldValue(record[5])) || {
          runKey: fieldValue(record[1]) || job.runKey,
          jobId: fieldValue(record[2]) || "",
          status: fieldValue(record[3]) || "",
          createdAt: fieldValue(record[4]) || "",
        },
      },
    });
  }
  if (code === "concurrency_limit_exceeded") {
    const active = {};
    for (const exceeded of parseJson(fieldValue(record[6])) || []) {
      active[runControlScopeKey(exceeded.scopeType, exceeded.scopeValue)] =
        Number(exceeded.active || 0);
    }
    const decision = evaluateRunControl({
      job,
      policy,
      snapshot: { unavailable: false, active },
    });
    // The job can be over a cap because an earlier dispatch of it holds the claim.
    return { ...decision, hasClaim: Boolean(fieldValue(record[1])) };
  }
  // The claim was read, so unlike a failed lookup this must not be retried.
  const reason = "Another run holds or has already used the run-control claim.";
  const conflict = { ...unavailableDecision(job, policy, reason), code: "claim_conflict" };
  // Without deduplication, another delivery's claim does not stop a new request. The warning makes the
  // App open a finished claim again, so that the worker can take it.
  return policy.dedupeEnabled ? conflict : { ...conflict, status: "warning", allowed: true };
}

function buildRunClaimStatusUpdate(schema, job, status, options = {}) {
  assertClaimableJob(job);
  const normalizedStatus = claimStatus(status);
  const dispatchStatus = UNSTARTED_STATUSES.includes(normalizedStatus);
  return {
    sql: `
update ${quoteIdent(schema)}.ai_review_run_claims
set
  status = :status,
  updated_at = now(),
  -- The delivery that opens a finished claim owns its next run.
  delivery_id = case
    when :reopen_claim and status in ('completed', 'failed') then cast(:delivery_id as text)
    else delivery_id
  end,
  completed_at = case
    when :terminal_status then coalesce(completed_at, now())
    else completed_at
  end,
  metadata = metadata || cast(:metadata as jsonb)
where run_key = :run_key
  and (
    not :dispatch_status or status not in ('running', 'completed', 'failed')
    or (:reopen_claim and status <> 'running')
  )
`,
    parameters: [
      stringParam("status", normalizedStatus),
      // A worker can start before the App records how the dispatch went. Its
      // status wins, so a retry or a second dispatch does not run the job twice.
      boolParam("dispatch_status", dispatchStatus),
      boolParam("reopen_claim", Boolean(options.reopenClaim)),
      stringOrNullParam("delivery_id", job.deliveryId),
      boolParam("terminal_status", isTerminalClaimStatus(normalizedStatus)),
      stringParam("metadata", JSON.stringify(safeMetadata(options.metadata))),
      stringParam("run_key", job.runKey),
    ],
  };
}

// The App saw no worker start, so these claims must not block a retry. A dispatch that GitHub
// rejected with a 422 keeps its claim until it expires. A delivery may take back its own claim if the
// App stopped before it recorded a dispatch.
function reclaimableSql(claim, reclaimOwn = false) {
  return `(
      ${claim}.status in ('expired', 'dispatch_error')
      or (
        ${claim}.status = 'dispatch_failed'
        and coalesce(${claim}.metadata->>'dispatchRejected', '') <> 'true'
      )
      ${reclaimOwn ? `or (${claim}.status = 'claimed' and ${ownClaimSql(claim)})` : ""}
    )`;
}

function ownClaimSql(claim) {
  return `coalesce(${claim}.delivery_id = cast(:delivery_id as text), false)`;
}

// An inbox pass never repeats a job that a worker of the same delivery started, however old its claim
// is. If GitHub may have accepted the first dispatch, only that delivery's unstarted claim can show
// that no worker has run.
function automaticRetrySql(claim, { inboxPass, uncertainRetry } = {}) {
  if (uncertainRetry) {
    return `(${ownClaimSql(claim)} and ${claim}.status in (${sqlList(UNSTARTED_STATUSES)}))`;
  }
  return inboxPass
    ? `not (${ownClaimSql(claim)} and ${claim}.status in (${sqlList(STARTED_STATUSES)}))`
    : "true";
}

function sqlList(values) {
  return values.map((value) => `'${value}'`).join(", ");
}

function cappedScopes(subject, policy) {
  const result = [];
  for (const scopeType of RUN_CONTROL_SCOPES) {
    const maxConcurrent = policy.maxConcurrent?.[scopeType];
    if (maxConcurrent === null || maxConcurrent === undefined) {
      continue;
    }
    const scopeValue = runControlScopeValue(subject, scopeType);
    if (!scopeValue) {
      continue;
    }
    result.push({ scopeType, scopeValue, maxConcurrent });
  }
  return result;
}

function unavailableDecision(job, policy, reason) {
  return evaluateRunControl({
    job,
    policy,
    snapshot: { unavailable: true, reason },
  });
}

function claimStatus(status) {
  const normalized = String(status || "").trim();
  const allowed = [
    "claimed",
    "dispatching",
    "running",
    "completed",
    "failed",
    "dispatch_failed",
    "dispatch_error",
    "expired",
  ];
  if (!allowed.includes(normalized)) {
    throw new Error(`Unsupported run-control claim status '${status}'.`);
  }
  return normalized;
}

function isTerminalClaimStatus(status) {
  return ["completed", "failed", "dispatch_failed", "dispatch_error", "expired"].includes(status);
}

function safeMetadata(metadata = {}) {
  const safe = normalizeLedgerMetadata(metadata, { includeNull: false, maxStringChars: 1000 });
  // The worker finds its own claim by this id, and redaction would take 12 digits for an AWS account.
  const workflowRunId = String(metadata.workflowRunId || "");
  return /^\d+$/.test(workflowRunId) ? { ...safe, workflowRunId } : safe;
}

function parseBool(value) {
  return ["1", "true", "yes", "on"].includes(String(value).toLowerCase());
}

function positiveIntEnv(value, fallback, name) {
  if (value === undefined || value === "") {
    return fallback;
  }
  return positiveInteger(value, name);
}

function positiveInteger(value, name) {
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) {
    throw new Error(`${name} must be a positive integer.`);
  }
  return parsed;
}

function stringOrNullParam(name, value) {
  if (value === undefined || value === null || value === "") {
    return nullParam(name);
  }
  return stringParam(name, value);
}

function longOrNullParam(name, value) {
  if (value === undefined || value === null || value === "") {
    return nullParam(name);
  }
  return longParam(name, value);
}

function boolParam(name, value) {
  return { name, value: { booleanValue: Boolean(value) } };
}

function nullParam(name) {
  return { name, value: { isNull: true } };
}

function parseJson(value) {
  if (!value) {
    return null;
  }
  try {
    return JSON.parse(value);
  } catch {
    return null;
  }
}

function safeError(error) {
  return safeErrorLine(error);
}

module.exports = {
  beginRunClaimWork,
  buildRunClaimQuery,
  buildRunClaimStatusUpdate,
  buildRunClaimWorkBegin,
  claimReviewJobWithLedger,
  runClaimRecordToDecision,
  runControlLedgerSettingsFromEnv,
  unconfirmedClaimReason,
  updateRunClaimStatus,
};
