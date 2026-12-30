#!/usr/bin/env node

"use strict";

// Tests for which jobs run again after a mixed dispatch result. GitHub answers and the database are
// simulated. The process fails if it exits before every test has finished.

const assert = require("assert");
const appServer = require("../src/app-server.cjs");
const githubWebhook = require("../src/github-webhook.cjs");
const { beginRunWork } = require("../src/responsiveness-review.cjs");
const runReviewJobCli = require("../bin/run-review-job.cjs");
const runControlLedger = require("../src/run-control-ledger.cjs");
const webhookInbox = require("../src/webhook-inbox.cjs");
const workerAdapter = require("../src/worker-adapter.cjs");

const WEBHOOK_SECRET = "test-secret";
const DELIVERY_ID = "delivery-retry";
const COMMAND = "/6529bot review general wcag security";
const JOB = { id: "job", runKey: "run", reviewKind: "general" };
const tests = [];

function test(name, fn) {
  tests.push({ name, fn });
}

const KEEPS_RETRY_LIST =
  /status in \('processed', 'ignored'\)\s+then excluded\.normalized_event\s+else excluded\.normalized_event \|\| jsonb_strip_nulls\(jsonb_build_object\(\s+'retryJobs', "reviewbot"\.ai_review_webhook_inbox\.normalized_event->'retryJobs'/;
const RESETS_ATTEMPTS = /attempt_count = case\s+when \S+\.status in \('processed', 'ignored', 'failed'\) then 0/;

// One inbox row, kept as the JSON text that the database would hold.
function createInbox() {
  const row = { status: null, event: null, attempts: 0 };
  const inbox = webhookInbox.createWebhookInbox(
    {
      enabled: true,
      failClosed: true,
      region: "us-east-1",
      resourceArn: "resource",
      secretArn: "secret",
      database: "reviewbot",
      schema: "reviewbot",
      retryDelaySeconds: 1,
      maxAttempts: 6,
      batchSize: 2,
    },
    {
      executeStatement: (_settings, sql, parameters) => {
        const values = Object.fromEntries(
          parameters.map(({ name, value }) => [name, value.isNull ? null : Object.values(value)[0]])
        );
        const text = (value) => (value ? { stringValue: value } : { isNull: true });
        if (/insert into/.test(sql)) {
          const event = JSON.parse(values.normalized_event);
          const saved = row.event ? JSON.parse(row.event).retryJobs : undefined;
          const finished = ["processed", "ignored"].includes(row.status);
          if (saved && !finished && KEEPS_RETRY_LIST.test(sql)) {
            event.retryJobs = saved;
          }
          if ((finished || row.status === "failed") && RESETS_ATTEMPTS.test(sql)) {
            row.attempts = 0;
          }
          row.event = JSON.stringify(event);
          row.status = finished ? row.status : "received";
          return /returning \(normalized_event->'retryJobs'\)::text/.test(sql)
            ? { records: [[text(event.retryJobs && JSON.stringify(event.retryJobs))]] }
            : { records: [] };
        }
        if (/with candidate/.test(sql)) {
          if (row.attempts >= values.max_attempts) {
            return { records: [] };
          }
          row.attempts += 1;
          const record = Array.from({ length: 10 }, () => ({ isNull: true }));
          record[0] = text(DELIVERY_ID);
          record[8] = { longValue: row.attempts };
          record[9] = text(row.event);
          return { records: [record] };
        }
        row.status = values.status;
        if (values.retry_jobs) {
          assert.match(sql, /normalized_event \|\| jsonb_build_object\('retryJobs'/);
          row.event = JSON.stringify({
            ...JSON.parse(row.event),
            retryJobs: JSON.parse(values.retry_jobs),
          });
        }
        return { records: [] };
      },
    }
  );
  return { inbox, row };
}

// Runs a real named command, so the stored JSON must also keep the command and its run keys.
function createHarness(answers, decision = { allowed: true, status: "claimed" }, body = COMMAND, enqueue) {
  const { inbox, row } = createInbox();
  const state = { answers, sent: [], claims: [], row };
  const options = {
    webhookInbox: inbox,
    settings: { webhookSecret: WEBHOOK_SECRET, webhookPath: "/webhooks/github", maxBodyBytes: 4096 },
    hydrateEvent: async (event) => ({
      ...event,
      headSha: "current-head",
      headRepoFullName: "6529-Collections/example",
      baseRepoFullName: "6529-Collections/example",
    }),
    resolveActorContext: async () => ({ login: "maintainer", permission: "write" }),
    loadRepositoryConfig: async () => ({ status: "not_configured" }),
    recordJobEvent: async () => {},
    claimReviewJob: async (job) => ({ ...decision, runKey: job.runKey }),
    updateRunClaimStatus: async (job, status, { metadata, reopenClaim }) => {
      const rejected = metadata.dispatchRejected;
      state.claims.push({ kind: job.reviewKind, status, rejected, reopenClaim });
    },
    enqueueReviewJobs: enqueue || ((jobs, controls) =>
      workerAdapter.enqueueReviewJobsWithAdapter(jobs, controls, {
        policy: workerAdapter.workerAdapterPolicyFromEnv({
          REVIEWBOT_WORKER_ADAPTER: "github_actions",
          REVIEWBOT_WORKER_GITHUB_REPO: "6529-Collections/6529-reviewbot",
          REVIEWBOT_WORKER_GITHUB_TOKEN: "test-token",
          REVIEWBOT_WORKER_GITHUB_FETCH_RETRIES: "0",
        }),
        fetchImpl: async (_url, request) => {
          const { inputs } = JSON.parse(request.body);
          state.sent.push({ kind: inputs.review_kind, runKey: inputs.run_key });
          return { status: state.answers[inputs.review_kind], text: async () => "" };
        },
      })),
  };
  const rawBody = Buffer.from(
    JSON.stringify({
      action: "created",
      installation: { id: 9 },
      repository: { id: 1, full_name: "6529-Collections/example", default_branch: "main" },
      sender: { login: "maintainer" },
      issue: { number: 12, user: { login: "contributor" }, pull_request: {} },
      comment: {
        id: 77,
        body,
        user: { login: "maintainer" },
      },
    })
  );
  const run = async (fn) => {
    state.sent = [];
    state.claims = [];
    await fn();
    return state.sent;
  };
  return {
    state,
    deliver: () =>
      run(() =>
        appServer.handleGitHubWebhook({
          ...options,
          rawBody,
          headers: {
            "x-hub-signature-256": githubWebhook.signGitHubWebhook(WEBHOOK_SECRET, rawBody),
            "x-github-event": "issue_comment",
            "x-github-delivery": DELIVERY_ID,
          },
        })
      ),
    runInbox: () => run(() => appServer.processWebhookInboxOnce(options)),
  };
}

const MIXED = { general: 204, wcag: 422, security: 503 };
const kindsOf = (items) => [...new Set(items.map((item) => item.kind))].sort();

async function deliverMixed() {
  const harness = createHarness(MIXED);
  const sent = await harness.deliver();
  assert.deepEqual(kindsOf(sent), ["general", "security", "wcag"]);
  assert.equal(harness.state.row.status, "retry_pending");
  return { ...harness, refused: sent.filter((item) => item.kind === "security") };
}

test("scheduled retries send only the 503 job, with its first run key", async () => {
  const { state, runInbox, refused } = await deliverMixed();
  for (const [status, expected] of [
    [503, "retry_pending"],
    [204, "processed"],
  ]) {
    state.answers = { general: 204, wcag: 204, security: status };
    assert.deepEqual(await runInbox(), refused);
    assert.equal(state.row.status, expected);
  }
});

test("the same delivery ID arriving again sends only the 503 job", async () => {
  const { state, deliver, runInbox, refused } = await deliverMixed();
  // Again while still unavailable, then through the inbox.
  assert.deepEqual(await deliver(), refused);
  assert.equal(state.row.status, "retry_pending");
  state.answers = { general: 204, wcag: 204, security: 204 };
  assert.deepEqual(await runInbox(), refused);
  assert.equal(state.row.status, "processed");
  // The delivery is finished, so an operator who sends it again gets all its jobs. Run claims stop
  // the ones that already ran.
  assert.deepEqual(kindsOf(await deliver()), ["general", "security", "wcag"]);
});

test("redelivering a failed delivery gives it new attempts", async () => {
  const { state, deliver, runInbox, refused } = await deliverMixed();
  for (let attempt = 1; attempt <= 6; attempt += 1) {
    assert.deepEqual(await runInbox(), refused);
  }
  assert.equal(state.row.status, "failed");
  assert.deepEqual(await runInbox(), []);
  assert.deepEqual(await deliver(), refused);
  assert.equal(state.row.status, "retry_pending");
  assert.deepEqual(await runInbox(), refused);
});

test("a failed delivery keeps only the jobs of its last attempt", async () => {
  const { state, deliver, runInbox } = createHarness({ general: 503, wcag: 422, security: 503 });
  await deliver();
  for (let attempt = 1; attempt <= 6; attempt += 1) {
    state.answers = { general: attempt === 6 ? 204 : 503, wcag: 204, security: 503 };
    assert.deepEqual(kindsOf(await runInbox()), ["general", "security"]);
  }
  assert.equal(state.row.status, "failed");
  assert.deepEqual(kindsOf(await deliver()), ["security"]);
});

test("redelivering a processed delivery gives it new attempts", async () => {
  const { state, deliver, runInbox } = await deliverMixed();
  for (let attempt = 1; attempt <= 6; attempt += 1) {
    state.answers = { ...MIXED, security: attempt === 6 ? 204 : 503 };
    await runInbox();
  }
  assert.equal(state.row.status, "processed");
  state.answers = MIXED;
  await deliver();
  assert.equal(state.row.status, "retry_pending");
  assert.deepEqual(kindsOf(await runInbox()), ["security"]);
});

test("warn mode opens a finished claim for a new duplicate, but not for an inbox retry", async () => {
  for (const [decision, reopened] of [
    [{ allowed: true, status: "warning", code: "duplicate_run" }, true],
    [{ allowed: true, status: "warning", code: "run_control_snapshot_unavailable" }, true],
    [{ allowed: true, status: "claimed", code: "allowed" }, false],
  ]) {
    const { state, deliver, runInbox } = createHarness(MIXED, decision);
    await deliver();
    for (const { kind, reopenClaim } of state.claims) {
      assert.equal(reopenClaim, reopened && kind === "general", kind);
    }
    state.answers = { ...MIXED, security: 204 };
    await runInbox();
    assert.deepEqual(state.claims.map((item) => item.reopenClaim), [false]);
  }
  for (const reopenClaim of [true, false]) {
    const { sql, parameters } = runControlLedger.buildRunClaimStatusUpdate("reviewbot", JOB, "dispatching", {
      reopenClaim,
    });
    assert.match(sql, /or \(:reopen_claim and status <> 'running'\)/);
    assert.equal(
      parameters.find((param) => param.name === "reopen_claim").value.booleanValue,
      reopenClaim
    );
  }
});

test("the review runner marks its claim as held and stores its run id every time", () => {
  const updates = [];
  let childEnv = null;
  runReviewJobCli.runJobWithClaimStatus(JOB, {
    env: { GITHUB_RUN_ID: "run-7" },
    runControlSettings: { enabled: true },
    beginWorkerRunClaim: () => ({ error: new Error("database unavailable") }),
    updateWorkerRunClaim: (_settings, _job, status, metadata) => updates.push([status, metadata.workflowRunId]),
    runReviewJobLocally: (_job, { env }) => {
      childEnv = env;
      return { accepted: false };
    },
  });
  assert.deepEqual(updates, [["running", "run-7"], ["failed", "run-7"]]);
  assert.equal(childEnv.REVIEWBOT_RUN_CLAIM_HELD, "true");
  // The responsiveness child must not ask for the claim that its parent holds. This ledger has no
  // settings, so asking would log a warning.
  const warnings = [];
  const warn = console.warn;
  console.warn = (line) => warnings.push(line);
  try {
    for (const runClaimHeld of [true, false]) {
      beginRunWork({ runControlLedger: { enabled: true }, runClaimHeld }, JOB);
      assert.equal(warnings.length, runClaimHeld ? 0 : 1);
    }
  } finally {
    console.warn = warn;
  }
});

test("only a re-run that asks for it may repeat completed work", () => {
  const sql = (options) => runControlLedger.buildRunClaimWorkBegin("reviewbot", JOB, options).sql;
  assert.doesNotMatch(sql({}), /'completed'/);
  assert.match(
    sql({ rerunCompleted: true }),
    /status in \('running', 'failed', 'completed'\)\s+and \(\s+cast\(:workflow_run_id as text\) <> ''/
  );
});

test("the inbox stores no free text from a command", async () => {
  const { state, deliver } = createHarness(MIXED, undefined, "/6529bot review general wcag security private-note");
  await deliver();
  assert.deepEqual(JSON.parse(state.row.event).command.args, ["general", "wcag", "security"]);
});

test("only a 422 keeps a later attempt from taking the claim of a failed dispatch", async () => {
  const { state } = await deliverMixed();
  const claimOf = (kind) => {
    const { status, rejected } = state.claims.find((item) => item.kind === kind);
    return [status, rejected];
  };
  assert.deepEqual(claimOf("general"), ["dispatching", false]);
  assert.deepEqual(claimOf("wcag"), ["dispatch_failed", true]);
  assert.deepEqual(claimOf("security"), ["dispatch_failed", false]);

  const { sql } = runControlLedger.buildRunClaimQuery(
    "reviewbot",
    JOB,
    { mode: "enforce", dedupeEnabled: true, dedupeTtlSeconds: 60, caps: {} }
  );
  const reclaimable =
    /status = 'dispatch_failed'\s+and coalesce\(\S+\.metadata->>'dispatchRejected', ''\) <> 'true'/g;
  assert.equal(sql.match(reclaimable).length, 2);
});

test("a dispatch that throws leaves claims that a later attempt can take", async () => {
  const { state, deliver } = createHarness(MIXED, undefined, COMMAND, () => {
    throw new Error("worker adapter crashed");
  });
  await assert.rejects(deliver(), /worker adapter crashed/);
  assert.deepEqual(state.claims.map(({ status, rejected }) => [status, rejected]), [
    ["dispatch_error", false],
    ["dispatch_error", false],
    ["dispatch_error", false],
  ]);
});

let finished = false;
process.once("exit", (code) => {
  if (code === 0 && !finished) {
    console.error("webhook retry tests exited before completion");
    process.exitCode = 1;
  }
});

async function main() {
  let failed = 0;
  for (const { name, fn } of tests) {
    try {
      await fn();
      console.log(`ok - ${name}`);
    } catch (error) {
      failed += 1;
      console.error(`not ok - ${name}`);
      console.error(error && error.stack ? error.stack : error);
    }
  }
  finished = true;
  if (failed) {
    console.error(`${failed} of ${tests.length} webhook retry tests failed`);
    process.exit(1);
  }
  console.log(`webhook retry tests ok (${tests.length} tests)`);
}

main();
