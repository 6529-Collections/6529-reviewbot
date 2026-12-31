#!/usr/bin/env node

"use strict";

// Tests for which jobs run again after a mixed dispatch result, and for the wiring that carries a run
// claim from the App to its worker. GitHub answers and the database are simulated. The process fails if
// it exits before every test has finished.

const assert = require("assert");
const childProcess = require("child_process");
const fs = require("fs");
const net = require("net");
const os = require("os");
const path = require("path");
const sharp = require("sharp");
const appServer = require("../src/app-server.cjs");
const githubWebhook = require("../src/github-webhook.cjs");
const { beginRunWork, readSettings } = require("../src/responsiveness-review.cjs");
const runReviewJobCli = require("../bin/run-review-job.cjs");
const { createServerOptionsFromEnv } = require("../bin/server.cjs");
const runControlLedger = require("../src/run-control-ledger.cjs");
const webhookInbox = require("../src/webhook-inbox.cjs");
const workerAdapter = require("../src/worker-adapter.cjs");

const WEBHOOK_SECRET = "test-secret";
const DELIVERY_ID = "delivery-retry";
const COMMAND = "/6529bot review general wcag security";
const JOB = { id: "job", runKey: "run", reviewKind: "general" };
const FULL_JOB = {
  ...JOB,
  provider: "anthropic",
  model: "test-model",
  prNumber: 1,
  installationId: 9,
  repository: { fullName: "6529-Collections/example" },
  runControl: { status: "allowed" },
};
const LEDGER_ENV = {
  REVIEWBOT_DATA_API_CLIENT: "aws-cli",
  REVIEWBOT_RUN_CONTROL_LEDGER_ENABLED: "true",
  REVIEW_USAGE_AWS_REGION: "us-east-1",
  REVIEW_USAGE_DB_RESOURCE_ARN: "resource",
  REVIEW_USAGE_DB_SECRET_ARN: "secret",
  REVIEW_USAGE_DB_NAME: "reviewbot",
};
const tests = [];

function test(name, fn) {
  tests.push({ name, fn });
}

const KEEPS_RETRY_LIST =
  /status in \('processed', 'ignored'\)\s+then excluded\.normalized_event\s+else excluded\.normalized_event \|\| jsonb_strip_nulls\(jsonb_build_object\(\s+'retryJobs', \(\s+select jsonb_agg\(job - 'runKey' - 'manual'\)\s+from jsonb_array_elements\("reviewbot"\.ai_review_webhook_inbox\.normalized_event->'retryJobs'\) as job/;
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
            event.retryJobs = saved.map(({ runKey, manual, ...job }) => job);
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
        row.reason = values.reason;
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
function createHarness(answers, decision = { allowed: true, status: "allowed" }, body = COMMAND, enqueue) {
  const { inbox, row } = createInbox();
  const state = { answers, head: "current-head", sent: [], claims: [], row };
  const options = {
    webhookInbox: inbox,
    settings: { webhookSecret: WEBHOOK_SECRET, webhookPath: "/webhooks/github", maxBodyBytes: 4096 },
    hydrateEvent: async (event) => ({
      ...event,
      headSha: state.head,
      headRepoFullName: "6529-Collections/example",
      baseRepoFullName: "6529-Collections/example",
    }),
    resolveActorContext: async () => ({ login: "maintainer", permission: "write" }),
    loadRepositoryConfig: async () => {
      if (state.configError) {
        throw state.configError;
      }
      return { status: "not_configured" };
    },
    recordJobEvent: async () => {},
    claimReviewJob: async (job) => ({ ...(state.decision || decision), runKey: job.runKey }),
    updateRunClaimStatus: async (job, status, { metadata, reopenClaim }) => {
      const rejected = metadata?.dispatchRejected;
      const sentBefore = state.sent.length;
      state.claims.push({ kind: job.reviewKind, status, rejected, reopenClaim, sentBefore });
    },
    enqueueReviewJobs: enqueue || ((jobs, controls) =>
      workerAdapter.enqueueReviewJobsWithAdapter(jobs, controls, {
        policy: workerAdapter.workerAdapterPolicyFromEnv({
          REVIEWBOT_WORKER_ADAPTER: "github_actions",
          REVIEWBOT_WORKER_GITHUB_REPO: "6529-Collections/6529-reviewbot",
          REVIEWBOT_WORKER_GITHUB_TOKEN: "test-token",
          REVIEWBOT_WORKER_GITHUB_FETCH_RETRIES: String([answers.security].flat().length - 1),
          REVIEWBOT_WORKER_GITHUB_RETRY_BASE_DELAY_MS: "1",
        }),
        fetchImpl: async (_url, request) => {
          const { inputs } = JSON.parse(request.body);
          state.sent.push({ kind: inputs.review_kind, runKey: inputs.run_key });
          // A list answers each HTTP attempt in turn.
          const answer = state.answers[inputs.review_kind];
          const sentOfKind = state.sent.filter((item) => item.kind === inputs.review_kind).length;
          const status = Array.isArray(answer) ? answer[sentOfKind - 1] : answer;
          if (status === "timeout") {
            throw new Error("timed out");
          }
          // "syscall CODE", or a list of them for a host with more than one address.
          if (/[A-Z_]+$/.test(status)) {
            const errors = status.split(", ").map((text) => {
              const [code, syscall] = text.split(" ").reverse();
              return Object.assign(new Error(code), { code, syscall });
            });
            throw new TypeError("fetch failed", { cause: errors.length > 1 ? new AggregateError(errors) : errors[0] });
          }
          return { status, text: async () => "", headers: new Headers() };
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
  const headers = {
    "x-hub-signature-256": githubWebhook.signGitHubWebhook(WEBHOOK_SECRET, rawBody),
    "x-github-event": "issue_comment",
    "x-github-delivery": DELIVERY_ID,
  };
  return {
    state,
    deliver: () => run(() => appServer.handleGitHubWebhook({ ...options, rawBody, headers })),
    deliverOverHttp: () =>
      run(async () => {
        const server = appServer.createReviewbotServer(options);
        await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
        try {
          const url = `http://127.0.0.1:${server.address().port}/webhooks/github`;
          await (await fetch(url, { method: "POST", headers, body: rawBody })).text();
        } finally {
          server.closeAllConnections();
          server.close();
        }
      }),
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

test("warn mode opens a finished claim before the dispatch, but never for a retry", async () => {
  for (const [decision, reopened] of [
    [{ allowed: true, status: "warning", code: "duplicate_run" }, true],
    [{ allowed: true, status: "warning", code: "run_control_snapshot_unavailable" }, true],
    [{ allowed: true, status: "allowed", code: "run_control_claimed" }, false],
  ]) {
    const { state, deliver, runInbox } = createHarness(MIXED, decision);
    const opened = () => state.claims.filter((item) => item.reopenClaim);
    await deliver();
    assert.deepEqual(kindsOf(opened()), reopened ? ["general", "security", "wcag"] : []);
    for (const { status, sentBefore } of opened()) {
      assert.deepEqual([status, sentBefore], ["claimed", 0]);
    }
    // The same delivery again and an inbox pass both follow the stored list.
    await deliver();
    assert.deepEqual(opened(), []);
    state.answers = { ...MIXED, security: 204 };
    await runInbox();
    assert.deepEqual(kindsOf(state.sent), ["security"]);
    assert.deepEqual(opened(), []);

    // Nor does the inbox pass of a delivery that failed before its list was stored: the App cannot know
    // that nothing was sent.
    const early = createHarness(MIXED, decision);
    early.state.configError = new Error("config unavailable");
    await assert.rejects(early.deliver(), /config unavailable/);
    early.state.configError = null;
    await early.runInbox();
    assert.equal(early.state.claims.filter((item) => item.reopenClaim).length, 0);
  }
  for (const reopenClaim of [true, false]) {
    const { sql, parameters } = runControlLedger.buildRunClaimStatusUpdate("reviewbot", JOB, "claimed", {
      reopenClaim,
    });
    assert.match(sql, /or \(:reopen_claim and status <> 'running'\)/);
    assert.equal(
      parameters.find((param) => param.name === "reopen_claim").value.booleanValue,
      reopenClaim
    );
  }
});

test("a dispatch that GitHub may have accepted is retried only with a claim", async () => {
  const claimed = { allowed: true, status: "allowed" };
  const unprotected = [
    { allowed: true, status: "skipped", code: "run_control_off" },
    { allowed: true, status: "warning", code: "run_control_snapshot_unavailable" },
    { allowed: true, status: "warning", code: "duplicate_run" },
  ];
  for (const answer of ["timeout", 500, 502, 504]) {
    for (const [decision, retried] of [[claimed, true], ...unprotected.map((item) => [item, false])]) {
      const { state, deliver, runInbox } = createHarness({ ...MIXED, security: answer }, decision);
      await deliver();
      assert.equal(state.row.status, retried ? "retry_pending" : "processed");
      if (retried) {
        assert.deepEqual(kindsOf(await runInbox()), ["security"]);
      } else {
        assert.match(state.row.reason, /^Not retried, because GitHub may have accepted security: /);
      }
    }
  }
  // GitHub did not accept a 429 or a 503, so these need no claim.
  for (const answer of [429, 503]) {
    const { state, deliver } = createHarness({ ...MIXED, security: answer }, unprotected[0]);
    await deliver();
    assert.equal(state.row.status, "retry_pending");
  }
});

test("one delivery sends an uncertain dispatch again only with a claim", async () => {
  const securitySends = async (answers, decision) => {
    const { state, deliver } = createHarness({ ...MIXED, security: answers }, decision);
    await deliver();
    return state.sent.filter((item) => item.kind === "security");
  };
  // The second answer would be a 204, so a second send would start a second worker.
  for (const uncertain of ["timeout", 500, 502, 504]) {
    for (const decision of [
      { allowed: true, status: "skipped", code: "run_control_off" },
      { allowed: true, status: "warning", code: "run_control_snapshot_unavailable" },
      { allowed: true, status: "warning", code: "duplicate_run" },
    ]) {
      assert.equal((await securitySends([uncertain, 204], decision)).length, 1);
      // A later attempt that cannot connect says nothing about the first one.
      assert.equal((await securitySends([uncertain, "connect ECONNREFUSED", 204], decision)).length, 1);
      // A throttled attempt before it changes nothing.
      assert.equal((await securitySends([503, uncertain, 204], decision)).length, 2);
    }
    const claimed = await securitySends([uncertain, 204], { allowed: true, status: "allowed" });
    assert.equal(claimed.length, 2);
    assert.equal(claimed[0].runKey, claimed[1].runKey);
  }
  // GitHub never got a request whose connection failed, but it may have got one that was cut off.
  const off = { allowed: true, status: "skipped", code: "run_control_off" };
  for (const cutOff of ["read ECONNRESET", "connect ECONNREFUSED, read ECONNRESET"]) {
    assert.equal((await securitySends([cutOff, 204], off)).length, 1);
  }
  for (const throttled of [429, 503, "connect ECONNREFUSED", "connect ENETUNREACH", "getaddrinfo ENOTFOUND", "UND_ERR_CONNECT_TIMEOUT"]) {
    assert.equal((await securitySends([throttled, 204], off)).length, 2);
  }
});

test("a real connection that never opened is not an uncertain dispatch", async () => {
  // Real errors, because Node reports a host with two addresses in another shape than one address.
  const server = net.createServer();
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address();
  await new Promise((resolve) => server.close(resolve));
  for (const host of ["127.0.0.1", "localhost"]) {
    const result = await workerAdapter.enqueueReviewJobsWithAdapter(
      [{ ...JOB, provider: "p", model: "m", prNumber: 1, installationId: 9, repository: { fullName: "a/b" } }],
      {},
      {
        policy: workerAdapter.workerAdapterPolicyFromEnv({
          REVIEWBOT_WORKER_ADAPTER: "github_actions",
          REVIEWBOT_WORKER_GITHUB_REPO: "a/b",
          REVIEWBOT_WORKER_GITHUB_TOKEN: "test-token",
          REVIEWBOT_WORKER_GITHUB_API_URL: `http://${host}:${port}`,
          REVIEWBOT_WORKER_GITHUB_FETCH_RETRIES: "0",
        }),
      }
    );
    assert.deepEqual([result.jobs[0].retryable, result.jobs[0].uncertainRunKey], [true, ""], host);
  }
});

test("a retry that lost its claim protection is not sent, but a redelivery is", async () => {
  for (const decision of [
    { allowed: true, status: "skipped", code: "run_control_off" },
    { allowed: true, status: "warning", code: "run_control_snapshot_unavailable" },
  ]) {
    const { state, deliver, runInbox } = createHarness({ general: 503, wcag: 422, security: "timeout" });
    await deliver();
    state.decision = decision;
    assert.deepEqual(kindsOf(await runInbox()), ["general"]);
    // Still not sent when the claim comes back, because a worker may have run without it.
    state.decision = null;
    assert.deepEqual(kindsOf(await runInbox()), ["general"]);
    assert.equal(state.row.status, "retry_pending");
    assert.deepEqual(kindsOf(await deliver()), ["general", "security"]);
  }
  // A connection that is refused after a timeout does not make the timeout certain.
  const refused = createHarness({ ...MIXED, security: ["timeout", "connect ECONNREFUSED"] });
  await refused.deliver();
  assert.equal(refused.state.sent.filter((item) => item.kind === "security").length, 2);
  refused.state.decision = { allowed: true, status: "skipped", code: "run_control_off" };
  assert.deepEqual(await refused.runInbox(), []);
});

test("a redelivery includes an uncertain dispatch that had no claim", async () => {
  const off = { allowed: true, status: "skipped", code: "run_control_off" };
  for (const attempts of [0, 6]) {
    const { state, deliver, runInbox } = createHarness({ general: 204, wcag: 503, security: "timeout" }, off);
    await deliver();
    for (let attempt = 1; attempt <= attempts; attempt += 1) {
      assert.deepEqual(kindsOf(await runInbox()), ["wcag"]);
    }
    assert.equal(state.row.status, attempts ? "failed" : "retry_pending");
    assert.deepEqual(kindsOf(await deliver()), ["security", "wcag"]);
  }
});

test("a redelivery for a new head survives a failure before its dispatch", async () => {
  const { state, deliver, runInbox } = createHarness({ ...MIXED, security: "timeout" });
  await deliver();
  state.head = "new-head";
  state.configError = new Error("config unavailable");
  await assert.rejects(deliver(), /config unavailable/);
  state.configError = null;
  assert.deepEqual(kindsOf(await runInbox()), ["security"]);
});

test("an uncertain dispatch is not retried for a new PR head", async () => {
  for (const [answers, expected] of [
    [["timeout"], []],
    [["timeout", 503], []],
    [[503], ["security"]],
  ]) {
    const { state, deliver, runInbox } = createHarness({ ...MIXED, security: answers[0] });
    await deliver();
    for (const answer of answers.slice(1)) {
      state.answers = { ...MIXED, security: answer };
      assert.deepEqual(kindsOf(await runInbox()), ["security"]);
    }
    state.head = "new-head";
    state.answers = { ...MIXED, security: 204 };
    assert.deepEqual(kindsOf(await runInbox()), expected);
  }
  // A redelivery is a new request: it runs for the new head.
  const { state, deliver, runInbox } = createHarness({ ...MIXED, security: "timeout" });
  await deliver();
  state.head = "new-head";
  state.answers = { ...MIXED, security: 503 };
  assert.deepEqual(kindsOf(await deliver()), ["security"]);
  assert.deepEqual(kindsOf(await runInbox()), ["security"]);
  // The new key's dispatches got a clear 503, so another push does not stop its retry.
  state.head = "third-head";
  assert.deepEqual(kindsOf(await runInbox()), ["security"]);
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

test("only one worker can take a claim, even when the first one starts late", () => {
  const flat = (sql) => sql.replace(/\s+/g, " ").trim();
  const { sql } = runControlLedger.buildRunClaimWorkBegin("reviewbot", JOB);
  const [, condition] = flat(sql).match(/where run_key = :run_key and (\(.*\)) returning run_key\b/);
  assert.equal(
    condition,
    flat(`(
      status in ('claimed', 'dispatching', 'expired', 'dispatch_failed', 'dispatch_error')
      or (status in ('running', 'failed') and expires_at < now())
      or (
        status in ('running', 'failed')
        and ( cast(:workflow_run_id as text) <> ''
          and metadata->>'workflowRunId' = cast(:workflow_run_id as text) )
      )
    )`)
  );
  // The check and the change to "running" are one statement, and only its own result starts a worker.
  assert.match(flat(sql), /updated as \( update .* set status = 'running'/);
  assert.match(flat(sql), /exists \(select 1 from updated\) as started/);
  for (const started of [true, false]) {
    const settings = {
      enabled: true,
      region: "us-east-1",
      resourceArn: "resource",
      secretArn: "secret",
      database: "reviewbot",
      schema: "reviewbot",
      claimTtlSeconds: 60,
    };
    const { duplicate } = runControlLedger.beginRunClaimWork(settings, JOB, {
      metadata: { workflowRunId: "late-run" },
      executeStatement: () => ({ records: [[{ stringValue: "running" }, { booleanValue: started }]] }),
    });
    assert.equal(duplicate, !started);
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

test("only a 422 marks the claim of a failed dispatch as rejected", async () => {
  const { state } = await deliverMixed();
  const claimOf = (kind) => {
    const { status, rejected } = state.claims.find((item) => item.kind === kind);
    return [status, rejected];
  };
  assert.deepEqual(claimOf("general"), ["dispatching", false]);
  assert.deepEqual(claimOf("wcag"), ["dispatch_failed", true]);
  assert.deepEqual(claimOf("security"), ["dispatch_failed", false]);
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

test("the HTTP server records dispatch results on the claims", async () => {
  const { state, deliverOverHttp } = createHarness(MIXED);
  await deliverOverHttp();
  assert.deepEqual(
    state.claims.map(({ kind, status, rejected }) => [kind, status, rejected]).sort(),
    [["general", "dispatching", false], ["security", "dispatch_failed", false], ["wcag", "dispatch_failed", true]]
  );
});

// Loads a module again while the functions of a module it uses are replaced.
function withReplaced(target, replacements, modulePath, fn) {
  const file = require.resolve(modulePath);
  const [original, cached] = [{ ...target }, require.cache[file]];
  Object.assign(target, replacements);
  delete require.cache[file];
  try {
    return fn(require(file));
  } finally {
    Object.assign(target, original);
    require.cache[file] = cached;
  }
}

test("the production server passes every claim option to the ledger", async () => {
  const seen = [];
  const replacements = {
    claimReviewJobWithLedger: (_settings, _job, context) => seen.push(context),
    updateRunClaimStatus: (_settings, _job, _status, options) => seen.push(options),
  };
  const server = withReplaced(runControlLedger, replacements, "../bin/server.cjs", (cli) =>
    cli.createServerOptionsFromEnv(LEDGER_ENV)
  );
  const context = { inboxPass: true, uncertainRetry: true };
  const options = { reopenClaim: true, metadata: { dispatchRejected: true } };
  await server.claimReviewJob(JOB, context);
  await server.updateRunClaimStatus(JOB, "claimed", options);
  assert.deepEqual(seen, [context, options]);
  assert.equal(createServerOptionsFromEnv({}).claimReviewJob, undefined);
});

test("the workers pass their run id, claim expiry and claim holder on", () => {
  const begin = (options) => {
    let statement;
    const settings = runControlLedger.runControlLedgerSettingsFromEnv({
      ...LEDGER_ENV,
      REVIEWBOT_RUN_CONTROL_LEDGER_CLAIM_TTL_SECONDS: "7200",
    });
    runControlLedger.beginRunClaimWork(settings, JOB, {
      ...options,
      executeStatement: (_settings, sql, parameters) => {
        statement = { sql, values: Object.fromEntries(parameters.map(({ name, value }) => [name, Object.values(value)[0]])) };
        return { records: [] };
      },
    });
    return statement;
  };
  assert.equal(begin({}).values.claim_ttl_seconds, 7200);

  const beginOptions = withReplaced(
    runControlLedger,
    { beginRunClaimWork: (_settings, _job, options) => options },
    "../bin/run-review-job.cjs",
    (cli) => cli.beginWorkerRunClaim({}, JOB, { workflowRunId: "7" })
  );
  assert.equal(begin(beginOptions).values.workflow_run_id, "7");

  let childEnv;
  workerAdapter.runReviewJobLocally(
    FULL_JOB,
    {
      env: { REVIEWBOT_RUN_CLAIM_HELD: "true" },
      spawnSync: (_command, _args, options) => {
        childEnv = options.env;
        return { status: 0 };
      },
    }
  );
  assert.equal(readSettings({}, childEnv).runClaimHeld, true);

  // Only a responsiveness re-run may repeat a completed claim, to update its comment.
  let sql;
  const runControlSettings = runControlLedger.runControlLedgerSettingsFromEnv(LEDGER_ENV);
  beginRunWork({ runControlLedger: runControlSettings, workflowRunId: "7" }, JOB, {
    executeStatement: (_settings, statement) => {
      sql = statement;
      return { records: [] };
    },
  });
  assert.match(sql, /status in \('running', 'failed', 'completed'\)/);
});

test("gh dispatch asks for the claim too, and its failures are not retried", async () => {
  const policy = workerAdapter.workerAdapterPolicyFromEnv({
    REVIEWBOT_WORKER_ADAPTER: "github_actions",
    REVIEWBOT_WORKER_GITHUB_REPO: "6529-Collections/6529-reviewbot",
    REVIEWBOT_WORKER_GITHUB_DISPATCH_MODE: "gh",
  });
  for (const answer of [{ status: 1 }, { status: null, error: new Error("spawn failed") }]) {
    let args;
    const result = await workerAdapter.dispatchReviewJobToGitHubActions(FULL_JOB, {
      policy,
      spawnSync: (_command, commandArgs) => {
        args = commandArgs;
        return { stdout: "", stderr: "", ...answer };
      },
    });
    assert(args.includes("claim_required=true"));
    assert.deepEqual([result.accepted, Boolean(result.retryable)], [false, false]);
  }
});

// Runs a worker command as its own process. "aws" answers with `claim`, and a provider or "gh" call is
// written to stderr instead of made.
function runWorkerCommand(directory, command, args, env, claim = []) {
  const preload = path.join(directory, "preload.cjs");
  fs.writeFileSync(
    preload,
    `const childProcess = require("child_process");
childProcess.execFileSync = (file) => {
  if (file === "aws") return ${JSON.stringify(JSON.stringify({ records: claim }))};
  process.stderr.write("OUTSIDE CALL " + file + "\\n");
  throw new Error("stub");
};
globalThis.fetch = async () => {
  process.stderr.write("OUTSIDE CALL fetch\\n");
  throw new Error("stub");
};`
  );
  const result = childProcess.spawnSync(
    process.execPath,
    ["--require", preload, path.join(__dirname, "../bin", command), ...args],
    { cwd: directory, encoding: "utf8", env: { PATH: process.env.PATH, ...env } }
  );
  return { ...result, outsideCalls: (result.stderr.match(/OUTSIDE CALL/g) || []).length };
}

test("the worker commands do no outside work without the claim", async () => {
  const directory = fs.mkdtempSync(path.join(os.tmpdir(), "reviewbot-claim-"));
  try {
    const jobFile = path.join(directory, "job.json");
    fs.writeFileSync(jobFile, JSON.stringify({ ...JOB, claimRequired: true }));
    const review = runWorkerCommand(directory, "run-review-job.cjs", ["--job-file", jobFile], {});
    assert.equal(review.status, 1);
    assert.equal(JSON.parse(review.stdout).claimUnconfirmed, true);
    assert.equal(review.outsideCalls, 0);

    // A screenshot and a provider key, so that the paid visual review would run.
    const screenshots = path.join(directory, "screenshots");
    fs.mkdirSync(screenshots);
    await sharp({ create: { width: 10, height: 10, channels: 3, background: "#fff" } })
      .png()
      .toFile(path.join(screenshots, "page.png"));
    fs.writeFileSync(
      path.join(directory, "screenshots.json"),
      JSON.stringify({ screenshots: [{ path: "screenshots/page.png" }] })
    );
    const env = {
      REVIEWBOT_JOB_ID: "job",
      REVIEWBOT_RUN_KEY: "run",
      REVIEWBOT_RESPONSIVENESS_AI_ENABLED: "true",
      ANTHROPIC_API_KEY: "test-key",
    };
    const responsiveness = (extra, claim) =>
      runWorkerCommand(directory, "responsiveness-review.cjs", ["--workspace", directory], { ...env, ...extra }, claim);
    const claim = (started) => [[{ stringValue: "running" }, { booleanValue: started }]];

    const unconfirmed = responsiveness({ REVIEWBOT_CLAIM_REQUIRED: "true" });
    assert.notEqual(unconfirmed.status, 0);
    assert.equal(unconfirmed.outsideCalls, 0);
    const duplicate = responsiveness(LEDGER_ENV, claim(false));
    assert.deepEqual([duplicate.status, duplicate.outsideCalls], [0, 0]);
    // The worker that takes the claim does call the provider, so the checks above can fail.
    assert(responsiveness(LEDGER_ENV, claim(true)).outsideCalls > 0);
  } finally {
    fs.rmSync(directory, { recursive: true, force: true });
  }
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
  // The wait between HTTP attempts does not keep Node running on its own.
  const keepAlive = setInterval(() => {}, 1000);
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
  clearInterval(keepAlive);
  finished = true;
  if (failed) {
    console.error(`${failed} of ${tests.length} webhook retry tests failed`);
    process.exit(1);
  }
  console.log(`webhook retry tests ok (${tests.length} tests)`);
}

main();
