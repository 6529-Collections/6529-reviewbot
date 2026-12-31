#!/usr/bin/env node

"use strict";

// Runs the webhook inbox and run-claim SQL on a real PostgreSQL. GitHub dispatches, workers and the
// passing of time are simulated. It needs `psql` and REVIEWBOT_TEST_DATABASE_URL, and works in a
// temporary schema of its own. Without a database it is skipped, unless it gets `--required`, as in CI.

const assert = require("assert");
const { execFileSync, spawn } = require("child_process");
const appServer = require("../src/app-server.cjs");
const githubWebhook = require("../src/github-webhook.cjs");
const { ledgerSchemaStatements } = require("../src/ledger-schema.cjs");
const { runControlPolicyFromEnv } = require("../src/run-control.cjs");
const runControlLedger = require("../src/run-control-ledger.cjs");
const { createWebhookInbox } = require("../src/webhook-inbox.cjs");
const workerAdapter = require("../src/worker-adapter.cjs");
const { runJobWithClaimStatus } = require("../bin/run-review-job.cjs");
const responsiveness = require("../src/responsiveness-review.cjs");

const DATABASE_URL = process.env.REVIEWBOT_TEST_DATABASE_URL || "";
const SCHEMA = `reviewbot_test_${process.pid}`;
const PSQL_ARGS = ["-XqAt", "-v", "ON_ERROR_STOP=1", "-F", "\x1f", "-P", "null=\\N", DATABASE_URL];
const WEBHOOK_SECRET = "test-secret";
const HEAD = "a".repeat(40);
const REPOSITORY = { id: 1, full_name: "6529-Collections/example", default_branch: "main" };
const COMMENT = {
  name: "issue_comment",
  payload: {
    action: "created",
    issue: { number: 7, user: { login: "contributor" }, pull_request: {} },
    comment: { id: 11, body: "/6529bot review general", user: { login: "maintainer" } },
  },
};
const PULL_REQUEST = {
  name: "pull_request",
  payload: {
    action: "synchronize",
    number: 7,
    pull_request: {
      number: 7,
      user: { login: "maintainer" },
      head: { sha: HEAD, ref: "feature", repo: REPOSITORY },
      base: { sha: "b".repeat(40), repo: REPOSITORY },
    },
  },
};
const LEDGER_SETTINGS = {
  ...runControlLedger.runControlLedgerSettingsFromEnv({}),
  enabled: true,
  region: "r",
  resourceArn: "a",
  secretArn: "s",
  database: "d",
  schema: SCHEMA,
};
const tests = [];

function test(name, fn) {
  tests.push({ name, fn });
}

function render(sql, parameters = []) {
  const values = Object.fromEntries(
    parameters.map(({ name, value }) => {
      if (value.isNull) {
        return [name, "null"];
      }
      const [type, raw] = Object.entries(value)[0];
      return [name, type === "stringValue" ? `'${raw.replaceAll("'", "''")}'` : `${raw}`];
    })
  );
  return sql.replace(/(?<!:):([a-z_][a-z_0-9]*)/g, (_, name) => {
    assert(name in values, `missing SQL parameter ${name}`);
    return values[name];
  });
}

// The Data API returns typed fields, and `Boolean("f")` would be true.
function records(output) {
  return output
    .split("\n")
    .filter(Boolean)
    .map((line) =>
      line.split("\x1f").map((value) => {
        if (value === "\\N") {
          return { isNull: true };
        }
        return ["t", "f"].includes(value) ? { booleanValue: value === "t" } : { stringValue: value };
      })
    );
}

function query(sql, parameters) {
  const output = execFileSync("psql", PSQL_ARGS, {
    input: render(sql, parameters),
    encoding: "utf8",
    stdio: ["pipe", "pipe", "pipe"],
  });
  return records(output);
}

const executeStatement = (_settings, sql, parameters) => ({ records: query(sql, parameters) });
const values = (sql) => query(sql).map((row) => row.map((field) => Object.values(field)[0]));

function age(hours) {
  const shift = (column) => `${column} = ${column} - interval '${hours} hours'`;
  query(`update ${SCHEMA}.ai_review_run_claims set ${["created_at", "updated_at", "expires_at"].map(shift)}`);
}

function createApp({ mode = "enforce", env = {}, execute = executeStatement } = {}) {
  const app = { answer: 204, sent: [], paid: 0, stopAt: null, failStatusWrites: false };
  const settings = {
    enabled: true, failClosed: true, region: "r", resourceArn: "a", secretArn: "s", database: "d",
    schema: SCHEMA, retryDelaySeconds: 90, maxAttempts: 6, batchSize: 2,
  };
  const options = {
    webhookInbox: createWebhookInbox(settings, { executeStatement: execute }),
    settings: { webhookSecret: WEBHOOK_SECRET, webhookPath: "/webhooks/github", maxBodyBytes: 65536 },
    runControlPolicy: runControlPolicyFromEnv({ REVIEWBOT_RUN_CONTROL_MODE: mode, ...env }),
    hydrateEvent: async (event) => ({
      ...event,
      headSha: HEAD,
      headRepoFullName: REPOSITORY.full_name,
      baseRepoFullName: REPOSITORY.full_name,
    }),
    resolveActorContext: async () => ({ login: "maintainer", permission: "write" }),
    loadRepositoryConfig: async () => ({ status: "not_configured" }),
    recordJobEvent: async () => {},
    claimReviewJob: (job, context) =>
      runControlLedger.claimReviewJobWithLedger({ ...LEDGER_SETTINGS, enabled: !app.ledgerDisabled }, job, context, {
        executeStatement: app.claimError
          ? () => {
              throw new Error("database unavailable");
            }
          : executeStatement,
      }),
    updateRunClaimStatus: async (job, status, update) =>
      app.failStatusWrites
        ? { skipped: false, error: new Error("database unavailable") }
        : runControlLedger.updateRunClaimStatus(LEDGER_SETTINGS, job, status, { ...update, executeStatement }),
    enqueueReviewJobs: async (jobs, controls) => {
      if (app.stopAt === "before dispatch") {
        return new Promise(() => {});
      }
      const result = await workerAdapter.enqueueReviewJobsWithAdapter(jobs, controls, {
        policy: workerAdapter.workerAdapterPolicyFromEnv({
          REVIEWBOT_WORKER_ADAPTER: "github_actions",
          REVIEWBOT_WORKER_GITHUB_REPO: "6529-Collections/6529-reviewbot",
          REVIEWBOT_WORKER_GITHUB_TOKEN: "test-token",
          REVIEWBOT_WORKER_GITHUB_FETCH_RETRIES: "0",
        }),
        fetchImpl: async (_url, request) => {
          app.sent.push(JSON.parse(request.body).inputs);
          if (app.workerIsFast) {
            app.startWorker(app.sent.at(-1), "run-fast");
          }
          if (app.answer === "timeout") {
            throw new Error("timed out");
          }
          return { status: app.answer, text: async () => "", headers: new Headers() };
        },
      });
      return app.stopAt === "after dispatch" ? new Promise(() => {}) : result;
    },
  };
  return Object.assign(app, {
    // A stopped App never finishes the delivery, so this waits for the step where it stops.
    deliver: async (event, deliveryId = "delivery-1") => {
      const body = { ...event.payload, repository: REPOSITORY, sender: { login: "maintainer" }, installation: { id: 9 } };
      const rawBody = Buffer.from(JSON.stringify(body));
      const headers = {
        "x-github-event": event.name,
        "x-github-delivery": deliveryId,
        "x-hub-signature-256": githubWebhook.signGitHubWebhook(WEBHOOK_SECRET, rawBody),
      };
      const handled = appServer.handleGitHubWebhook({ ...options, rawBody, headers });
      await (app.stopAt ? Promise.race([handled, new Promise((done) => setTimeout(done, 1000))]) : handled);
      app.stopAt = null;
    },
    runInbox: async () => {
      query(`update ${SCHEMA}.ai_review_webhook_inbox set next_attempt_at = now() - interval '1 second'`);
      await appServer.processWebhookInboxOnce(options);
    },
    poll: () => appServer.processWebhookInboxOnce(options),
    // Every accepted dispatch starts its worker. The claim decides which of them make the paid call.
    startWorker: (dispatch, workflowRunId, status = "completed") => {
      const job = { id: dispatch.job_id, runKey: dispatch.run_key };
      const update = { executeStatement, metadata: { workflowRunId } };
      if (runControlLedger.beginRunClaimWork(LEDGER_SETTINGS, job, update).duplicate) {
        return;
      }
      app.paid += 1;
      runControlLedger.updateRunClaimStatus(LEDGER_SETTINGS, job, status, update);
    },
  });
}

// Runs the entry code of both workers up to the paid call, with one database state per worker:
// "healthy", "disabled" (no ledger), "missing" (no claim row), "failed" (the lookup throws) or "sent
// twice" (every statement runs twice and only the second answer arrives).
const WORKERS = {
  "review job": (dispatch, workflowRunId, database, pay) => {
    const job = { id: dispatch.job_id, runKey: dispatch.run_key, claimRequired: dispatch.claim_required === "true" };
    const { settings, execute } = workerDatabase(database);
    const result = runJobWithClaimStatus(job, {
      env: { GITHUB_RUN_ID: workflowRunId },
      workerOptions: {},
      runControlSettings: settings,
      beginWorkerRunClaim: (ledger, claimed, metadata) =>
        runControlLedger.beginRunClaimWork(ledger, claimed, { metadata, executeStatement: execute }),
      updateWorkerRunClaim: (ledger, claimed, status, metadata) =>
        runControlLedger.updateRunClaimStatus(ledger, claimed, status, { metadata, executeStatement: execute }),
      runReviewJobLocally: () => {
        pay();
        return { accepted: true };
      },
    });
    return result.accepted;
  },
  "responsiveness review": (dispatch, workflowRunId, database, pay) => {
    const { settings: runControlLedgerSettings, execute } = workerDatabase(database);
    const env = {
      GITHUB_RUN_ID: workflowRunId,
      REVIEWBOT_JOB_ID: dispatch.job_id,
      REVIEWBOT_RUN_KEY: dispatch.run_key,
      REVIEWBOT_CLAIM_REQUIRED: dispatch.claim_required,
    };
    const settings = { ...responsiveness.readSettings({}, env), runControlLedger: runControlLedgerSettings };
    const job = responsiveness.jobFromSettings(settings);
    try {
      if (responsiveness.beginRunWork(settings, job, { executeStatement: execute })) {
        pay();
      }
      return true;
    } catch {
      return false;
    }
  },
};

function workerDatabase(database) {
  return {
    settings: { ...LEDGER_SETTINGS, enabled: database !== "disabled" },
    execute: (settings, sql, parameters) => {
      if (database === "failed") {
        throw new Error("database unavailable");
      }
      if (database === "sent twice") {
        executeStatement(settings, sql, parameters);
      }
      return executeStatement(settings, sql, database === "missing" ? withRunKey(parameters, "no-such-run") : parameters);
    },
  };
}

const withRunKey = (parameters, runKey) =>
  parameters.map((item) => (item.name === "run_key" ? { ...item, value: { stringValue: runKey } } : item));

const claimJob = (deliveryId) => ({
  id: deliveryId, runKey: "run", deliveryId, reviewKind: "general", provider: "p", model: "m", lane: "l",
  prNumber: 7, headSha: HEAD, requestor: "maintainer", repository: { fullName: REPOSITORY.full_name },
});
const claimStatus = () => values(`select status from ${SCHEMA}.ai_review_run_claims`).flat().join();
const inboxRow = () => values(`select status, reason from ${SCHEMA}.ai_review_webhook_inbox order by id`);

for (const event of [COMMENT, PULL_REQUEST]) {
  test(`${event.name}: the App stops after the claim, so the retry sends the job`, async () => {
    const app = createApp();
    app.stopAt = "before dispatch";
    await app.deliver(event);
    assert.equal(claimStatus(), "claimed");
    await app.runInbox();
    assert.equal(app.sent.length, 1);
    assert.equal(inboxRow()[0][0], "processed");
  });
}

test("a stopped App's claim does not use up the limit that its own retry needs", async () => {
  const app = createApp({ env: { REVIEWBOT_RUN_CONTROL_GLOBAL_MAX_CONCURRENT: "1" } });
  app.stopAt = "before dispatch";
  await app.deliver(COMMENT);
  await app.runInbox();
  assert.equal(app.sent.length, 1);
});

test("the App stops after GitHub accepted the job, and only one worker makes the paid call", async () => {
  const app = createApp();
  app.stopAt = "after dispatch";
  await app.deliver(COMMENT);
  await app.runInbox();
  app.sent.forEach((dispatch, index) => app.startWorker(dispatch, `run-${index}`));
  assert.equal(app.paid, 1);
});

for (const [name, work] of Object.entries(WORKERS)) {
  const databases = ["healthy", "disabled", "missing", "failed"];
  for (const [first, second] of databases.flatMap((a) => databases.map((b) => [a, b]))) {
    const healthy = [first, second].filter((database) => database === "healthy").length;
    const paid = healthy ? 1 : 0;
    test(`${name}: two workers of an uncertain dispatch, ${first} then ${second}: ${paid} paid`, async () => {
      const app = createApp();
      let calls = 0;
      app.answer = "timeout";
      await app.deliver(COMMENT);
      app.answer = 204;
      await app.runInbox();
      assert.equal(app.sent.length, 2);
      const finished = [first, second].map((database, index) =>
        work(app.sent[index], `run-${index}`, database, () => (calls += 1))
      );
      assert.equal(calls, paid);
      // A worker that cannot confirm its claim fails, so that the lost review is visible.
      assert.deepEqual(finished, [first, second].map((database) => database === "healthy"));
    });
  }

  test(`${name}: a manual re-run of the same workflow run continues, another run does not`, async () => {
    const app = createApp();
    let calls = 0;
    const pay = () => (calls += 1);
    await app.deliver(COMMENT);
    assert.equal(work(app.sent[0], "run-1", "failed", pay), false);
    assert.equal(calls, 0);
    work(app.sent[0], "run-1", "healthy", pay);
    query(`update ${SCHEMA}.ai_review_run_claims set status = 'failed'`);
    work(app.sent[0], "run-2", "healthy", pay);
    assert.equal(calls, 1);
    work(app.sent[0], "run-1", "healthy", pay);
    assert.equal(calls, 2);
  });

  for (const [first, second] of [["healthy", "failed"], ["failed", "healthy"]]) {
    test(`${name}: warn mode repeats a dispatched job, ${first} then ${second}: 1 paid`, async () => {
      const app = createApp({ mode: "warn" });
      let calls = 0;
      await app.deliver(COMMENT);
      // The App stopped after it saved the dispatch, but before it finished the delivery.
      query(`update ${SCHEMA}.ai_review_webhook_inbox set status = 'processing'`);
      await app.runInbox();
      assert.equal(app.sent.length, 2);
      work(app.sent[0], "run-1", first, () => (calls += 1));
      work(app.sent[1], "run-2", second, () => (calls += 1));
      assert.equal(calls, 1);
    });
  }

  for (const mode of ["enforce", "warn"]) {
    for (const finished of ["completed", "failed"]) {
      test(`${name}: with dedupe off, another delivery runs again after ${finished} (${mode})`, async () => {
        const app = createApp({ mode, env: { REVIEWBOT_RUN_CONTROL_DEDUPE_ENABLED: "false" } });
        let calls = 0;
        await app.deliver(PULL_REQUEST);
        work(app.sent[0], "run-1", "healthy", () => (calls += 1));
        query(`update ${SCHEMA}.ai_review_run_claims set status = '${finished}'`);
        await app.deliver(PULL_REQUEST, "delivery-2");
        assert.equal(app.sent.length, 2);
        work(app.sent[1], "run-2", "healthy", () => (calls += 1));
        assert.equal(calls, 2);
      });
    }
  }

  test(`${name}: with dedupe off, two deliveries before a worker starts: 1 paid`, async () => {
    const app = createApp({ env: { REVIEWBOT_RUN_CONTROL_DEDUPE_ENABLED: "false" } });
    let calls = 0;
    await app.deliver(PULL_REQUEST);
    await app.deliver(PULL_REQUEST, "delivery-2");
    assert.equal(app.sent.length, 2);
    work(app.sent[0], "run-1", "healthy", () => (calls += 1));
    work(app.sent[1], "run-2", "failed", () => (calls += 1));
    assert.equal(calls, 1);
  });

  test(`${name}: warn mode repeats a dispatched job over a concurrency cap: 1 paid`, async () => {
    const app = createApp({
      mode: "warn",
      env: { REVIEWBOT_RUN_CONTROL_DEDUPE_ENABLED: "false", REVIEWBOT_RUN_CONTROL_PR_MAX_CONCURRENT: "1" },
    });
    let calls = 0;
    await app.deliver(PULL_REQUEST);
    await app.deliver(PULL_REQUEST, "delivery-2");
    assert.equal(app.sent.length, 2);
    work(app.sent[0], "run-1", "healthy", () => (calls += 1));
    work(app.sent[1], "run-2", "failed", () => (calls += 1));
    assert.equal(calls, 1);
    // A job over the cap that has no claim still runs in warn mode.
    query(`update ${SCHEMA}.ai_review_run_claims set run_key = 'another-job', status = 'running'`);
    await app.deliver(PULL_REQUEST, "delivery-3");
    work(app.sent[2], "run-3", "healthy", () => (calls += 1));
    assert.equal(calls, 2);
  });

  // The AWS CLI sends a statement again when the connection breaks, although the first may have run.
  test(`${name}: a claim statement that is sent twice does not lose the review`, async () => {
    for (const workflowRunId of ["52889548737", "152889548737", ""]) {
      query(`truncate ${SCHEMA}.ai_review_run_claims, ${SCHEMA}.ai_review_webhook_inbox`);
      const app = createApp();
      let calls = 0;
      await app.deliver(COMMENT);
      work(app.sent[0], workflowRunId, "sent twice", () => (calls += 1));
      assert.equal(calls, 1, `workflow run id "${workflowRunId}"`);
    }
  });

  test(`${name}: a dispatch without a claim still runs when the worker finds none`, async () => {
    const app = createApp({ mode: "off" });
    let calls = 0;
    await app.deliver(COMMENT);
    for (const database of ["disabled", "missing", "failed"]) {
      assert.equal(work(app.sent[0], "run-1", database, () => (calls += 1)), true);
    }
    assert.equal(calls, 3);
    // An older worker workflow does not have this input, and GitHub would reject the dispatch.
    assert.equal("claim_required" in app.sent[0], false);
  });
}

test("a 503 is retried although saving its claim status failed", async () => {
  const app = createApp();
  app.answer = 503;
  app.failStatusWrites = true;
  await app.deliver(COMMENT);
  Object.assign(app, { answer: 204, failStatusWrites: false });
  await app.runInbox();
  assert.equal(app.sent.length, 2);
  assert.equal(inboxRow()[0][0], "processed");
});

for (const mode of ["enforce", "warn"]) {
  test(`a retry survives one failed claim lookup (${mode})`, async () => {
    const app = createApp({ mode });
    app.answer = "timeout";
    await app.deliver(COMMENT);
    Object.assign(app, { answer: 204, claimError: true });
    await app.runInbox();
    assert.equal(inboxRow()[0][0], "retry_pending");
    app.claimError = false;
    await app.runInbox();
    assert.equal(app.sent.length, 2);
  });

  test(`a failed claim lookup does not let the inbox repeat a completed job (${mode})`, async () => {
    const app = createApp({ mode });
    app.stopAt = "after dispatch";
    await app.deliver(COMMENT);
    app.startWorker(app.sent[0], "run-1");
    app.claimError = true;
    await app.runInbox();
    app.claimError = false;
    await app.runInbox();
    assert.equal(app.sent.length, 1);
  });
}

for (const [answer, sent] of [[422, 1], [503, 2]]) {
  test(`after a ${answer}, another delivery ${sent === 1 ? "cannot" : "can"} take the claim`, async () => {
    const app = createApp();
    app.answer = answer;
    await app.deliver(PULL_REQUEST);
    await app.deliver(PULL_REQUEST, "delivery-2");
    assert.equal(app.sent.length, sent);
  });
}

test("a job that warn mode held back says why", async () => {
  const app = createApp({ mode: "warn" });
  app.answer = "timeout";
  await app.deliver(COMMENT);
  app.claimError = true;
  await app.runInbox();
  assert.deepEqual(inboxRow(), [["retry_pending", "Run control held back general: run_control_claim_failed"]]);
});

test("a disabled claim ledger is not retried like a failed lookup", async () => {
  const app = createApp();
  app.ledgerDisabled = true;
  await app.deliver(COMMENT);
  assert.deepEqual(inboxRow(), [["ignored", "Run-control ledger is disabled."]]);
});

test("another delivery cannot take a claim that is waiting for its dispatch", async () => {
  const app = createApp();
  app.stopAt = "before dispatch";
  await app.deliver(PULL_REQUEST);
  await app.deliver(PULL_REQUEST, "delivery-2");
  assert.equal(app.sent.length, 0);
});

for (const dedupe of ["true", "false"]) {
  for (const [name, reusedHours, hours] of [["25 hours", 0, 25], ["2 hours, on a reused run key,", 24, 2]]) {
    for (const worker of ["completed", "failed"]) {
      test(`${name} after its worker ${worker}, a timed-out job is not sent again (dedupe ${dedupe})`, async () => {
        const app = createApp({ env: { REVIEWBOT_RUN_CONTROL_DEDUPE_ENABLED: dedupe } });
        app.answer = "timeout";
        await app.deliver(COMMENT);
        query(`update ${SCHEMA}.ai_review_run_claims set created_at = created_at - interval '${reusedHours} hours'`);
        app.startWorker(app.sent[0], "run-1", worker);
        age(hours);
        app.answer = 204;
        await app.runInbox();
        app.sent.slice(1).forEach((dispatch) => app.startWorker(dispatch, "run-2"));
        assert.deepEqual([app.sent.length, app.paid], [1, 1]);
      });
    }
  }
}

for (const mode of ["enforce", "warn"]) {
  for (const hours of [2, 25]) {
    for (const limit of ["", "1"]) {
      const name = `(${mode}, ${hours} hours, ${limit ? "full" : "no"} limit)`;
      test(`a retry without a stored list does not repeat a started job ${name}`, async () => {
        const app = createApp({ mode, env: { REVIEWBOT_RUN_CONTROL_GLOBAL_MAX_CONCURRENT: limit } });
        app.stopAt = "after dispatch";
        await app.deliver(COMMENT);
        app.startWorker(app.sent[0], "run-1", "failed");
        age(hours);
        await app.deliver(PULL_REQUEST, "delivery-2");
        query(`delete from ${SCHEMA}.ai_review_webhook_inbox where delivery_id = 'delivery-2'`);
        await app.runInbox();
        assert.equal(app.sent.length, 2);
      });
    }
  }
}

test("a timed-out job is not sent again after another delivery took over its run key", async () => {
  const app = createApp();
  app.answer = "timeout";
  await app.deliver(PULL_REQUEST);
  app.startWorker(app.sent[0], "run-1");
  age(25);
  app.answer = 503;
  await app.deliver(PULL_REQUEST, "delivery-2");
  query(`delete from ${SCHEMA}.ai_review_webhook_inbox where delivery_id = 'delivery-2'`);
  app.answer = 204;
  await app.runInbox();
  assert.equal(app.sent.length, 2);
});

test("a new delivery's retry may use a run key that an older delivery completed long ago", async () => {
  const app = createApp();
  await app.deliver(PULL_REQUEST, "delivery-old");
  app.startWorker(app.sent[0], "run-1");
  age(25);
  query(`update ${SCHEMA}.ai_review_webhook_inbox set status = 'processed'`);
  app.claimError = true;
  await app.deliver(PULL_REQUEST);
  query(`update ${SCHEMA}.ai_review_webhook_inbox set status = 'received' where delivery_id = 'delivery-1'`);
  app.claimError = false;
  await app.runInbox();
  assert.equal(app.sent.length, 2);
});

test("a timed-out job whose worker never started is still sent again", async () => {
  const app = createApp();
  app.answer = "timeout";
  await app.deliver(COMMENT);
  app.answer = 204;
  await app.runInbox();
  assert.equal(app.sent.length, 2);
  app.sent.forEach((dispatch, index) => app.startWorker(dispatch, `run-${index}`));
  assert.equal(app.paid, 1);
});

test("a refused late retry says why in the inbox", async () => {
  const app = createApp();
  app.answer = "timeout";
  await app.deliver(COMMENT);
  app.startWorker(app.sent[0], "run-1");
  age(25);
  await app.runInbox();
  assert.deepEqual(inboxRow(), [["ignored", "Another run holds or has already used the run-control claim."]]);
});

test("a full concurrency limit still refuses a job, and its retry waits for a free place", async () => {
  const app = createApp({ env: { REVIEWBOT_RUN_CONTROL_GLOBAL_MAX_CONCURRENT: "1" } });
  await app.deliver(COMMENT);
  await app.deliver(PULL_REQUEST, "delivery-2");
  assert.equal(app.sent.length, 1);
  assert.equal(inboxRow()[1][0], "retry_pending");
  app.startWorker(app.sent[0], "run-1");
  await app.runInbox();
  assert.equal(app.sent.length, 2);
});

test("with deduplication off, a new delivery still runs beside another delivery's claim", async () => {
  const app = createApp({ env: { REVIEWBOT_RUN_CONTROL_DEDUPE_ENABLED: "false" } });
  await app.deliver(PULL_REQUEST);
  await app.deliver(PULL_REQUEST, "delivery-2");
  assert.equal(app.sent.length, 2);
});

test("with deduplication off, the concurrency limit also counts a claim with the same run key", async () => {
  const app = createApp({
    env: { REVIEWBOT_RUN_CONTROL_DEDUPE_ENABLED: "false", REVIEWBOT_RUN_CONTROL_GLOBAL_MAX_CONCURRENT: "1" },
  });
  await app.deliver(PULL_REQUEST);
  await app.deliver(PULL_REQUEST, "delivery-2");
  assert.equal(app.sent.length, 1);
});

for (const [mode, dedupe] of [["enforce", "false"], ["warn", "true"], ["warn", "false"]]) {
  test(`a delivery that opened a finished claim does not repeat its own review (${mode}, dedupe ${dedupe})`, async () => {
    const app = createApp({ mode, env: { REVIEWBOT_RUN_CONTROL_DEDUPE_ENABLED: dedupe } });
    await app.deliver(PULL_REQUEST);
    app.startWorker(app.sent[0], "run-1");
    app.stopAt = "after dispatch";
    await app.deliver(PULL_REQUEST, "delivery-2");
    app.startWorker(app.sent[1], "run-2");
    assert.equal(app.paid, 2);
    age(25);
    await app.runInbox();
    app.sent.slice(2).forEach((dispatch) => app.startWorker(dispatch, "run-3"));
    assert.equal(app.paid, 2);
  });
}

test("the local adapter, which has no separate worker, does not take back its own claim", async () => {
  const settings = {
    ...LEDGER_SETTINGS,
    ...runControlLedger.runControlLedgerSettingsFromEnv({ REVIEWBOT_WORKER_ADAPTER: "local" }),
    enabled: true, region: "r", resourceArn: "a", secretArn: "s", database: "d", schema: SCHEMA,
  };
  const policy = runControlPolicyFromEnv({ REVIEWBOT_RUN_CONTROL_MODE: "enforce" });
  const claim = () => runControlLedger.claimReviewJobWithLedger(settings, claimJob("delivery-1"), { policy }, { executeStatement });
  assert.deepEqual([(await claim()).allowed, (await claim()).allowed], [true, false]);
});

test("a dispatch result that arrives late does not replace the status of the worker", async () => {
  const app = createApp();
  Object.assign(app, { answer: "timeout", workerIsFast: true });
  await app.deliver(COMMENT);
  assert.equal(claimStatus(), "completed");
  await app.runInbox();
  assert.deepEqual([app.sent.length, app.paid], [1, 1]);
});

test("the inbox takes a delivery only when it is due and unfinished", async () => {
  const app = createApp({ mode: "off" });
  app.answer = 503;
  await app.deliver(COMMENT);
  await app.poll();
  assert.equal(app.sent.length, 1);
  app.answer = 204;
  await app.runInbox();
  assert.equal(inboxRow()[0][0], "processed");
  await app.runInbox();
  assert.equal(app.sent.length, 2);
});

// Holds a transaction open in its own psql session, so the overlap does not depend on timing.
function openSession() {
  const child = spawn("psql", PSQL_ARGS, { stdio: ["pipe", "pipe", "inherit"] });
  let output = "";
  child.stdout.setEncoding("utf8").on("data", (chunk) => (output += chunk));
  const closed = new Promise((resolve) => child.on("close", resolve));
  return {
    send: (sql) => child.stdin.write(`${sql};\n`),
    waitFor: async (done) => {
      for (const deadline = Date.now() + 10000; !done(output); ) {
        assert(Date.now() < deadline, "timed out while waiting for a database session");
        await new Promise((resolve) => setTimeout(resolve, 20));
      }
    },
    end: async () => {
      child.stdin.end();
      await closed;
      return records(output).filter((row) => !["ready", "done"].includes(row[0].stringValue));
    },
  };
}

// Runs one statement in two transactions that overlap: the second starts before the first commits.
async function overlap(first, second) {
  const [a, b] = [openSession(), openSession()];
  a.send(`begin;\n${first};\nselect 'ready'`);
  await a.waitFor((output) => output.includes("ready"));
  b.send(`set application_name = '${SCHEMA}';\n${second};\nselect 'done'`);
  const blocked = () =>
    values(
      `select count(*) from pg_stat_activity where application_name = '${SCHEMA}' and wait_event_type = 'Lock'`
    )[0][0] !== "0";
  await b.waitFor((output) => output.includes("done") || blocked());
  a.send("commit");
  return [await a.end(), await b.end()];
}

test("two servers that poll at the same moment do not both send the delivery", async () => {
  const first = createApp({ mode: "off" });
  first.answer = 503;
  await first.deliver(COMMENT);
  query(`update ${SCHEMA}.ai_review_webhook_inbox set next_attempt_at = now() - interval '1 second'`);
  let claimDue;
  await createApp({
    execute: (_settings, sql, parameters) => {
      claimDue = render(sql, parameters);
      return { records: [] };
    },
  }).poll();
  const taken = await overlap(claimDue, claimDue);
  const sent = [];
  for (const rows of taken) {
    const app = createApp({
      mode: "off",
      execute: (settings, sql, parameters) =>
        /with candidate/.test(sql) ? { records: rows } : executeStatement(settings, sql, parameters),
    });
    await app.poll();
    sent.push(...app.sent);
  }
  assert.equal(sent.length, 1);
  assert.deepEqual(values(`select attempt_count::text from ${SCHEMA}.ai_review_webhook_inbox`), [["1"]]);
});

test("two servers that claim the same job at the same moment are not both allowed", async () => {
  const policy = runControlPolicyFromEnv({ REVIEWBOT_RUN_CONTROL_MODE: "enforce" });
  const claims = ["delivery-1", "delivery-2"].map((deliveryId) => {
    const { sql, parameters } = runControlLedger.buildRunClaimQuery(SCHEMA, claimJob(deliveryId), policy);
    return render(sql, parameters);
  });
  const allowed = [];
  for (const rows of await overlap(...claims)) {
    const decision = await runControlLedger.claimReviewJobWithLedger(LEDGER_SETTINGS, claimJob("delivery"), { policy }, {
      executeStatement: () => ({ records: rows }),
    });
    allowed.push(decision.allowed);
  }
  assert.deepEqual(allowed, [true, false]);
});

(async () => {
  if (!DATABASE_URL) {
    assert(!process.argv.includes("--required"), "REVIEWBOT_TEST_DATABASE_URL is required");
    console.log("run control database tests skipped: set REVIEWBOT_TEST_DATABASE_URL to run them");
    return;
  }
  let failed = 0;
  query(`create schema ${SCHEMA}`);
  try {
    query(ledgerSchemaStatements(SCHEMA).map(({ sql, parameters }) => render(sql, parameters)).join(";\n"));
    for (const { name, fn } of tests) {
      query(`truncate ${SCHEMA}.ai_review_run_claims, ${SCHEMA}.ai_review_webhook_inbox`);
      try {
        await fn();
        console.log(`ok - ${name}`);
      } catch (error) {
        failed += 1;
        console.error(`not ok - ${name}\n${error?.message || error}`);
      }
    }
  } finally {
    query(`drop schema ${SCHEMA} cascade`);
  }
  assert.equal(failed, 0, `${failed} of ${tests.length} database tests failed`);
  console.log(`run control database tests ok (${tests.length})`);
})().catch((error) => {
  console.error(error?.message || error);
  process.exit(1);
});
