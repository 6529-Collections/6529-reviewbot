# Run Control

Run control is the pre-dispatch guardrail for duplicate review work and
parallelism. It runs after trusted-actor admission and budget admission, but
before a worker is queued or a provider can be called.

Budget admission answers whether a job is allowed to spend money. Run control
answers whether this exact job should start now.

## Modes

```text
REVIEWBOT_RUN_CONTROL_MODE=off
```

Supported modes:

```text
off       Skip run-control checks.
warn      Return warnings but still allow dispatch.
enforce   Deny duplicate or over-concurrency jobs.
```

Default mode is `off` so development and early dogfood deployments do not need
a durable claim store on day one. Production should use `enforce` after the
claim table has been applied and the built-in run-control ledger is enabled.

If mode is `enforce` and no claim store is configured, the default claim hook
fails closed before worker dispatch. This prevents operators from believing
dedupe exists when the runtime cannot actually claim jobs.

## Dedupe Key

Every review job has two identifiers:

- `id`: delivery-specific audit id for job events;
- `runKey`: delivery-independent claim key for dedupe.

The run key includes:

- target repository;
- PR number;
- head SHA;
- trigger type;
- comment id and command name, when the trigger is a comment command;
- review kind;
- provider;
- model.

Provider and model are part of the key on purpose. The same review kind may run
through more than one model lane, and those jobs must not dedupe each other.

Duplicate GitHub deliveries for the same PR head and command share a run key.
A new maintainer comment command gets its own comment id and can intentionally
request another run.

## Concurrency Scopes

Run-control caps are configured independently from spend caps:

```text
REVIEWBOT_RUN_CONTROL_GLOBAL_MAX_CONCURRENT=
REVIEWBOT_RUN_CONTROL_ORG_MAX_CONCURRENT=
REVIEWBOT_RUN_CONTROL_REPO_MAX_CONCURRENT=
REVIEWBOT_RUN_CONTROL_REQUESTOR_MAX_CONCURRENT=
REVIEWBOT_RUN_CONTROL_PR_MAX_CONCURRENT=
REVIEWBOT_RUN_CONTROL_PROVIDER_MAX_CONCURRENT=
REVIEWBOT_RUN_CONTROL_MODEL_MAX_CONCURRENT=
REVIEWBOT_RUN_CONTROL_REVIEW_KIND_MAX_CONCURRENT=
```

Supported run-control scopes are `global`, `org`, `repo`, `requestor`, `pr`,
`provider`, `model`, and `review_kind`.

A blank value means no cap for that scope. A value of `0` pauses that scope.
For example, `REVIEWBOT_RUN_CONTROL_PROVIDER_MAX_CONCURRENT=0` can stop all
provider jobs when combined with a claim implementation that reports active
provider counts.

Recommended dogfood starting point after the claim table is applied and
`REVIEWBOT_RUN_CONTROL_LEDGER_ENABLED=true` is set:

```text
REVIEWBOT_RUN_CONTROL_MODE=enforce
REVIEWBOT_RUN_CONTROL_REPO_MAX_CONCURRENT=2
REVIEWBOT_RUN_CONTROL_PR_MAX_CONCURRENT=1
REVIEWBOT_RUN_CONTROL_REQUESTOR_MAX_CONCURRENT=3
```

## Claim Store Contract

`src/app-server.cjs` accepts an injectable `claimReviewJob(job, context)` hook.
The hook receives a budget-admitted job and should return the normalized
decision from `src/run-control.cjs`.
A store that returns `allowed` must also keep the claim in
`reviewbot.ai_review_run_claims`, because the workers confirm it there before
they start.

`bin/server.cjs` wires the built-in Aurora/RDS Data API implementation when:

```text
REVIEWBOT_RUN_CONTROL_LEDGER_ENABLED=true
```

By default, the run-control ledger reuses the usage-ledger Data API settings.
Override them only if run claims live in a different cluster, database, or
schema:

```text
REVIEWBOT_RUN_CONTROL_LEDGER_AWS_REGION=
REVIEWBOT_RUN_CONTROL_LEDGER_DB_NAME=
REVIEWBOT_RUN_CONTROL_LEDGER_DB_RESOURCE_ARN=
REVIEWBOT_RUN_CONTROL_LEDGER_DB_SCHEMA=
REVIEWBOT_RUN_CONTROL_LEDGER_DB_SECRET_ARN=
REVIEWBOT_RUN_CONTROL_LEDGER_CLAIM_TTL_SECONDS=3600
```

The built-in claimer serializes claim attempts with a PostgreSQL advisory lock
before checking duplicates, active scope counts, and inserting the claim. That
is conservative but appropriate for dogfood volume. `CLAIM_TTL_SECONDS` gates
how long a claim counts as active for concurrency; `DEDUPE_TTL_SECONDS` remains
the duplicate-run window. A future high-throughput worker can replace the
global advisory lock with finer-grained scope locks behind the same hook.

Claim implementations must be atomic:

1. Look up or insert the job's `runKey`.
2. Reject duplicates that are still active or inside the dedupe window, except
   the claims described below that a retry may take.
3. Count active claims for configured scopes.
4. Reject claims that would exceed a max-concurrent cap.
5. Insert or update the claim before dispatching the worker.

The schema CLI includes `reviewbot.ai_review_run_claims` for this purpose.
Implementations should update claim rows when dispatch starts, completes,
fails, or expires. The built-in claimer sets `expires_at` on every claim so
worker crashes do not block a PR forever.

When the built-in ledger is enabled, `bin/server.cjs` also updates claim rows
after dispatch attempts:

```text
dispatching       Queue accepted the job.
running           Worker started executing the job.
completed         Worker finished successfully.
failed            Worker finished unsuccessfully after dispatch.
dispatch_failed   Queue rejected the job.
dispatch_error    Queue threw before returning a result.
```

`completed`, `failed`, `dispatch_failed`, and `dispatch_error` are terminal
for concurrency purposes, so finished or failed jobs do not consume active
slots until the TTL.

`dispatch_failed` and `dispatch_error` claims do not count as duplicates
either, because the App saw no worker start. A retry can claim the same `runKey`
again and dispatch it. The exception is a dispatch that GitHub rejected with a
422. Its claim stores `dispatchRejected` and still blocks the `runKey` until it
expires and the dedupe window ends.

If the App stops between the claim and the dispatch result, or cannot save that
result, the claim stays `claimed`. The same delivery may take it back, so its
retry is not lost. The first dispatch may have reached GitHub, or a slow App
may still be sending it, but only the worker that gets the claim starts the
review. The `local` adapter has no separate worker, so there a `claimed` claim
is not taken back.

The App's dispatch result does not replace a claim that is already `running`,
`completed` or `failed`: GitHub may have accepted a dispatch that the App saw
fail, and that worker keeps its claim. The exception is a duplicate that the App
lets run, in `warn` mode or with `REVIEWBOT_RUN_CONTROL_DEDUPE_ENABLED=false`:
the App opens a `completed` or `failed` claim again before it dispatches the
duplicate. It does not open a claim that is still `running`, so the worker of
such a duplicate exits without a review. An automatic retry, or a redelivery of
a delivery that still has a stored retry list, never opens one, because an
earlier attempt may have started a worker. Its worker may also exit without a
new review. Redeliver a `processed` delivery to run it again. A duplicate whose
own dispatch may have been accepted is not sent again automatically.

An inbox pass never repeats a job that a worker of the same delivery has started
under the same `runKey`, however old its claim is. The exception is a claim that
another delivery opened again and that has expired since. A comment command that
the App did not record as dispatched may run for a newer PR head, because the
head is part of the `runKey`. If GitHub may have accepted the first dispatch,
the pass also needs that delivery's own claim, still without a worker.

The central review-job runner updates `running` before it calls the provider
worker and then writes `completed` or `failed` when the worker returns. The
GitHub Actions worker therefore needs the job `runKey` plus run-control ledger
environment variables when durable claims are enabled. If the App uses a
non-default `REVIEWBOT_RUN_CONTROL_LEDGER_CLAIM_TTL_SECONDS`, set the same value
as a repository variable, because the worker renews the claim with it.

### Worker Duplicate-Dispatch Guard

GitHub `workflow_dispatch` is not idempotent. If a dispatch request times out
or fails after GitHub has already accepted it, App-side dispatch retries can
start more than one worker run for the same job and run key. When the
run-control ledger is enabled, the generic and responsiveness runners move the
job's claim to `running` and check the prior claim state in one atomic
statement, before any provider call. Until a claim expires, only one worker can
take it, even when the first one starts late. Starting also renews the claim's
expiry, so a claim that expired while its job was queued still admits only one.
Another worker that finds the claim `running`, `completed` or `failed` treats
itself as a duplicate dispatch and exits successfully without calling the
provider or posting a second review comment.

Two cases may still take a `running` or `failed` claim: a re-run of the same
GitHub Actions run, which keeps its run id, and any worker once the claim has
expired. A re-run of the same responsiveness workflow run may also take a
`completed` claim, because a failing benchmark completes it. Manual workflow
dispatches that mint a fresh `run_key` have no claim row and are unaffected.

The App may dispatch a claimed job twice, so it sends `claim_required=true`
whenever the job has a claim, also if an earlier dispatch made it. The worker
then starts the review only after it has taken the claim. If its ledger is
disabled, the claim row is missing or the lookup fails, the workflow run fails
without a provider call or a comment, and the claim can count toward the
concurrency caps until it expires. What to do depends on the cause:

- the lookup failed: re-run that workflow run;
- the ledger is disabled, the claim row is missing or the workers use another
  database: fix it, then comment the command again. A new comment gets a new claim.
  In `enforce` mode the same delivery can be refused as a duplicate.

Before you update an App that uses `warn` or `enforce` mode, or turn that mode on:

- update the worker workflows first, including your own copies of the template, so
  that they have the `claim_required` input. GitHub rejects the dispatch with a 422
  if they do not, and the App does not retry a 422;
- set the repository variable `REVIEWBOT_RUN_CONTROL_LEDGER_ENABLED=true` for the
  workers, with the same database as the App. Otherwise every claimed review
  stops.

To roll back, first roll back the App or set its run control to `off`, and then
the worker workflows.

Without `claim_required=true`, a worker with no ledger, no claim row or a failed
lookup runs normally. The App sends such a job when it holds no claim, and then
the webhook inbox does not retry an uncertain dispatch.

Private 6529.io admin surfaces can read recent or stale claim rows through:

```text
GET /api/admin/run-claims/recent?active=1&staleMinutes=120&limit=50
```

The route uses the same admin-auth bridge as other usage/admin endpoints and
sanitizes claim strings and metadata again before returning JSON. Dashboards
should use this endpoint instead of reading Aurora directly.

When command bursts hit run-control concurrency limits before dispatch, the
durable webhook inbox should move retryable deliveries to `retry_pending`.
Operators can inspect those rows with:

```text
GET /api/admin/webhook-inbox/recent?status=active&limit=50
```

The inbox also moves a delivery to `retry_pending` when a GitHub Actions API
dispatch failed for a temporary reason: a network error, a timeout, or a 429,
500, 502, 503 or 504 response. After `REVIEWBOT_WEBHOOK_INBOX_MAX_ATTEMPTS`
attempts the delivery becomes `failed`. Other rejections and `gh` CLI dispatch
failures are not retried automatically.

A delivery is also retried when the claim lookup failed and the job was held
back for that reason. `enforce` mode holds back every such job, and `warn` mode
only a retry, even if the job was never sent. If the lookups fail until the
last attempt, redeliver the delivery. Two servers that poll at the same moment
cannot take the same delivery.

After a network error, a timeout, or a 500, 502 or 504 response, GitHub may
still have accepted the dispatch. The App sends such a job again, in the same
request or from the inbox, only when it holds the job's run claim, and only
while its `runKey` stays the same. A connection that never opened is not such a
case, because GitHub got no request. If run control is off, the ledger is
disabled, or the PR head moved after a comment command, the job is not
retried. If the review did not run, redeliver the delivery or comment again. A
redelivery is a new request, so it does not need the same `runKey`. It sends
all jobs of a finished delivery, so without run claims, reviews that already
ran are paid for again.

The delivery row stores which jobs may run again, in `retryJobs` inside
`normalized_event`. A retry skips the delivery's other jobs, so accepted jobs
and permanent rejections such as a 422 are not dispatched again. A redelivery of
the same delivery ID follows the list too, until the delivery is `processed` or
`ignored`. After that, a redelivery starts over with all its jobs, and run
claims are what stop duplicates. Redelivering a `processed`, `ignored` or
`failed` delivery gives it new attempts. A retry is dropped if its review kind,
provider or model is no longer configured when it runs.

## Durable Table

Print the canonical schema:

```bash
npm run ledger:schema
```

Apply it from a configured operator environment:

```bash
npm run ledger:schema -- -- --apply
```

The run-claim table stores operational routing data only. It must not store
prompts, diffs, provider responses, raw webhook payloads, worker output, or
credentials.

Status-update metadata is also operational diagnostic data. String metadata
values redact common bearer, GitHub, provider-key, alert-webhook, AWS
access-key id, and private-key shapes before the update is written, but raw
claim rows should still stay private.

## Dogfood Verification

The built-in Aurora-backed claimer has been smoke-tested against the isolated
dogfood ledger with a synthetic operator job:

- first claim returned `run_control_claimed`;
- duplicate claim for the same `runKey` returned `duplicate_run`;
- worker-style status update marked the claim `completed`;
- aggregate status verification showed one completed synthetic claim and no
  active stuck claims.

Keep live resource identifiers, exact run keys, and operator environment files
out of public release notes. Store them in the private operator evidence
record.

## Webhook Response

Webhook responses include a `runControl` summary when jobs reach this stage.
Denied jobs appear in `deniedJobs` with their run-control code, while
dispatchable jobs appear in `jobs`.

Common codes:

```text
run_control_off
run_control_claimed
duplicate_run
concurrency_limit_exceeded
run_control_snapshot_unavailable
run_control_claim_failed
claim_conflict
```

## Preflight

`npm run preflight` validates run-control mode, dedupe TTL, and concurrency
cap values without calling the database. It warns when run control is disabled.
Use `npm run preflight -- -- --strict` before production changes when warnings
should block release.
