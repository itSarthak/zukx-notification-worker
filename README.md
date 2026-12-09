# ZUKX notification worker

Small Go service that polls `notification_outbox` and sends a private Supabase Realtime
`inbox_changed` signal so the reader's browser reloads its own inbox. The inbox in
PostgreSQL is the source of truth: if a signal fails, nothing is lost. There is no email
fallback.

## Setup

Requires Go 1.25 or newer. Enable the tracked pre-commit hook once per checkout:

```sh
git config core.hooksPath .githooks
```

The hook runs `gofmt -l .` and `go vet ./...` and blocks the commit when either fails.
Run the same checks by hand:

```sh
gofmt -l .
go vet ./...
go test ./...
```

## Configuration (names only)

| Name                     | Purpose                                          |
| ------------------------ | ------------------------------------------------ |
| `WORKER_DATABASE_URL`    | PostgreSQL connection for the `zukx_worker` role |
| `WORKER_BROADCASTER`     | Required: `supabase`, or `noop` to accept signals without sending (no default, on purpose) |
| `SUPABASE_URL`           | Supabase project origin; must be `https://` (plain `http://` only for a local gateway) and is never redirected |
| `SUPABASE_PUBLISHER_KEY` | Server-held publisher key; never log or ship it  |
| `WORKER_HEALTH_PORT`     | Port for the health endpoint (default `8080`)    |
| `WORKER_POLL_INTERVAL`   | Poll interval (default `12s`, so a notification can take up to about 12s to appear live; minimum `100ms`) |
| `WORKER_DB_MAX_CONNS`    | Connection pool limit (default `3`)              |
| `WORKER_BATCH_SIZE`      | Rows claimed per poll (default `10`, max `100`)  |
| `WORKER_SEND_TIMEOUT`    | Timeout of one provider call (default `3s`)      |
| `WORKER_LEASE`           | Row lease (default `60s`); must be at least batch size x send timeout + 15s, or the worker refuses to start |

## Run locally

```sh
cd ../backend && docker compose --profile worker up notification-worker
```

or directly (the `zukx_worker` role comes from `backend/scripts/worker-role.sql`):

```sh
WORKER_DATABASE_URL='postgres://zukx_worker:…@127.0.0.1:25432/zukx' go run ./cmd/worker
```

`WORKER_BROADCASTER=noop` (set it explicitly; there is no default) accepts every signal without sending anything, so
local development and tests need no Supabase project.

The tests use the migrated PostgreSQL test database (`WORKER_TEST_DATABASE_URL`, default
`postgres://zukx_test:…@127.0.0.1:15432/zukx_test`) and skip when it is unreachable. Set
`WORKER_TEST_WORKER_URL` to a `zukx_worker` connection to also check that role's grants.

## Behavior

- **Claim and lease.** One statement selects due rows with `FOR UPDATE SKIP LOCKED` and sets a
  per-row lease token, and it commits before any network call. Two workers never take the same
  row, and a lease that expires (worker crash) makes the row claimable again. A stale holder
  cannot record a result: every update is conditional on its own lease token.
- **Retries.** Failures retry after 2 s, 10 s and 45 s (up to 25% jitter, `Retry-After` honored
  and capped at 2 minutes). The fourth failure ends the row as `failed`. There is no email
  fallback; the inbox in PostgreSQL stays correct and the browser also refreshes on focus.
- **Eligibility.** Immediately before sending, the worker re-checks that the comment (an article like has none) is live and
  its article is published by a public author. Otherwise the row ends as `skipped`.
- **Like toasts.** Signals older than 60 s expire unsent. Fresh ones are marked published when
  claimed, so a toast is sent at most once and never replayed.
- **Cleanup.** Published and skipped rows are deleted after 7 days, failed rows after 30, and
  finished signals after an hour. The `notifications` rows themselves are kept.
- **Logging.** Notification ids, attempt counts and error codes only. Never keys, URLs with
  credentials, tokens, or comment text (the role cannot read `comments.body`).

## Supabase Realtime access policy

For local development the same policy ships as `backend/scripts/supabase-realtime-policy.sql`, and
`backend/compose.yaml` runs Realtime (see the backend README). The text below is for a hosted project.

The browser listens on a **private** Broadcast topic named `notifications:<account id>`. Nobody
else may read it, and browsers may not send on it. In the Supabase dashboard, turn off
"Allow public access" under Realtime settings, then run this once in the SQL editor:

```sql
-- A signed-in account may receive broadcasts only on its own topic.
create policy "read own notifications topic"
on realtime.messages
for select
to authenticated
using (
  realtime.messages.extension = 'broadcast'
  and (select realtime.topic()) = 'notifications:' || (select auth.uid())::text
);

-- No insert policy on purpose: browsers cannot publish. Only this worker publishes, through the
-- server-held key over the REST broadcast endpoint, which does not go through these policies.
```

The Next.js realtime-token route signs a 300 second token whose `sub` is the signed-in account, so
`auth.uid()` equals the account in the topic. The payload carries only ids (`notificationId` or
`postId`); the browser re-fetches counts and lists through the authenticated BFF, so a leaked
signal reveals nothing readable. Against the local Realtime from `backend/compose.yaml` this was
checked end to end: the owner received a published signal in about 8 ms, a second account was
refused on the first account's topic, and nothing leaked to its own topic. It has **not** been run
against a hosted Supabase project.

## Deploying on Koyeb

Run it as a **worker-style service that stays running**, not a scale-to-zero web service: the
polling loop is the process, so an instance that sleeps stops delivering signals.

- Build from `notification-worker/Dockerfile`. The image is a static binary on distroless.
- Choose an always-on instance type (the smallest paid or free always-on instance is plenty).
  Do not enable scale-to-zero or autoscaling below one instance. Running two instances is safe
  because of `SKIP LOCKED` and leases.
- Set secrets as environment variables in the service settings, never in the image or the repo:
  `WORKER_DATABASE_URL`, `SUPABASE_URL`, `SUPABASE_PUBLISHER_KEY`. Set
  `WORKER_BROADCASTER=supabase`.
- Health check: HTTP on port `8080`, path `/healthz`. It reports unhealthy when the database
  does not answer or polling stalled.
- Connection pool: keep `WORKER_DB_MAX_CONNS` small (default `3`) so the worker does not use up a
  managed database's connection limit; use the provider's pooled (transaction-mode) endpoint if
  available.
- Create the database role once after Flyway migrates, as the database owner:
  `psql "$DATABASE_URL" -v worker_password="'<secret>'" -f backend/scripts/worker-role.sql`.
  The password is required (the script stops without it), and the role can update only the queue
  processing columns.
