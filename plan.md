# Deploying the notification worker on Koyeb

Plan for putting the notification worker into production on **Koyeb**, with the **Supabase** project
it needs. It follows the rest of the stack in `docs/deployment.md` (Cloudflare Worker frontend,
Render backend, Neon PostgreSQL, Cloudinary), so "the Worker" in that document means the Cloudflare
Worker. Here it is always the **notification worker**.

Facts below were checked against the official docs on 2026-12-09 (links at the end). Anything the
docs did not confirm is marked **⚠ Verify** with the exact test to run.

---

## 1. What runs where

```
 Browser ──(signed-in BFF calls)──▶ Cloudflare Worker ──▶ Render (Quarkus) ──▶ Neon PostgreSQL
    ▲                                      │ mints 5-min realtime token             ▲   (source of truth:
    │ private Broadcast                    ▼                                        │    notifications,
    │ topic notifications:<account>   Supabase Realtime ◀──(HTTPS broadcast)── Koyeb notification worker
    └──────────────────────────────────────┘                                  polls notification_outbox
                                                                              and author_activity_signals
```

- The worker **never talks to Supabase's database**. It reads and writes **Neon** (the app database)
  and makes **HTTPS calls to Supabase Realtime**. Supabase holds nothing durable.
- If the worker is down, nothing is lost: the inbox in Neon is correct, the bell refreshes when the
  tab regains focus, and rows are delivered when the worker comes back. Only live like-toasts older
  than 60 seconds are dropped by design.
- The worker needs **no** `ZUKX_SERVICE_SIGNING_SECRET`, Google, or Cloudinary values.

---

## 2. Decisions to make before starting

### 2.1 Neon free-tier compute will probably not survive a frequent poller (biggest risk)

The worker now polls every **12 seconds** by default (`WORKER_POLL_INTERVAL=12s`), down from 1 second, to cut the number of queries. **That alone does not save compute hours:** Neon suspends the compute only after 5 minutes without activity, so a query every 12 seconds keeps it awake just as a query every second does. The estimate below therefore still applies. Notifications can appear up to about 12 seconds late, and the retry delays (2s, 10s, 45s) effectively round up to the next poll. Neon's Free plan gives **100
CU-hours per project per month** and suspends the compute after **5 minutes of inactivity, which
cannot be changed on Free**. The docs do not say what counts as activity, but a query every 12 seconds is
continuous activity, so assume the compute stays awake all month:

- 0.25 CU × 24 h × 30 d ≈ **180 CU-hours**, which is more than the 100 included. The quota runs out
  around day 17.
- Neon then **suspends the compute for the whole project**, so the **backend goes down too**, not
  just the worker.

Options (pick one before go-live):

| Option | What it costs | Effect |
| --- | --- | --- |
| **A. Move the Neon project to a paid plan** (recommended) | Usage-based, roughly $0.106 per CU-hour from third-party pricing pages, so around $19/month for an always-on 0.25 CU. **⚠ Verify on neon.com/pricing.** | Nothing else changes. Simplest and safest. |
| **B. Poll much less often** | Free | The 12s default is already in place and does not help. A 1–5 minute interval still wakes the compute for at least 5 minutes each time. Only an interval of about 30 minutes or more cuts usage substantially, which makes notifications effectively non-live. Not recommended. |
| **C. Change the design** so the backend wakes the worker after a commit and the worker polls only as a slow safety net | Code work (new authenticated endpoint on the worker, call from Quarkus) | Lets Neon sleep when the site is idle. Worth doing later if cost matters. Out of scope for this deployment. |

**Measure rather than guess:** after the first 48 hours, open Neon console → Monitoring and check
compute hours and whether the compute ever suspends. Until then, treat option A as the default.

### 2.2 Koyeb cannot run this on the free instance

- The **Free Instance is web-service only**, one per organization, only in Frankfurt or Washington
  D.C., and **scales to zero after 1 hour without traffic with no way to disable it**. A sleeping
  worker does not poll, so live notifications stop.
- Use a paid instance. Recommended: **Eco nano (0.1 vCPU, 256 MB, about $1.61/month)** in
  **Singapore**, next to Neon and Render. Eco is listed for Washington D.C., Frankfurt and Singapore.
  A Go binary on distroless needs well under 256 MB. If Eco is not offered for the service type you
  pick, use **Standard nano (0.25 vCPU, 256 MB, about $2.68/month)**.
- **⚠ Verify** in the Koyeb UI that the chosen instance type is selectable for the chosen service
  type (the docs only state that the Free instance cannot be a worker).

### 2.3 Web service or worker service type on Koyeb

| | Web Service (recommended) | Worker Service |
| --- | --- | --- |
| Health checks | Yes. HTTP check on `/healthz` restarts the instance if the database stops answering or polling stalls. | Docs say health checks are only relevant for web services. Nothing restarts a stalled process. |
| Public URL | Yes, `*.koyeb.app`. It only serves `ok` or `503` on `/healthz` and exposes no data. | None. |
| Scale-to-zero | Only if you opt in (Standard instances with min instances 0). Keep min instances at 1. | Not exposed to the internet, so not applicable. |

The README's health-check design (`/healthz` on port 8080) assumes a web service, so this plan uses
the **Web Service** type. The public hostname can double as an external uptime-monitor target.

### 2.4 Which Supabase key the worker publishes with

Supabase is moving from the legacy JWT keys (`anon`, `service_role`) to new keys
(`sb_publishable_…`, `sb_secret_…`). The legacy keys still work and are planned for deprecation in
**early 2027**. Supabase documents that new keys are **not JWTs** and belong in the `apikey` header
only.

**Decision: use the new `sb_secret_…` key** (the project is on Supabase Cloud). The worker now sends
only the `apikey` header for `sb_secret_…` and `sb_publishable_…` keys (change **C1**, done) and keeps
sending `Authorization: Bearer` for a legacy JWT key. The legacy `service_role` key is only a
fallback if the smoke test in 5.6 unexpectedly fails; do not build on it, because of the early-2027
deprecation.

The worker also refuses to start unless `SUPABASE_URL` is `https://` (plain `http://` only for a local
gateway) and never follows a redirect, so the key cannot be sent to another host.

---

## 3. Prerequisites

1. **Commit and push the worker repo.** `notification-worker` is its own Git repo with **no commits
   yet** (`git log` reports an empty `main`). Koyeb builds from GitHub, so commit everything except
   `.env` (already gitignored) and push to a GitHub repository. Use a private repo; the history must
   never contain a real key or password.
2. **Neon has the current schema.** Flyway must have applied **V1 to V5** through the direct (non
   pooled) endpoint as the owner role. V4 adds like notifications and V5 deletes any existing
   self-likes. Apply migrations before deploying new backend or worker code.
3. **The backend's runtime role can use the engagement tables.** The grant list in
   `docs/deployment.md` stops at the V1 tables, so without more grants the backend cannot write
   comments, likes or notifications and the worker has nothing to send. As the Neon owner role:

   ```sql
   GRANT SELECT, INSERT, UPDATE, DELETE ON TABLE
     public.post_likes, public.comments, public.comment_likes, public.bookmarks,
     public.notifications, public.notification_outbox, public.author_activity_signals
     TO zukx_app;
   ```

   Also set `ZUKX_NOTIFICATION_BOUNDARY_SECRET` on Render (32 or more characters).
4. **Accounts:** Koyeb (with a payment method, since Free cannot run this), Supabase, and GitHub
   access for Koyeb to the worker repository.

---

## 4. Order of operations

1. Decide 2.1 (Neon plan) and 2.4 (key type).
2. Neon: confirm migrations, add grants, create the `zukx_worker` role (section 6).
3. Supabase: project, private-only Realtime, policy, keys (section 5).
4. Run the Supabase smoke test (5.6) with the publisher key from your machine.
5. Push the worker repo to GitHub (section 3.1).
6. Koyeb: create the service with the env vars from section 8 (section 7).
7. Set the Supabase variables on the Cloudflare Worker and Render, redeploy both (section 8.2).
8. Run the end-to-end checks (section 9).

Do steps 2 and 3 before 6. A worker that starts with `WORKER_BROADCASTER=supabase` and an unusable
key will mark rows as retrying, then failed after four attempts.

---

## 5. Supabase setup

Free plan is enough to start: 200 concurrent connections, 100 messages per second, 2 million
messages per month. A notification is one message to one recipient, so volume stays small.

### 5.1 Create the project

1. Create a project in **Singapore** (closest to Neon, Render and Koyeb Singapore). The database
   password is irrelevant here because nothing connects to this database.
2. **⚠ Verify** the Free plan's inactivity pause rule on supabase.com/pricing. Free projects are
   paused after a period of inactivity, and a paused project stops serving Realtime. If pausing
   applies and Realtime traffic does not count as activity, either upgrade or add a weekly keep-alive.

### 5.2 Make Realtime private-only

Dashboard → **Realtime → Settings** → set **Allow public access to channels** to **Disabled**.
Connected clients are dropped when you change it, so do it before launch.

### 5.3 Add the access policy

In **SQL Editor**, run once (the same policy ships locally in
`backend/scripts/supabase-realtime-policy.sql`):

```sql
create policy "read own notifications topic"
on realtime.messages
for select
to authenticated
using (
  realtime.messages.extension = 'broadcast'
  and (select realtime.topic()) = 'notifications:' || (select auth.uid())::text
);
```

- Do **not** run `ALTER TABLE realtime.messages ENABLE ROW LEVEL SECURITY`; it is already on and
  the statement fails.
- There is **no insert policy on purpose**: browsers cannot publish. Only the worker publishes,
  using the server key.
- With public access off and no matching policy, clients connect but receive nothing.

### 5.4 Collect the values

All keys: dashboard → **Project Settings → API Keys**. The project URL is in the **Connect** dialog.

| You need | Where it goes | Note |
| --- | --- | --- |
| Project URL `https://<ref>.supabase.co` | Worker `SUPABASE_URL`; frontend `NEXT_PUBLIC_SUPABASE_URL` | Not secret |
| Publishable key (`sb_publishable_…`, or legacy `anon`) | Frontend `NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY` | Public by design |
| Secret key (`sb_secret_…`, or legacy `service_role`) | Worker `SUPABASE_PUBLISHER_KEY` | Server only, never in the browser |
| JWT secret used to mint the browser token | Frontend `ZUKX_SUPABASE_JWT_SECRET` | See 5.5 |

### 5.5 The browser token (what to watch)

The Cloudflare Worker mints a 5-minute HS256 token (`sub` = account id, `role` and `aud` both
`authenticated`) signed with `ZUKX_SUPABASE_JWT_SECRET`, and the browser uses it to join its own
private topic. Supabase now recommends asymmetric signing keys and calls the legacy HS256 secret
"no longer recommended, available for backward compatibility". The docs do **not** say whether a
self-minted HS256 token is still accepted by Realtime on a new project, so test it (5.7).

**Never use the project's legacy JWT secret for this.** That secret also signs the legacy `anon` and
`service_role` keys, so if it leaked from the frontend, anyone could mint a `service_role` token and
get full access to the project, not just a Realtime token. Use a secret that is yours and signs
nothing else:

1. **Do this (Path B), verified on a real Supabase Cloud project:** generate your own secret
   (`openssl rand -base64 32` or similar), import it as a shared-secret (HS256) signing key in
   Settings → **JWT Keys**, and use it as `ZUKX_SUPABASE_JWT_SECRET`. Two things were learned by
   testing and are easy to miss: the key must be **in use** (a `standby` key is rejected with
   `JwtSignatureError`), and tokens must carry that key's id as the JWT `kid` header, which the
   frontend reads from `ZUKX_SUPABASE_JWT_KID`. Without the `kid`, Realtime cannot find the key. Keep the
   secret only in the Cloudflare Worker's secrets. With this in place a token for one account can
   join its own `notifications:<id>` topic, is refused on anyone else's topic, and a forged token
   is refused.
2. If the dashboard cannot import a shared secret, or Realtime rejects the token in 5.7, use the
   asymmetric option: mint ES256 tokens with an imported private key (change **C3**). That is also
   the long-term direction, and it needs no shared secret at all.
3. Rotation: create a new signing key, switch `ZUKX_SUPABASE_JWT_SECRET`, deploy, then revoke the old
   key. Tokens live 5 minutes, so nothing else is affected.

**Limit the blast radius.** Keep this Supabase project **dedicated to Realtime with no tables of your
own** (all application data is in Neon). Then even a minted `authenticated` token can reach nothing
except what the RLS policy in 5.3 allows: reading its own `notifications:<account id>` topic.

### 5.6 Smoke test the publisher key (before the worker exists)

```sh
curl -i -X POST "$SUPABASE_URL/realtime/v1/api/broadcast" \
  -H "apikey: $SUPABASE_PUBLISHER_KEY" \
  -H "Authorization: Bearer $SUPABASE_PUBLISHER_KEY" \
  -H "Content-Type: application/json" \
  -d '{"messages":[{"topic":"notifications:00000000-0000-0000-0000-000000000000","event":"inbox_changed","private":true,"payload":{"notificationId":"smoke"}}]}'
```

- A `2xx` means the key and endpoint are accepted. A `401` or `403` means wrong key type or header
  (see 2.4). Repeat without the `Authorization` line to see whether `sb_secret_…` needs it omitted.
- **⚠ Verify delivery, not just acceptance.** Supabase's docs show the `private` flag as a query
  parameter on the single-event endpoint (`/realtime/v1/api/broadcast/{topic}/events/{event}?private=true`)
  and do not mention a per-message `private` field in the batch body the worker uses. It worked
  against the local Realtime from `backend/compose.yaml`. If the end-to-end test in 9.2 shows the
  badge never updates live while the request returns `2xx`, apply change **C2**.

### 5.7 Smoke test the browser token

After the frontend has the Supabase variables (section 8.2), sign in, open DevTools → Network, and
look for the Realtime WebSocket on `<ref>.supabase.co`. It must stay open and the page must not log
a `CHANNEL_ERROR`. If it errors, revisit 5.5 and 5.3.

---

## 6. Neon setup for the worker

The worker connects to the **same Neon database as the backend**, with its own least-privilege
role. Do this as the database owner through the **direct** endpoint.

1. Generate a password with no characters that need URL-encoding, and keep it in your password
   manager. Neon requires a plaintext password with enough entropy:

   ```sh
   openssl rand -hex 24
   ```

2. Create the role and grants with the repo script (creates `zukx_worker`, revokes everything, then
   grants column-level access that excludes `comments.body`). Run it with `psql`, not the Neon SQL
   editor, because `ALTER ROLE … PASSWORD` text is recorded in `pg_stat_statements`:

   ```sh
   psql "$NEON_DIRECT_OWNER_URL" \
     -v worker_password="'<the generated password>'" \
     -f backend/scripts/worker-role.sql
   ```

   A role created with SQL gets only basic `public` schema privileges, which is what we want.
   Do not create it from the Neon console or CLI without scoping, because those roles receive
   `neon_superuser`.
3. Re-run `worker-role.sql` after any migration that adds tables the worker reads.
4. Check the role from `psql` using the worker URL:

   ```sql
   SELECT count(*) FROM notification_outbox;   -- works
   SELECT body FROM comments LIMIT 1;           -- must fail: permission denied
   ```

   Locally the same grants were exercised against the migrated test database, including the new
   like-notification queries, and all worker tests passed under the restricted role.

### 6.1 Connection string

Use the **direct** endpoint (hostname without `-pooler`) for the worker. It holds at most 3
connections, so it does not need a pooler:

```
postgres://zukx_worker:<password>@ep-<name>-<id>.<region>.aws.neon.tech/<database>?sslmode=require
```

- `sslmode=require` is enough. Neon recommends `verify-full`, which needs the CA path
  (`/etc/ssl/certs/ca-certificates.crt` on Debian-like systems); the distroless image has no
  `psql` but does carry CA roots, so `require` is the lowest-friction choice. Omit the
  `channel_binding=require` that Neon's generated string adds. It is optional.
- If you ever must use the `-pooler` endpoint: Neon's pooler is PgBouncer in **transaction mode**.
  Protocol-level prepared statements are supported by PgBouncer 1.22 or newer, but the docs do not
  state which version Neon runs. To be safe, append `&default_query_exec_mode=simple_protocol`,
  which pgx reads from the URL and which avoids prepared statements entirely. **⚠ Verify** with a
  few minutes of logs showing no `prepared statement` errors.
- Neon's IP allow-list is a Scale-plan feature; leave it off. Koyeb's outbound IPs are not fixed.

---

## 7. Koyeb setup

### 7.1 Create the service (dashboard)

1. **Create Service → GitHub**, pick the worker repository and branch (`main`). Leave
   auto-deploy on push enabled if you want deploys on every merge, or turn it off for manual
   releases.
2. **Builder:** Dockerfile. Dockerfile path `Dockerfile`. If the worker lives in a subfolder of a
   larger repository, set the **Work directory** to `notification-worker` (the Dockerfile already
   uses the folder as its build context).
3. **Service type:** Web Service (see 2.3).
4. **Instance:** Eco nano, or Standard nano (see 2.2). **Region:** Singapore.
5. **Scaling:** minimum 1, maximum 1. Two instances is also safe because of `FOR UPDATE SKIP LOCKED`
   and per-row leases, but one is enough. **Never set minimum to 0.**
6. **Exposed port:** `8080`, protocol HTTP, route `/`.
7. **Health check:** HTTP, port `8080`, path `/healthz`. Koyeb's defaults (5 s grace period, 60 s
   interval, 5 s timeout, restart after 3 failures) suit this. The handler reports unhealthy when
   Neon does not answer within 2 s or polling has not progressed for `10 × poll interval + 30 s`.
8. **Environment variables:** add the table in section 8.1. Store the three sensitive values as
   **Koyeb Secrets** and reference them as `{{ secret.NAME }}`.
9. Deploy. Wait for the instance to become Healthy.

### 7.2 Optional: the same with the Koyeb CLI

The CLI help text was only partly confirmed, so run `koyeb services create --help` first and check
each flag. The shape is:

```sh
koyeb secret create worker-database-url      # prompts for the value
koyeb secret create supabase-publisher-key

koyeb app init zukx-notification-worker \
  --git github.com/<owner>/<worker-repo> --git-branch main \
  --git-builder docker --git-docker-dockerfile Dockerfile \
  --instance-type eco-nano --regions sin \
  --min-scale 1 --max-scale 1 \
  --ports 8080:http --routes /:8080 --checks 8080:http:/healthz \
  --env WORKER_BROADCASTER=supabase \
  --env SUPABASE_URL=https://<ref>.supabase.co \
  --env 'WORKER_DATABASE_URL={{ secret.worker-database-url }}' \
  --env 'SUPABASE_PUBLISHER_KEY={{ secret.supabase-publisher-key }}'
```

### 7.3 Behaviour to expect

- Instance stop sends `SIGTERM` with a 30-second grace period. The worker finishes its shutdown in
  about 5 seconds, and rolling deploys briefly run two instances, which is safe.
- The image is a static Go binary on distroless (`nonroot`), so the container has no shell.
  Debug with logs.

---

## 8. Environment variables

### 8.1 Notification worker (Koyeb)

| Name | Value | Secret | Notes |
| --- | --- | --- | --- |
| `WORKER_DATABASE_URL` | Neon direct URL for `zukx_worker` (6.1) | **Yes** | Required |
| `WORKER_BROADCASTER` | `supabase` | No | Default `noop` silently drops signals, so set this explicitly |
| `SUPABASE_URL` | `https://<ref>.supabase.co` | No | Required when broadcaster is `supabase` |
| `SUPABASE_PUBLISHER_KEY` | Supabase secret key (2.4, 5.4) | **Yes** | Required when broadcaster is `supabase`; never log or ship it |
| `WORKER_POLL_INTERVAL` | `12s` (default) | No | Minimum 100 ms. See 2.1: it does not let Neon sleep |
| `WORKER_DB_MAX_CONNS` | `3` (default) | No | Range 1 to 20; keep small |
| `WORKER_BATCH_SIZE` | `10` (default) | No | Rows claimed per poll, 1 to 100 |
| `WORKER_SEND_TIMEOUT` | `3s` (default) | No | One provider call, 200ms to 30s |
| `WORKER_LEASE` | `60s` (default) | No | Must be at least batch size x send timeout + 15s; startup fails otherwise |
| `WORKER_HEALTH_PORT` | leave unset (8080) | No | Must match the exposed port and health check |

Do not set `PORT`. The worker reads `WORKER_HEALTH_PORT`. The worker fails fast at startup with a
message naming the missing variable, never a value.

### 8.2 Other services that must be updated for live notifications to work

| Where | Name | Value |
| --- | --- | --- |
| Cloudflare Worker (build variable, because `NEXT_PUBLIC_` values are inlined at build) | `NEXT_PUBLIC_SUPABASE_URL` | Project URL |
| Cloudflare Worker (build variable) | `NEXT_PUBLIC_SUPABASE_PUBLISHABLE_KEY` | Publishable key |
| Cloudflare Worker (encrypted secret) | `ZUKX_SUPABASE_JWT_SECRET` | JWT secret from 5.5 |
| Cloudflare Worker (variable) | `ZUKX_SUPABASE_JWT_KID` | Id of the imported signing key (5.5); required |
| Render | `ZUKX_NOTIFICATION_BOUNDARY_SECRET` | `openssl rand -hex 32` |

Redeploy the Cloudflare Worker after changing the build variables. Without the Supabase names the bell
still works and refreshes when the tab regains focus, so live updates fail soft.
`docs/deployment.md` does not list these yet and should be updated.

---

## 9. Verification

### 9.1 After the Koyeb deploy

1. Logs show `{"msg":"worker started","broadcaster":"supabase","poll":"12s"}` and no `poll failed`.
2. `curl -i https://<service>.koyeb.app/healthz` returns `200 ok`.
3. In Neon, as the owner role:

   ```sql
   SELECT state, count(*) FROM notification_outbox GROUP BY state;
   -- 1 pending, 2 published, 3 skipped, 4 failed
   ```

   Pending rows should be near zero and failed rows should not grow.

### 9.2 End to end

Use two accounts: **A** (an author with a published article) and **B** (any reader).

| Step | Expected |
| --- | --- |
| A signs in and opens any page with the bell | WebSocket to Supabase stays open |
| B comments on A's article | A's badge goes up within about 1 to 2 seconds, no refresh |
| B replies to one of A's comments | Same, and the item reads "replied to your comment" |
| B likes A's article, then a comment | Badge goes up; the inbox shows "liked" items |
| A turns on live activity toasts and B likes again | Toast appears (this is a different signal, `activity_like`) |
| B uses a second browser profile that is signed in as someone else | That profile gets nothing for A's topic |
| Stop the Koyeb service, B comments, start it again | The inbox is correct immediately; the live badge updates once the worker is back |

### 9.3 If something fails

| Symptom | Likely cause and check |
| --- | --- |
| Instance never becomes Healthy | Wrong health-check port or path; `WORKER_HEALTH_PORT` mismatch; startup error in logs naming a variable |
| `poll failed` repeating | Bad `WORKER_DATABASE_URL`, role missing, or Neon compute suspended (quota, see 2.1) |
| Rows stay `pending` with `attempts` rising | Supabase rejects the publish. Check the error code in logs (`http_401`, `http_403`, `timeout`); see 2.4 and 5.6 |
| Rows `published` but badge never updates live | Private flag or token problem: re-check 5.3, 5.5, 5.6 (change C2) |
| Badge updates only on tab focus | Frontend Supabase variables missing or the WebSocket is erroring (5.7) |
| `permission denied for table …` in the worker | Re-run `worker-role.sql`; a new table or column was added |
| Many rows `skipped` | Expected when the comment was removed, the article unpublished, or the author went private |

---

## 10. Code and documentation changes this plan may require

C1 is done. The others have not been made; they are listed so they are not forgotten.

| ID | Change | When |
| --- | --- | --- |
| C1 | In `internal/broadcast/client.go`, send only `apikey` (no `Authorization: Bearer`) when the key starts with `sb_secret_` or `sb_publishable_` | **Done** |
| C2 | Switch to the documented single-event endpoint with `?private=true`, or verify the batch `private` field is honored on hosted Supabase | Only if 5.6 or 9.2 shows delivery failing |
| C3 | Mint ES256 tokens in `realtime-token/route.ts` with an imported private key | Only if no HS256 option in 5.5 is accepted |
| C4 | Update the "Deploying on Koyeb" section of `README.md` (pooler advice, Web Service type, instance type) | After go-live |
| C5 | Update `docs/deployment.md`: engagement table grants, new env names, Koyeb and Supabase sections | After go-live |
| C6 | Option C in 2.1 (backend-triggered wake-up) | Only if Neon compute cost matters |

---

## 11. Operations

- **Logs:** Koyeb service logs. They are JSON and contain ids, attempt counts and error codes only,
  never keys, URLs with credentials, tokens or comment text.
- **Alerts:** point an external uptime monitor at `https://<service>.koyeb.app/healthz`. Also watch
  Neon compute hours and, on the first day, `failed` rows in `notification_outbox`.
- **Rotate the Supabase key:** create the new key, update the Koyeb secret, redeploy, then revoke the
  old key. In-flight rows retry, so nothing is lost.
- **Rotate the database password:** `ALTER ROLE zukx_worker PASSWORD …` through `psql`, update the
  Koyeb secret, redeploy.
- **Rotate the browser JWT secret:** update `ZUKX_SUPABASE_JWT_SECRET` and redeploy the Cloudflare
  Worker. Live sessions reconnect within 5 minutes.
- **Roll back:** redeploy the previous Koyeb deployment. The schema is shared with the backend, so
  roll back code only to versions compatible with the migrated schema.
- **Kill switch:** set `WORKER_BROADCASTER=noop`. It accepts every signal and marks rows published
  without sending anything, so those live signals are lost, but the inbox stays correct.
- **Cost summary:** Koyeb Eco nano about $1.61/month, Supabase Free, plus the Neon decision in 2.1.

---

## 12. Sources

- Koyeb: [instances and free instance](https://www.koyeb.com/docs/reference/instances) ·
  [scale-to-zero](https://www.koyeb.com/docs/run-and-scale/scale-to-zero) ·
  [health checks](https://www.koyeb.com/docs/run-and-scale/health-checks) ·
  [web vs worker services](https://www.koyeb.com/docs/reference/services) ·
  [regions](https://www.koyeb.com/docs/reference/regions) ·
  [deploy with Git](https://www.koyeb.com/docs/build-and-deploy/deploy-with-git) ·
  [environment variables and secrets](https://www.koyeb.com/docs/build-and-deploy/environment-variables) ·
  [CLI reference](https://www.koyeb.com/docs/build-and-deploy/cli/reference)
- Neon: [plans](https://neon.com/docs/introduction/plans) ·
  [connection pooling](https://neon.com/docs/connect/connection-pooling) ·
  [scale to zero](https://neon.com/docs/introduction/scale-to-zero) ·
  [roles](https://neon.com/docs/manage/roles) ·
  [secure connections](https://neon.com/docs/connect/connect-securely)
- Supabase: [Realtime authorization](https://supabase.com/docs/guides/realtime/authorization) ·
  [Broadcast](https://supabase.com/docs/guides/realtime/broadcast) ·
  [API keys](https://supabase.com/docs/guides/api/api-keys) ·
  [JWT signing keys](https://supabase.com/docs/guides/auth/signing-keys) ·
  [Realtime limits](https://supabase.com/docs/guides/realtime/limits)
