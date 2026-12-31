# Gateway operator commands

The current storage schema includes inbox/outbox, execution observation,
progress publications and delivery-attempt history. SQLite validates ordered
migrations and checksums through version 4; MySQL uses explicitly provisioned
version-6 DDL. MySQL startup performs no DDL or schema-version checks.
See [MySQL setup](mysql.md).
See [request status](request-status.md) and [DM setup](direct-messages.md).

SQLite and MySQL use the same Datly storage components and operator behavior.
Selecting a driver changes the connection and database preparation; the generated
components do not need to be rebuilt. SQLite retains its migration history,
while MySQL retains explicit provisioning. Both require one gateway process per
database; deployment exclusivity is an operational requirement.

## Validate configuration without storage or secrets

```sh
go run ./cmd/slack-ai-gateway validate-config --config examples/gateway.example.yaml --channel-id C_TEST
```

This command needs the complete runtime configuration, not just storage. It is
entirely offline: no database, token loading, login or API calls, including
when the runtime is active. It reports static policy, not verified membership or
granted scopes. The report names the chosen general/override/disabled rule and
its effective user scope. See [access policy](access-policy.md) for complete-rule
selection and the one-time configuration rewrite.

## SQLite commands

Run the SQLite commands below from the gateway repository. They operate only on the
gateway's SQLite database; they do not connect to Slack or Agently. Only the
`storage` configuration is needed. A minimal example is:

```yaml
storage:
  driver: sqlite
  path: ../db/gateway.sqlite
```

With YAML in `~/.slack-ai-gateway/config/`, this path places SQLite in the
application's `db/` directory. Relative database paths are resolved against the
configuration file; a full absolute path is also supported. `~` and environment
variables are not expanded in `storage.path`. See [local setup](../README.md#setup)
for copying a public example and explicitly creating these directories.
The gateway does not create parent directories. For a new installation, create
the configured parent directory explicitly, then use `run`: if the database file
is missing, it creates the file with mode `0600` and initializes the current schema
using the embedded migrations. It reports the full path after initialization.
This happens before loading credentials or connecting to Agently or Slack, so a
later authentication failure can leave an initialized
database ready for the next run.

Existing files must have a current, compatible gateway schema. `run` does not
initialize an existing empty file or upgrade an older schema. Use `migrate` for
offline initialization, including an existing empty file. The current SQLite source
uses the unchanged version-1 baseline, `002_delivery_attempt.sql` and
`003_delivery_attempt_diagnostics.sql`, followed by
`004_markdown_split_lineage.sql` and `005_elicitation.sql`. Explicit offline migration upgrades a
canonical version-1 through version-4 file without dropping its outbox, resolution
audit or existing attempt history. Unsupported earlier development histories remain
incompatible; they are neither silently rebaselined nor automatically deleted.
`migrate` can also create a database offline using only storage configuration. `status` and
`resolve-delivery` require an existing current database and never initialize one.

**Stop the gateway or live test before running these commands.** Only one gateway
process may use a database, including during startup recovery and administration.
SQLite's native locking protects database transactions; it does not enforce this
process-level requirement. The gateway does not create or use an application
`.lock` file. Files left by older versions are ignored and remain untouched.
Protect the database, its directory and backups: questions and answers are stored
even though `status` does not print them.

## Initialize a database offline

`run` initializes a missing file automatically. To initialize without credentials
or network access, or to initialize an existing empty file:

```sh
go run ./cmd/slack-ai-gateway migrate --config "$HOME/.slack-ai-gateway/config/gateway.local.yaml"
```

For a canonical version-1 database, `migrate` validates the original
`001_initial.sql` checksum and applies migrations 002 through 005 transactionally.
Migration 002 expands outgoing-message state/kind checks and creates attempt
history. Its table rebuild preserves existing outbox payloads, counters,
resolution rows, foreign keys and identity-sequence high-water marks.
Migration 003 adds nullable diagnostic columns and indexes without rebuilding
the attempt table or inventing historical facts. Migration 004 adds nullable
parent IDs, depth defaulting to zero and a parent index. Migration 005 adds
elicitation storage and retains outgoing messages and their delivery history.
A fresh database receives all five migrations. Unsupported development histories
or unrelated databases are rejected, not erased or reset.

Take consistent backups with no process using the database, using SQLite backup
facilities or preserving the complete database/WAL family. Do not copy only the
main file while writes are active. New files have mode `0600`; existing permissions
are not silently changed. Never point these commands at Agently's database.

## Inspect state

`status` and `resolve-delivery` support both storage drivers and do not contact
Slack or Agently. Stop the gateway first. For MySQL, configure `storage.dsn` and
its optional Scy `storage.secret`; these commands load that storage resource when
opening the database and never create a schema.

```sh
go run ./cmd/slack-ai-gateway status --config "$HOME/.slack-ai-gateway/config/gateway.local.yaml" --limit 100
```

Output is a consistent JSON metadata snapshot with six collections:
`integrations`, `gateway_jobs`, `conversation_bindings`, `slack_outgoing_messages`,
`slack_delivery_attempts` and `slack_agent_session_publications`. Each job combines execution, backend
observation and Slack progress metadata. Execution and progress states/reasons
remain distinct; completing backend work is not proof of Slack delivery.

Jobs include workspace/channel/thread IDs and the original Slack author ID;
outgoing messages include the Slack address for multi-channel diagnosis.
Prompt text, result text, protocol history, rendered replies and credentials are
excluded. IDs and principal/owner names can still be sensitive operational metadata.
Outgoing metadata also includes nullable `parent_outgoing_message_id` and
`markdown_split_depth`, preserving recovery ancestry independently of changing
part indices. The bounded snapshot may omit older ancestors; use the job-scoped
[recovery queries](markdown-recovery.md#investigation) for a complete tree.

Counts cover six independent state dimensions:
`gateway_job.gateway_execution_state`, `gateway_job.slack_progress_state`,
`conversation_binding.gateway_binding_state`,
`slack_outgoing_message.slack_delivery_state` and
`slack_agent_session_publication.slack_publication_state` and
`slack_delivery_attempt.outcome`.

Progress metadata includes desired/sent revisions, first/last confirmation,
retry/refresh/cooldown dates and `slack_progress_ack_latency_ms`. Unknown latency
is `null`; a confirmed publication may have a valid zero-millisecond latency.
Session metadata distinguishes the desired agent status, Slack's observed status
for this agent and the aggregate session status. `initial_integration_id` is the
original assignment anchor, while `status_source_job_id` identifies the
job whose author supplies the publication access context.

`limit` is 1–1000, default 100, **per table**, newest rows first. `counts` covers
all rows, not only those displayed. This is not a full audit export/search tool;
older blocked rows may not be in the displayed window. Diagnostic timestamp
fields retain Unix-millisecond numbers with `_ms` suffixes; absent ordinary dates
are `0`. Attempt-history `finished_at_ms`, `http_status`, `duration_ms` and
`details` are nullable so missing observations are not reported as measurements.
The diagnostic columns added in migration 003 are also nullable for old history;
`next_attempt_at_ms` preserves the retry date selected for that particular attempt.
New `details` values contain versioned diagnostic JSON; old plain summaries
remain readable strings. Descriptions may quote response content and are subject
to content retention.
`status` neither changes work state nor runs recovery.

| State | Meaning / action |
|---|---|
| Job `pending` | Accepted, awaiting a worker |
| Job `processing` | Claimed local work or an in-flight transcript read |
| Job `querying` | Query in flight or durable read reconciliation scheduled |
| Job `completed` | Result or local not-submitted notice persisted; not proof of Slack delivery or backend execution |
| Job `needs_review` | Historical execution state; startup closes its local thread handling automatically |
| Job `rejected` | Policy denied execution, an assignment changed, or local thread handling closed; inspect `gateway_execution_reason` |
| Delivery `pending` | Stored reply awaiting a claim or a bounded per-part retry deadline |
| Delivery `sending` | A durable claim exists; HTTP may not have started; recovery records uncertainty and preserves the budget |
| Delivery `delivery_unknown` | Legacy/interrupted unconfirmed send; automatic recovery schedules remaining attempts |
| Delivery `failed` | Legacy permanent failure; local finalization abandons it without another POST |
| Delivery `delivered` | Confirmed send, or operator assertion with a Slack timestamp |
| Delivery `abandoned` | Attempts ended without confirmed delivery; no more sends of this part |
| Delivery `skipped` | Remaining response part deliberately omitted after shortening or abandonment |

## Automatic closure of unresolved conversations

No operator action is required to end local handling of an unresolved execution.
The gateway closes that physical Slack thread locally instead of retaining an
indefinite execution blocker. The initiating job is `rejected`, its reason is
`conversation_closed:<cause>`, and its local finish date is recorded. Examples
are `conversation_closed:creation_unknown`,
`conversation_closed:reconciliation_deadline`,
`conversation_closed:backend_protocol_or_access_error`,
`conversation_closed:turn_identity_mismatch` and
`conversation_closed:interaction_requires_review`. Unsubmitted queued questions
are finished with `conversation_closed`. An unknown backend outcome is not
rewritten as `failed` or `canceled`.

The binding, when present, becomes `closed` with a stable `closed_at`. The job
marker also preserves closure when no binding was ever created. Startup closes
historical `needs_review` and interrupted uncertain creation before ordinary
unsubmitted-work cleanup. Submitted work is not closed only because it is old. It does not need a
working backend session for this repair. Repeated startup does not repeat the
notice or change the original finish dates.

The 20-minute uncertainty budget starts at the first unconfirmed observation,
stored in nullable `backend_observation_uncertain_since`. Repeated errors, status
updates and restarts preserve it, including downtime. Current confirmation clears
it. Confirmed queued/running work has no gateway lifetime cap. After uncertainty
expires, one final verification attempt has up to 120 seconds, including readiness
and cooldown waits. An interrupted final check may repeat after restart without
renewing the 20-minute window. There is no prompt replay or automatic backend
cancellation.
One collective durable notice distinguishes a possibly executed question from a
definitely unsubmitted one and directs the user to start a new Slack thread.
Queued questions do not run later and are not moved to the new conversation.
Late backend results cannot reopen the closed thread or add a late answer.

Further permitted messages in the closed thread receive a short local
not-submitted reply, without backend execution or a new native processing
indicator. A new top-level DM message or a new channel thread remains independent.
Existing progress messages receive final updates without `Elapsed`; an existing
native indicator is cleared through terminal `active` cleanup. The original
author's current policy still governs every publication. Slack failure cannot
prevent local closure. Its durable reply uses the same bounded outbox delivery
and accepted duplicate-risk policy as other replies.

After a newly committed runtime closure, the gateway emits `WARN` `thread_closed`
with `job_id`, `gateway_request_id` and the fixed cause. The storage confirmation
`thread_closure_persisted` also records `integration_id`, the persisted reason,
`closed_jobs` and `unsubmitted_jobs`; `thread_closures_recovered` records startup
counts. No prompt, answer, credential or raw backend error is logged. A failed
persistence operation is not reported as a successful closure. The existing
submission timestamp in `status` distinguishes possible submission from a queued
question that was never sent.
Ordinary denied questions are still rejected without execution; a normal policy
denial before submission does not close an otherwise valid conversation. A
missing scope or invalid identity is never bypassed, and unsupported user
interaction is never automatically approved. Slack authentication rejection still
stops the runtime. Permanent delivery failures retain their separate recovery
contract; do not delete rows or use ad-hoc SQL to reopen closed threads.

An assignment replaced or removed at startup closes its bindings and unfinished
work with `integration_changed` or `integration_removed`. This does not cancel a
backend run. The gateway retains delivered parts and uncertain-delivery audit,
stops pending ordinary responses, and records one closure notice per unfinished
physical Slack thread. A remaining authorized transport for that bot handles the
notice and terminal progress updates; otherwise publication fails locally.
`status --integration NAME` includes inactive assignment history. See
[assignment lifecycle](integrations.md#recorded-assignments-and-restarts).

## Slack intake deadlines and acknowledgements

The source gives durable admission a one-second context budget before requesting
an acknowledgement from Slack. A failed admission whose error includes
`context.DeadlineExceeded`, whose admission budget has expired, and whose parent
source is still running produces `slack_intake_timeout`. It skips ACK for that
attempt and continues receiving through the same Socket Mode client. The record
includes `event_id`, `envelope_id`, `duration_ms`, `retry_attempt`,
`reason=accept_budget_exceeded` and `ack_state=not_sent`; it excludes the raw
storage error and message contents.

This is evidence that the admission budget expired, not proof that the database
is healthy or that a transaction rolled back. A joined error can also contain
another database cause. The native transaction outcome remains unchanged. Other
intake failures keep the existing persistence-failure handling, and a separately
reported shared storage failure can still stop the process.

The source does not replay the prompt. If the attempt committed, ordinary durable
claims or the shared reconciliation discover its job. A subsequent Slack retry
uses the existing global `slack_event_id` deduplication and acknowledges its own
envelope. If the attempt did not persist, a later retry can be admitted normally.
A successful durable admission follows the normal ACK path even when its child
context expires immediately afterward. Access checks and ignored-event handling
retain their existing behavior.

Slack retries are not an indefinitely durable queue. A long database outage can
exhaust delivery attempts; leaving an envelope unacknowledged cannot guarantee
eventual delivery. A later message may be accepted before a retry of an earlier
unaccepted message. Ordering applies to durably accepted jobs.

The native SDK queues acknowledgements before its WebSocket writer sends them.
`AckCtx` success and `slack_envelope_handled` do not prove that Slack received
the acknowledgement. The admission timer also excludes residence in the SDK's
event buffer. Investigate bursts and transport write errors separately from the
time spent in the admission handler; increasing its timeout can delay later events.

### Broadcast replies with no agent response

If a DM reply shows "Also sent as direct message", check whether its Slack
metadata contains `subtype: thread_broadcast`. The gateway intentionally ignores
DM events carrying this subtype before admission. For that event it creates no
`gateway_job`, sends no backend prompt and publishes no progress, login link or
rejection notice. It follows the normal ACK path, so a Slack retry is not a way
to submit the question. Ignoring the event leaves existing conversation state
unchanged.

The current source logs `slack_ignored` with `reason=unsupported_message` for a
DM broadcast. That reason is also used for bot messages, edits and other
unsupported subtypes; it does not identify a broadcast on its own. The ignored
record does not include the event ID, message ID or subtype. Correlate the Slack
UI or message metadata rather than treating every such log as a broadcast.

Resend the question as a new ordinary reply in the same thread with "Also send
as direct message" unchecked. Editing the ignored message does not submit it.
No credential, access-list, schema or backend change enables this event type.
The reply's existing `thread_ts` still identifies its original thread, even when
Slack also displays it in the main DM; the display location does not require a
new backend conversation. See [the DM policy](direct-messages.md#broadcast-replies).

Channel intake uses `app_mention`. A channel `message` broadcast event is ignored
earlier as `unsupported_event`; this does not describe a separate `app_mention`
callback Slack may deliver. Ordinary channel prompts still require a bot mention.

## Slack connection and access checks

The gateway retries temporary failures of the bot identity check (`auth.test`)
independently for each integration. Look for `slack_preflight_retry` with
`retry_in`. The delay doubles from one second to a minute and honors longer
Slack rate limits. Socket Mode keeps retrying connection failures even when
startup takes longer than 30 seconds. Workers start after the gateway verifies
the app identity in the Socket Mode hello (`slack_connection state=ready`).

During operation, the first shared network failure, timeout, temporary service
error or rate limit on `conversations.info` or `users.info` pauses work that
requires Slack access in that integration. Other integrations continue.
Socket Mode can still admit events while connected. A denial for one user or
channel, incomplete data for one object, or a caller's own cancellation does
not open the circuit for everyone.

Each affected method has one recovery loop. It repeats the failed read after
30 seconds, then about 1 minute, 2 minutes and finally every 5 minutes for as
long as needed. After the first delay, jitter can shorten each interval by up
to 5%. A longer Slack `Retry-After` takes precedence. The probe bypasses the
cache and writes no job, progress, form or delivery records. It consumes no
delivery or form attempts. Work already in flight still records its result.
Ordinary work discovery, retention and new event intake remain active. The
controller lives in memory. Persisted job and delivery deadlines still apply
after a process restart.

| Work at the time of the failure | What happens |
| --- | --- |
| Question known to be unsubmitted, including queued questions and new arrivals during the outage | The gateway records `completed` with outcome `not_submitted` and reason `slack_unavailable`, and queues a resend notice immediately. The user must resend the question and any files in the same thread. There is no grace period or automatic submission. |
| Already submitted question | Observation resumes with the original conversation and request IDs. A Slack outage alone never starts the 20-minute backend uncertainty window. An existing deadline and any later persisted poll time remain in force. If authorization is still unavailable at the final check, the thread closes locally. |
| Saved form answer, reply or progress update | New claims pause. Once access returns, the gateway rechecks the original author's policy and honors stored ordering, deadlines and attempt limits. |
| Account command received during the outage | The gateway records a try-again notice. The user must repeat the command. |

Delivery of a notice requires Slack connectivity and authorization. Messages
that never reached the gateway depend on Slack's own event retries. For a
question deferred before submission by an older release, the gateway records
the resend notice when its persisted retry time becomes due.

Look for `slack_api_degraded` on the first failure, `slack_api_unavailable`
on the first failed probe and `slack_api_recovery_attempt` on later failures.
Each records the operation, category and next probe time. A reachable method
logs `slack_api_recovered`. After all affected methods recover and pending
questions have been settled, `slack_queue_resumed` signals that the scheduler
can resume. Each request still needs its own authorization.

## Slack credential diagnostics

Slack startup failures use `integration_unavailable`; a stopped running
integration uses `integration_stopped`. When known, both retain `token_type`,
`phase`, safe `slack_code` and `http_status`. Missing native details are omitted.

| `token_type` | Configuration to check | Operations |
| --- | --- | --- |
| `app` | `integrations[].slack.app_token_secret` | Socket Mode connection |
| `bot` | `integrations[].slack.bot_token_secret` | Preflight, messages, progress updates and metadata |

`phase=load_secret` identifies a local resource-read/decode problem; it does not
mean Slack rejected a token. Other phases identify the known operation, such as
`preflight`, `socket_connect`, `send_message`, `update_message`,
`set_session_status` or `metadata`. Network disconnects retain the existing
transport/reconnect behavior. An SDK event without an API code is not used to
invent one. Token values, raw SDK errors and response bodies are excluded.

For rejected credentials, correct the corresponding secret and restart. The
gateway retries temporary connection failures with the loaded token. It does
not reload or rotate the Slack secret. A broken bot token may prevent even
an error notice from reaching Slack. Other healthy integrations keep running.

## Agently connection recovery

This section describes shared `oob_session` authentication. Individual `user_oauth`
uses per-user sessions without integration-wide backend readiness; see
[individual sign-in and recovery](user-auth.md#user-behavior-and-recovery).

The Slack connection and backend readiness have separate lifecycles. A backend
restart, temporary network failure or IdP outage does not terminate the gateway.
No configuration switch or schema migration is needed for this behavior.

| `agently_backend` state | Meaning / action |
| --- | --- |
| `starting` | Initial authentication/verification is in progress; transient failures retry |
| `ready` | Expected session identity, protected metadata and configured agent verified |
| `recovering` | A previously ready connection failed; the existing session is checked first |
| `blocked` | Invalid local configuration or credential-reference definition, confirmed identity mismatch or security violation; correct the cause and restart |

Wait for both `slack_connection state=ready` and `agently_backend state=ready`
before sending a new question. `agently_backend_retry` records `stage`, `category`,
`http_status` when available, `attempt` (the failed attempt), `next_attempt`,
`local_delay_ms`, `server_retry_after_present`, `server_retry_after_ms`, and
`delay_source`. `retry_after_ms`/`retry_at` remain the final wait and scheduled
retry time. A zero server delay means no effective positive floor; the presence
flag distinguishes a missing header from an empty, invalid or expired value.
`delay_source` is `local_policy`, `server_retry_after` or
`local_policy_and_server_retry_after` when both positive floors are equal.
Server and local delays are kept separate until scheduling, so the record
explains which one determined the wait. Raw header values are never logged.
`agently_backend_blocked` records a hard local, identity or security failure.
State changes also carry a safe reason/category. Raw server bodies, credentials
and question text are excluded.
For a failed OOB token exchange, the redacted reason can additionally include
`oauth_error` and `configured_auth_style`. OAuth error codes are restricted to
known protocol values, with unknown values shown as `other`. The style is the
loaded setting (`auto_detect`, `in_params` or `in_header`), not an inference about
which request AutoDetect tried first. Native AutoDetect can try two authentication
styles with the same authorization code and return the last error; an
`invalid_grant` alone does not establish the first failure's cause.
Use the provider's client configuration and available IdP diagnostics to establish
the cause before changing authentication. The existing OAuth resource supports
[native client authentication style selection](secrets.md#oauth-client-authentication-style).
Remote login/session/readiness refusals, including HTTP `401`/`403`, a rejected
password and a missing configured agent in remote metadata, are retried without
restarting the gateway. The first retry after an OOB token-exchange HTTP `401`
waits a random 3–7 seconds. Further token-exchange `401` retries in that integration's
same period of unavailability wait 60–75 seconds. Verified `ready` resets that
first-retry allowance; another Slack question or a scheduler wake does not.
Other remote refusals retain the 60–75-second delay. A longer server `Retry-After`
takes precedence over either interval. Delays begin when the failed attempt
finishes; a login attempt can itself take up to 90 seconds. Correct the remote
account, permissions or service configuration, then wait for verified readiness.
A refusal without an OAuth error code is still a remote refusal; automatic
recovery does not establish what caused the refusal.

Network failures, timeouts, `408`, `429` and server errors retain the existing
exponential backoff of approximately 1–30 seconds, with jitter and longer
`Retry-After` respected. Native session/token refresh is reused. A protected
`401` with a valid cookie keeps the existing cooldown of at least 30 seconds;
it does not immediately start another OOB login. When verification still returns
the same protected `401` after that cooldown, the manager can perform full OOB
instead of repeatedly keeping the unusable session. A successful verification
reuses the existing session. A missing session can also trigger a new OOB login.
Each integration has one authentication attempt at a time. The
default `oob_login_mode: serial_per_user` prevents overlapping OOB flows for the
same OAuth token endpoint and credential username within one gateway process,
including when the setting is omitted. Set the optional root field to `parallel`
to allow those integrations to log in concurrently. Different users or token
endpoints remain independent, and authenticated sessions are never shared between
integrations. Waiting for an OOB slot is cancellable and counts toward the existing
90-second login budget. There is no added fixed pause between logins, and the slot
is released after the OOB flow, before Agently session creation or verification.
The policy does not coordinate independent gateway or CLI processes. See
[OOB login concurrency](secrets.md#oob-login-concurrency) for configuration.

A diagnostic run with one account, OAuth client and IdP deployment produced one
HTTP `401` in every one of eight overlapping token-exchange pairs; all 18 attempts
without overlapping exchanges succeeded. This supports the default serialization
policy for that scenario. The IdP's internal cause and behavior for other accounts
or clients were not established. Serialization preserves native PKCE, OAuth state,
client authentication style and separate cookie jars.

Other integrations can keep working while one recovers. A verified ready
transition wakes the existing scheduler. A query-specific access rejection does
not invalidate everyone else's connection.

During `starting`, `recovering` or `blocked`, accepted Slack questions finish
locally with reason `backend_unavailable` or `backend_blocked`, plus an ordinary
durable Slack reply explaining that the question was not submitted. This also
closes previously accepted but unstarted questions, including on gateway restart.
These questions **never execute automatically after recovery**; the user may
submit a new question after readiness returns. A locally completed notice is not
a successful backend execution. Deduplication, access checks, ordering and
uncertain-delivery rules still apply in every status mode, including `agent_session`.

A readiness transition closes admission before dispatching cleanup to thread
owners. Cleanup runs without holding the readiness lock, and a successful login
cannot publish `ready` until cleanup for that generation finishes. Its work is
bounded per storage command, rather than by a five-second limit for an entire
integration.

Conversation creation retains its readiness epoch. If the backend becomes
unavailable at any point during Create, even if it recovers before the response
arrives, a confirmed conversation ID is saved but that question is closed as
not submitted. The gateway obtains a fresh client and checks the epoch again
before the first query marker. An unknown Create is never repeated automatically.

A fresh Query may still fail during read-only preflight after its provisional
start marker is saved. Only invocation-local proof that the chat POST never
entered the underlying transport permits atomic cleanup of that marker and a
`not_submitted` outcome. The existing conversation stays ready for later
questions. Cleanup checks the current claim, request and binding identities and
refuses already observed or closed work. The `query_not_submitted` diagnostic
records job, request, claim and binding IDs without prompt or credential data.
An obsolete proof rejected by those fences is logged as
`query_submission_proof_stale` and leaves newer work untouched.
Missing runs and restarted observation cannot supply this proof; no prompt is
automatically replayed.

Started requests retain their stored conversation/run/turn identifiers. Recovery
attaches/reads the existing request without repeating a create or query POST;
the current 20-minute uncertainty deadline is retained across outages and
restarts. Current confirmation ends that uncertainty period; a later outage starts
a new one. The 120-second first-confirmation limit does not interrupt a healthy
attached stream. Status messages explain that the connection is unavailable without
claiming that remote work stopped. Unknown conversation creation and expired or
otherwise unsafe execution close local handling with a `conversation_closed:`
reason. Already prepared final replies continue through the outbox while the
backend is unavailable. Historical `needs_review` rows, including older
`backend_auth_or_identity_rejected` records, are finalized at startup; this does
not resubmit their questions or reopen their backend conversation.

Backend credential-resource read, permission, decode and incomplete-content
failures retry through the existing Manager without a total attempt limit.
Each attempt remains bounded and shutdown cancels recovery. Repair the resource
and wait for verified readiness; there is no separate secret-polling loop.

For `blocked`, correct the local configuration or credential-reference definition,
confirmed identity mismatch or endpoint/redirect/state/PKCE security problem,
then restart. A remote `403`
alone does not prove an identity mismatch. Every recovery attempt still verifies
the configured principal/provider and protected agent metadata; ownership and
conversation-agent checks remain mandatory. Unusable storage and Slack
authentication failures retain their startup/stop behavior. Each new OOB login
rereads its resource, but this is not general configuration hot reload.
`check-agently` is
a bounded one-shot diagnostic and exits on a failed check; it does not start the
runtime's recovery loop. It is optional before `run`.

## Automatic delivery and attempt history

Completed answers stay in the gateway outbox. Delivery retries publish those
saved parts; they never resubmit a backend Query, rerun a tool or recreate the
conversation. Each part has at most **three total claims**, including a failure
before Slack HTTP begins. The two ordinary backoffs are 15 and 60 seconds from
the preceding result's `finished_at`. The existing Slack POST timeout is 10
seconds. There is no additional global deadline for a healthy backend task.

An ordinary backoff delays only its part and preserves response ordering in that
thread. Other threads can send. A real `429 Retry-After` retains the shared bot
cooldown across threads and restart. Sender pacing remains one second per bot.
An unconfirmed POST may already have been accepted: automatic retries can produce
up to three copies of a part. This duplicate risk is accepted; delivery is not
exactly once.

A permanent rejection ends the response immediately unless a supported length
repair fits within the remaining budget. Budget exhaustion also ends it. The
affected part becomes `abandoned`, remaining unsent parts of the same answer
become `skipped`, and subsequent answers in the thread are released. Already
confirmed prefixes and the complete backend result remain. Length-only
shortening retains the original format and marks `response_truncated`; see
[response presentation](response-presentation.md#slack-delivery-limits-and-shortened-responses).

One `delivery_failure_notice` is stored per ended answer, with the existing web
conversation link when available. It has its own three-claim budget and attempt
history. It does not block later answers, and its own failure cannot create
another failure notice. Successful notice delivery is not proof that the answer
was delivered. Neither Slack availability nor delivery of the fallback link is
guaranteed during an outage.

Every real claim atomically records a `slack_delivery_attempt` child with outcome
`started` and its attempt number. A claim is not proof of a POST: metadata,
policy, cancellation or context acquisition can fail first. Parent state and the
attempt result commit together. Outcomes are `started`, `delivered`, `rejected`,
`unknown` and `not_sent`, including successful first sends and retries. Exact
duplicate receipts are idempotent; an older attempt cannot overwrite a newer
claim. At claim time the table freezes the payload kind/format, Unicode-character
and UTF-8 byte counts, SHA-256 of the exact saved message text, application version
and three-attempt budget. The hash describes that text, not the encoded HTTP body.
A shortened retry therefore has a different snapshot without changing earlier rows.

At receipt time the same transaction records the operation, stage, error origin,
code/category, available native error details and the workflow decision
(`delivered`, `retry`, `markdown_split`, `plain_fallback`, `shorten_then_retry` or
`abandon`). Markdown recovery records its effective depth limit and text-fallback
reason in the same diagnostic JSON. A received Retry-After and
the selected next-attempt date remain attached to that attempt after later success.
Optional HTTP status, measured Sender.Send duration and confirmed Slack ID retain
their original meanings; a claim date is not a network-start measurement.
Missing observations remain SQL `NULL` and JSON `null`; observed zero is valid.

New `details` values use diagnostic JSON version 1. Selected SDK error messages,
error objects/pointers, warnings, structural JSON/transport facts and observed
receipt IDs are preserved when available. Credentials are redacted. The JSON is
bounded to 32 KiB, individual strings to 2 KiB and collections to 16 entries,
with explicit `redacted`/`truncated` flags when applicable. Descriptions can quote
message content, so content retention clears `details` while retaining technical
columns. Complete response bodies, raw dependency errors and credentials are not
stored. Old plain-text `details` remain unchanged; check `JSON_VALID(details)`
before applying JSON extraction to historical rows.

This version uses Slack SDK v0.36.1-0.20261208221245-a62293e7019b. Direct native
error fields also preserve `needed`, `provided` and `error_messages` through the
same bounded diagnostic contract. The gateway does not collect success warnings
or per-request headers through shared SDK callbacks. Unobserved HTTP status and
Slack request IDs remain absent; new nullable columns do not create observations.
Native SDK event parsing still runs before gateway normalization. Malformed known
fields, such as a string instead of the boolean `display_as_bot`, can be rejected
there; the existing bad-message path ACKs a verified, decodable envelope and logs
`malformed_or_unsupported_payload` without admitting the question.
The table covers outbox publications, not progress-message edits or native session
status calls. `status --limit` bounds its `slack_delivery_attempts` collection
independently, default 100 and maximum 1000 rows.

Startup closes an interrupted new `started` attempt as `unknown` and schedules
any remaining budget. Legacy `sending`/`delivery_unknown` records retain their
existing counters; missing historical rows are not invented. A legacy counter
of 1 permits at most attempts 2 and 3. Old `failed` or already exhausted records
use local finalization without a POST, new counter or fake history. A
`FinalizeOnly` selection does not write `sending`: if the process stops before
local completion, a permanent legacy failure remains permanent. Finalization
and the single notice are committed under the existing physical thread owner
before its local preparation returns.

Outbox recovery is independent of progress state, including old `settled` or
`failed` messages. Completed pending delivery does not repeatedly edit
`Delivering...`. Terminal message phases `completed`, `completed_shortened`,
`delivered` and `delivery_uncertain` each get one final edit attempt. Errors and
restarts do not repeat an unchanged final edit; actual phase changes can wake a
new final state. Manually `skipped` progress stays muted. Authentication and
native Slack session status retain their separate contracts. See
[request status](request-status.md).

Removing or replacing an integration assignment does not authorize a new
assignment to publish its old answers, shortened parts, authentication notices
or failure notices. Configuration reconciliation locally marks such inactive
assignment records `abandoned`, including pending retries, legacy `failed` and
`delivery_unknown` rows. It clears their retry date while preserving counters,
attempt history and already delivered parts, so stopped publications do not pin
content retention. Only an integration-closure notice can use an available
replacement transport for the same physical bot; without that transport the
notice is also abandoned. A confirmed `completed_shortened` response and its
deliberately skipped tail are already terminal and do not produce a false
integration-closure notice.

For database diagnosis, use bounded metadata joins rather than loading prompts,
reply bodies or credentials:

```sql
SELECT a.id, a.outgoing_message_id, a.attempt_number,
       a.started_at, a.finished_at, a.outcome,
       a.error_code, a.error_category, a.http_status, a.duration_ms,
       a.slack_message_id,
       m.job_id, m.slack_message_index, m.slack_message_kind,
       m.slack_delivery_state, m.slack_delivery_attempts,
       m.slack_delivery_next_attempt_at,
       j.integration_id, j.slack_channel_id, j.slack_thread_root_message_id,
       j.gateway_request_id, j.gateway_execution_state,
       j.slack_progress_state, j.slack_progress_phase, j.slack_progress_reason,
       b.backend_conversation_id
FROM slack_delivery_attempt a
JOIN slack_outgoing_message m ON m.id = a.outgoing_message_id
JOIN gateway_job j ON j.id = m.job_id
LEFT JOIN conversation_binding b ON b.id = j.conversation_binding_id
ORDER BY a.id DESC
LIMIT 100;
```

A legacy delivery with no history has no invented error details. Inspect it from
`slack_outgoing_message`/`gateway_job` as well as this history view. Operational IDs
and account names still require appropriate access. Retention explicitly removes
attempt children in bounded batches before deleting their outgoing parent, so
ended failures do not pin history indefinitely.

## Resolve one uncertain delivery

This offline command remains available for a legacy `delivery_unknown` part
before automatic recovery changes it to `pending`. Stop the gateway first,
inspect the exact `delivery-id`, job, binding, channel and thread, then verify the
message in Slack manually. Normal delivery recovery does not require this action.
The command does not query Slack or verify a supplied timestamp.

If the reply is visibly present and verified, use its timestamp, not the root:

```sh
go run ./cmd/slack-ai-gateway resolve-delivery \
  --config "$HOME/.slack-ai-gateway/config/gateway.local.yaml" \
  --delivery-id 123 --action delivered --slack-ts '1790882981.053349'
```

If a retry is explicitly chosen after investigation, accept the duplicate risk:

```sh
go run ./cmd/slack-ai-gateway resolve-delivery \
  --config "$HOME/.slack-ai-gateway/config/gateway.local.yaml" \
  --delivery-id 123 --action retry --confirm-duplicate-risk
```

These IDs are examples. The first command marks that part delivered without a
POST; the second queues the exact saved part. Both append an atomic decision to
`slack_delivery_resolution`. They do not reset its attempt counter, grant an
extra budget, re-render the answer or rerun backend work. A record already moved
to `pending`, `abandoned` or another state is not eligible for this legacy
resolution. An exhausted counter still causes local finalization after restart.
Resolution history records the decision and risk acknowledgement, not an
authenticated operator identity. Database/filesystem access is the administrative
boundary. Eligible full retention can remove this audit with its parent graph.

The original author's current policy and binding are checked before actual
publication; channel metadata is refreshed per reply job and roles may be cached
for 60 seconds. Policy denial records `not_sent` and ends that response.
Temporary directory failures before a POST record `not_sent` and consume the
current claim. The integration keeps running and retries within the existing
three-claim budget after 15 seconds and one minute, honoring a longer
`Retry-After`. Rejected Slack credentials or an unrecoverable directory failure
can stop the integration. Fix the cause before restart. Shared storage failures
remain fatal. Routing changes still require a normal stop, backup, offline
validation and restart; closed backend execution states are not reopened.

`delivery_requires_attention` includes the attempt, operation, stage, error origin
and selected redacted details alongside the existing state/code measurements.
If the receipt transaction cannot persist a known Slack observation,
`delivery_receipt_persistence_failed` retains the job/outgoing/attempt IDs, known
outcome and returned Slack ID together with the safe storage-error category.
This applies to both the isolated worker and active asynchronous scheduler; it
does not guarantee a write to an unavailable database or initiate another send. The durable
attempt table makes new results available even when logs cannot be accessed;
it cannot reconstruct errors from an older runtime.

## Retention

Canonical SQLite version-1/version-2/version-3 files need explicit offline migration
through 005; deployed MySQL databases need [version 7](mysql.md#prepare-an-existing-database-for-delivery-recovery)
before this runtime starts. Unsupported SQLite development histories are rejected.
Runtime startup does not upgrade an existing schema.

Retention is opt-in inside each `integrations[]` entry. There is no root-level
`retention` setting and no separate cleanup CLI. Start from the complete
[single-integration example](../examples/gateway.example.yaml) or
[multi-integration example](../examples/gateway.multi.example.yaml), replace the
normal Slack/backend placeholders, and edit that integration's block:

```yaml
retention:
  enabled: true
  content_days: 7
  inactive_thread_days: 60
  interval_sec: 3600
  batch_size: 100
  batch_pause_ms: 100
  max_run_sec: 30
```

An omitted block or `enabled: false` prevents new cleanup work for that logical
integration. A present block requires explicit `enabled`. Other fields are optional
and use the values shown above. Ages, intervals, batch sizes and run budgets must
be positive whole integers; `batch_pause_ms` also accepts zero. Durations must fit
in Go's duration range. Enabling retention enables both stages; their ages and
eligibility are independent, with no separate stage switches. Configuration
changes require restart.

| Setting | Meaning |
|---|---|
| `content_days` | Minimum age of both local completion and terminal outgoing-message updates before redundant bodies become eligible |
| `inactive_thread_days` | Minimum inactivity of the whole physical Slack thread before full context removal |
| `interval_sec` | Delay between scheduled cleanup passes for this integration |
| `batch_size` | Maximum application rows changed across an aggregate portion, or storage calls in that portion, whichever limit is reached first |
| `batch_pause_ms` | Shared integration pause after a full portion or a failed attempt so cleanup yields to foreground work |
| `max_run_sec` | Budget of operation time plus charged batch pauses per integration's pass; unfinished cleanup resumes in later passes |

One process-wide worker schedules the enabled integrations, sharing batches in
round-robin order rather than completing one integration's backlog first. It uses
the existing Datly storage and physical-thread ownership paths; it does not contact
Agently or another backend to discover eligibility. Retention is scoped by the logical
integration `name`, including its historical numeric assignments. Renaming an
integration does not transfer that permission. Removing a name from configuration
prevents new cleanup for it. Full-thread eligibility accounts for all affected
owners and assignment history, not only the most recent binding.

Small jobs share a portion without sharing a transaction. For example, with
`batch_size: 50`, 25 jobs that each clear one outgoing-message body and their
job content account for 50 changed rows, followed by one pause. Large jobs and
threads remain split into bounded operations using the portion's remaining row
allowance. Selecting an already-read candidate in memory does not cause a pause.
The independent storage-call limit also bounds portions that find no eligible
rows. Calls to candidate discovery, beginning a purge and performing a cleanup
step count toward that limit, including empty or failed calls. One such call may
execute several SQL statements; `batch_size` is not a SQL-statement limit.

Portion limits, pauses and the time budget are shared by all cleanup kinds and
candidates for the same logical integration. Reaching either portion limit
causes one pause, counted once against the time budget. An incomplete portion
does not require an extra pause before an idle wait. Storage or local-drain
failures also trigger the shared pause and retain the candidate's existing
30-second to 5-minute retry backoff. Other candidates and integrations can
continue. Startup discovery of interrupted purges is unchanged and precedes the
scheduled passes.

`retention` diagnostics describe an individual candidate or discovery lane:
`rows` counts changed application rows, `store_calls` counts native retention
storage calls, and `work_ms` is the shared integration budget consumed so far.
`retention_batch` summarizes an aggregate portion with `rows`, `store_calls`,
`pause_ms` and `work_ms`. Its `state` explains the boundary: `limit`, `retry`,
`budget`, `interval`, `idle` or `stopped`. Memory-only scheduling is not reported
as a mutation batch. These diagnostics contain no prompt or response bodies.

The worker performs two independent operations:

1. **Remove redundant bodies.** Eligible settled jobs lose their prompt/result
   text and outgoing-message bodies, and receive `content_purged_at`. Their IDs,
   deduplication facts, metadata, audit and conversation binding remain. A later
   question in the same Slack thread continues with the existing backend context.
   Protocol messages/state are retained, including for generic AG-UI backends;
   these snapshots may themselves contain conversation text.
2. **Remove inactive conversation context.** Once the entire physical thread is
   eligible, durable retirement prevents it from acquiring new backend work.
   Bounded batches remove its old local graph and protocol context. A minimal
   permanent closed-thread marker remains, so a later prompt receives a local
   notice to start a new thread instead of silently starting a new backend
   conversation with lost history. This operation does not require the body
   cleanup stage to have run first.

Body cleanup requires settled work and delivery/publication safety. Full thread
retirement checks inactivity and all affected logical owners' opt-in once; it does
not wait indefinitely for an aged stuck execution or uncertain delivery to finish.
After the durable fence commits, local context operations are canceled and drained
before their old records are removed. This does not cancel remote backend work or
declare an uncertain Slack message delivered. A begun full purge is durable: restart,
disabling retention or removing the integration does not abandon half-removed
context. It resumes to completion under the same ownership and batch limits.
Fresh prompts cannot revive a retiring thread. Their local closure notices use
the existing inbox/outbox path; DM account commands and sign-in remain usable.
Even when new cleanup is disabled, startup performs an indexed check for begun
purges. If none remain and no integration enables retention, there is no periodic
retention scan. With `integrations: []`, already-started purges finish before the
gateway exits; no Slack or backend connection is needed for that cleanup.

Neither operation deletes Slack history or remote backend conversations. Full
context removal does not delete a user's linked account/session shared by other
threads. Polling, status refreshes, retries and cleanup itself do not count as
conversation activity. The worker does not run `VACUUM`, MySQL `OPTIMIZE TABLE`,
shrink files or perform a blocking database rebuild; logical cleanup and physical
disk reclamation are separate operations. See [the storage contract](schema.md#retention).

### Upgrade for retention

1. Stop all gateway and operator processes using the SQLite database.
2. Take a consistent backup of the configured database/WAL family. Keep the same
   path for a canonical version-1 database; no reset is needed.
3. From the repository root, initialize or upgrade that path explicitly:

   ```sh
   go run ./cmd/slack-ai-gateway migrate --config "$HOME/.slack-ai-gateway/config/gateway.local.yaml"
   ```

4. Start the new gateway version. Enable retention per integration only when its
   ages and cleanup policy are suitable for that deployment.

`001_initial.sql` remains unchanged. `002_delivery_attempt.sql` upgrades it to
version 2 while preserving outbox, resolution audit and identity sequences.
`003_delivery_attempt_diagnostics.sql` adds nullable attempt diagnostics and
indexes. `004_markdown_split_lineage.sql` adds durable Markdown recovery ancestry,
preserving existing history. `005_elicitation.sql` adds storage for forms
and preserves the outgoing rows and both delivery-history tables.
Reapplying through `migrate` validates checksums and preserves rows.
Unsupported earlier histories are not silently rebaselined. `migrate` can use storage-only
configuration and does not contact Slack or the backend. `run` initializes a
missing SQLite file but does not upgrade an existing database. MySQL uses the
separate [versioned DDL upgrade](mysql.md#prepare-an-existing-database-for-delivery-recovery);
the SQLite command does not migrate MySQL.

## Current execution boundary

The process multiplexes physical-thread owners over four short database
executors. A physical key includes Slack app, workspace, channel and root
message; integration assignment history does not create a second owner for the
same thread. Policy and Create use four separate preparation slots, Slack HTTP
uses four outbound slots, and running Query/ReadTurn observations have independent
tracked lifetimes. Slow HTTP therefore does not hold a database executor or
prevent another thread from persisting intake and receipts.

Each active thread has an ordered mailbox with 64 queued commands. Backpressure
honors the caller's context: intake retains its one-second budget, including
queueing. Canceling a queued command does not release an already running native
transaction early. Owners with no queued/executing work or external continuation
references are removed without per-thread polling loops or timers.

Idle work discovery uses a read-only Datly component shared by the process.
It does not claim a job, begin the mutation workflow, or load prompt/result
bodies. Candidate hints are checked by the existing scoped transactional workers.
An empty check waits for a relevant change, a future deadline, or the shared
five-second reconciliation instead of polling every 100 milliseconds.
Committed changes wake the affected scoped workers directly, including while a
discovery query is in flight. Discovery supplies future deadlines and missed-work
reconciliation; its database cost still depends on retained history and indexes.

The gateway can retry its private storage workflow once, using Datly's native
`Completion` evidence after the original invocation has returned. Retry requires
exactly one confirmed rolled-back transaction and only typed database contention
(MySQL deadlock/lock-wait errors or SQLite busy/locked errors). Missing or repeated
completion notifications, additional cleanup/finalizer errors, cancellation,
caller-owned transactions and unknown, partial or committed outcomes prevent
retry. A detached input snapshot preserves the original command and request ID.

The 10-millisecond retry delay is cancellable and shares the original deadline,
thread owner and database execution slot. Each attempt starts a fresh native
invocation; no transaction remains open during the delay. HTTP and standalone
readers/discovery are outside this retry, so a retried storage receipt does not
repeat a Slack send or backend query. Successful changes notify workers once,
after the final committed attempt. Ineligible failures and failures after the
second attempt keep the existing failure handling. `storage_operation_failed`
records `attempts`, operation, completion state, safe driver code and total timing
without SQL, prompt text or credentials. `attempts` is zero for a failure before
native execution, one for an unretried invocation, and two after a second
invocation starts.

This uses the published Datly dependency and its existing outcome/finalizer
contracts. It requires no local framework patch or module replacement, and the
workflow does not opt into a second retry mechanism inside Datly.

`slack.status.refresh_interval_sec` continues to control visible message status
refreshes. It is independent of the reconciliation interval and does not control
the number of workers. Native session refreshes, one-second outbound pacing and
durable Slack rate-limit deadlines retain their existing behavior.

Repeated observation attempts during a backend outage do not make the same
progress message urgent again. Unchanged outage messages follow the configured
refresh interval; actual phase changes can be published earlier, subject to
pacing and cooldowns. Once Agently confirms completion, progress moves to
`delivering` while the response is prepared and sent, and reaches `completed`
only after all planned response parts are confirmed delivered. Confirmed
shortening ends with `completed_shortened`. Once the completed job
and its response are persisted, message-status publication pauses while delivery
remains pending. The existing Slack message keeps its last text and elapsed time;
real delivery receipts can reactivate the final status. This also stops repeated
`Delivering` edits for existing deliveries after restart. The outbox independently
uses its three-claim budget and row-local backoff to deliver or end the response.

If an earlier response in the same thread has failed or has unconfirmed delivery,
the gateway explains the confirmed blocker with terminal `delivery_uncertain`
text, including for an existing paused status after upgrade. Each terminal
delivery message phase consumes one final edit attempt; success, an unconfirmed
result or a pre-send failure ends it. Restart does not repeat it while facts are
unchanged. Real delivery phase changes can wake a newer final state, and actual
`Retry-After` still applies to other traffic. Abandonment releases subsequent
responses without reopening or replaying backend execution. See
[automatic delivery](#automatic-delivery-and-attempt-history).

Unlike the storage operator commands, `check-agently` for `oob_session` contacts
the IdP and Agently to create and validate an authentication session. For
`user_oauth`, it reports that individual browser sign-in is required without
establishing a session. It does not use gateway storage or Slack, and does not
create/query a conversation. For shared authentication, `run` independently connects
Slack and recovers backend readiness, then executes admitted real queries and
durable deliveries. Neither command
connects directly to Agently's database. Agently retains control of its own storage.

Verify live failure/recovery scenarios and downstream tool permissions in the
intended environment. A successful restart after a completed reply does not verify
recovery during an in-flight request.
See [the API contract](agently-contract.md), [request status](request-status.md)
and [integration test instructions](../internal/integration/README.md).

## Observation schema and developer cutover

`gateway_job.backend_observed_state` and `backend_observed_at` retain the last
confirmed backend facts. Nullable `backend_observation_uncertain_since` replaces
the former uncertainty flag; its presence means the current state is uncertain.
The diagnostic JSON boolean `backend_observation_uncertain` is derived from that
date, and `backend_observation_uncertain_since_ms` exposes its UTC epoch time.

These observation fields are part of the supported baseline and remain separate
from delivery-attempt diagnostics. Existing SQLite migration 001 is unchanged;
explicit migration 002 adds delivery history and the expanded outgoing checks,
003 adds nullable diagnostics without resetting old history, and 004 adds
Markdown split ancestry while retaining existing message IDs and counters.
MySQL uses exact versioned transitions through version 7. Deploy the matching
schema before the binary; runtime startup does not migrate an existing database.
Skeema maintains table definitions, while the gateway script owns MySQL version
metadata. Unsupported SQLite histories are not silently rebaselined.

An authoritative completed work-discovery round retires idle thread scheduling
entries. If an empty claim or outbound preparation finishes after that round,
the same retirement runs at completion. This prevents an old immediate-work hint
from retaining an absent thread for repeated empty transactions on reconciliation.
Active operations, newer work hints, and incomplete discovery pages remain
protected; external execution continuations can reactivate their thread through
the existing durable-work notifications.
