# Storage schema

The gateway has eleven business tables shared by SQLite and MySQL. One request
represents one accepted Slack prompt, including local execution, backend
observation and Slack progress. One binding maps an integration's Slack thread to
its backend conversation. Neither a request nor a progress publication replaces
that conversation mapping.

The authoritative definitions are the ordered migrations in `migrations/sqlite/`
and the versioned MySQL script in `script/mysql/schema_versioned.ddl`. Generated
Datly readers/writers use the same physical names on both engines. Version
metadata is separate from these eleven tables. SQLite uses the immutable
`001_initial.sql` baseline followed by `002_delivery_attempt.sql`,
`003_delivery_attempt_diagnostics.sql`, `004_markdown_split_lineage.sql` and `005_elicitation.sql`. Explicit offline migrations preserve
outbox/resolution/attempt rows, foreign keys and identity-sequence high-water
values; migration 003 adds only nullable columns and indexes to existing history.
The current MySQL version is 7. An empty database receives the version-1 baseline
followed by exact `1 -> 2` retention, `2 -> 3` attachment, `3 -> 4` attempt-history,
`4 -> 5` diagnostic, `5 -> 6` Markdown split-lineage and `6 -> 7` elicitation transitions. Provisioning can adopt the complete legacy
12-column or canonical 26-column attempt table prepared through Skeema, retaining
all rows and leaving new historical facts NULL. Split-lineage additions preserve
historical messages as roots with a NULL parent and depth zero. Reapplication at version 7 skips
completed business-table DDL; it does not repair arbitrary schema drift.
Compatible unversioned gateway tables
are retained when completing the baseline through native `CREATE TABLE IF NOT EXISTS`.
Recognizably incompatible unversioned definitions are rejected. Unknown newer
MySQL versions are left unchanged; SQLite rejects an unknown migration history.
Each future MySQL change adds one exact-version transition and records the next
version only after its changes succeed. Provision the schema through explicit
[SQLite initialization](operations.md#initialize-a-database-offline) or
[MySQL upgrade](mysql.md#prepare-an-existing-database-for-delivery-recovery) before running
this version against an existing database; startup does not upgrade it. The
empty delivery-history table can precede application deployment on MySQL; the
versioned provisioning path can then adopt it and advance to version 7. A
Skeema-managed MySQL deployment only needs the complete matching table definitions;
runtime does not require version tables or functions. See [the rollout boundary](mysql.md#prepare-an-existing-database-for-delivery-recovery).

## Relationships

```mermaid
erDiagram
    integration ||--o{ conversation_binding : integration_id
    integration ||--o{ gateway_job : integration_id
    conversation_binding o|--o{ gateway_job : conversation_binding_id
    gateway_job ||--o{ gateway_job_attachment : job_id
    gateway_job ||--o{ slack_outgoing_message : job_id
    slack_outgoing_message ||--o{ slack_delivery_resolution : outgoing_message_id
    slack_outgoing_message ||--o{ slack_delivery_attempt : outgoing_message_id
    integration ||--o{ slack_agent_session_publication : initial_integration_id
    gateway_job ||--o{ gateway_elicitation : job_id
    gateway_job ||--o{ slack_agent_session_publication : latest_status_job_id
    gateway_job ||--o{ slack_agent_session_publication : status_source_job_id
    integration ||--o{ backend_user_session : integration_id
    backend_user_session ||--o{ backend_login_attempt : backend_user_session_id
    gateway_job ||--o{ backend_login_attempt : job_id
```

All thirteen foreign keys refer to a single numeric parent ID. A request may not yet
have a binding, and can also finish locally without creating one. Slack addresses
on requests remain available before binding creation and during local rejection.
The workflow checks assignment, thread and author agreement across records;
foreign keys establish parent existence. Four owned leaf relationships use
`ON DELETE CASCADE`: jobs own outgoing messages and attachments; outgoing messages
own resolution audit and delivery-attempt history.
Other foreign keys remain restrictive; deleting a
binding, integration or user session does not implicitly remove its graph.

## Identifiers

| Column | Meaning |
|---|---|
| `id` | Numeric identity of a row in its own table |
| `integration_id` | A recorded execution assignment, including its historical identity |
| `gateway_request_id` | Stable 128-bit random value encoded as 32 hex characters; unique in `gateway_job` |
| `slack_event_id` | Slack event identity; globally unique in `gateway_job` for deduplication |
| `slack_prompt_message_id` | The user's particular prompt message |
| `slack_thread_root_message_id` | The root message of the Slack thread |
| `slack_progress_message_id` | The gateway's editable progress message, if one exists |
| `slack_message_id` | One outgoing Slack message, including an answer part or notice |
| `backend_conversation_id` | Backend conversation identity; not a local foreign key |

Slack message identifiers remain opaque strings even though Slack represents them
using timestamp-like values. They are not converted to SQL dates. A follow-up has
its own prompt ID but shares the root ID with earlier prompts in that thread.

`gateway_request_id` is not a formatted UUID. Its database uniqueness constraint
is independent of the numeric primary key. The Agently adapter uses this value
for AG-UI `runId`, user message ID and extension `requestId`. Native backend turn
identity remains a different SDK concept; database renames do not change the wire
protocol. `backend_submission_started_at` marks a started attempt before network
submission; it is not a receipt from the backend and does not authorize a retry.

## Naming and capacity contracts

Physical table names are singular. Their Go entities use the same roles:
`Integration`, `ConversationBinding`, `GatewayJob`, `SlackOutgoingMessage`,
`SlackDeliveryResolution`, `SlackDeliveryAttempt`, `SlackAgentSessionPublication`,
`BackendUserSession` and `BackendLoginAttempt`. Operator execution metadata
uses the corresponding `...Metadata` types. JSON collections stay plural:
`integrations`, `gateway_jobs`, `conversation_bindings`, `slack_outgoing_messages`,
`slack_delivery_attempts` and `slack_agent_session_publications`. State-count keys
use the physical table name, such as `gateway_job.gateway_execution_state`.

MySQL stores bounded external IDs, Slack message/thread IDs and
`gateway_request_id` in `VARCHAR(255)`. Fixed state, mode, outcome, kind,
format, backend-type and resolution-action values have `VARCHAR(128)` capacity.
Reason codes retain their existing `VARCHAR(255)` capacity; open-ended backend
agent/conversation IDs and endpoints remain `TEXT`. The current random gateway
request ID remains 32 hexadecimal characters;
the wider column is capacity for future compatible producers, not a new generator
or wire format. The integration's configured `name` remains `VARCHAR(128)`.
Long bodies retain their existing `TEXT`, `MEDIUMTEXT` or `LONGTEXT` types.
SQLite retains native `TEXT` storage and its existing state checks.

The largest declared MySQL key is `gateway_job_thread`: its two `VARCHAR(255)`
columns, one `VARCHAR(128)` column and two `BIGINT` columns use at most 2,568
bytes in `utf8mb4`, leaving 504 bytes under the 3,072-byte InnoDB limit on the verified 16 KiB setup.
No prefix indexes or hash columns are needed. Other indexes retain their full
columns and order. The table definitions use the server's default row format;
they do not declare `ROW_FORMAT`.

## Tables and column groups

### `gateway_job_attachment`

One row describes one actual Slack file attached to a job, ordered by zero-based
`attachment_index`. Unique `(job_id, attachment_index)` and
`(job_id, slack_file_id)` indexes preserve ordering and prevent duplicate file
references within a job. The job owns its attachment rows through a cascading FK.

| Group | Columns |
|---|---|
| Identity and parent | `id`, `job_id` |
| Slack file snapshot | `attachment_index`, `slack_file_id`, `file_name`, `mime_type`, `size_bytes` |
| Upload receipt | `upload_state`, `upload_reason`, `backend_file_id`, `backend_file_uri` |
| Row dates | `created_at`, `updated_at` |

The states are `pending`, `uploading`, `uploaded`, `failed` and `uncertain`.
Unknown declared size and an upload without a confirmed receipt use NULL values.
Name, MIME and size start as Slack metadata and are updated from the confirmed
upload so a restarted worker reconstructs the same native reference.
The table contains no file bytes, private Slack download URLs or credentials.
It does not duplicate integration or principal authority from the owning job.

The runtime persists file snapshots atomically with the original prompt before
ACK. Upload receipts are saved before Query; all files must have confirmed
receipts. Recovery reuses `uploaded` references and ends an interrupted
`uploading` attempt as unsubmitted and uncertain. The ready binding remains
usable for another question. Historical `prompt_has_attachments` values do not
provide file IDs to backfill; unsubmitted legacy file prompts ask for resending.

The schema can be provisioned before application deployment while this table is
empty. Deploy the uploader, receipt recovery and bounded retention together.
Content retention deletes attachment metadata before setting the job's purge
marker. Context and technical retention drain attachment rows before jobs,
excluding parents still having children from deletion. All phases preserve the
existing physical row budget; the FK cascade remains orphan protection.

### `integration`

One row records one assignment of a configured logical name. Changing the
execution assignment allocates another numeric ID. `name` is unique in the active
configuration, not across historical database rows. `active` means present in
configuration, not that Slack or the backend is healthy.

| Group | Columns |
|---|---|
| Identity and configuration | `id`, `name`, `active` |
| Slack installation | `slack_app_id`, `slack_workspace_id` |
| Backend assignment | `backend_type`, `backend_endpoint`, `backend_agent_id`, `backend_principal_id`, `backend_identity_mode` |
| Row dates | `created_at`, `updated_at` |

Credentials are not persisted in this table. `backend_identity_mode` distinguishes
shared-principal assignments from individual Slack-user assignments. See
[integration lifecycle](integrations.md).

### `conversation_binding`

A binding is unique by `(integration_id, slack_channel_id,
slack_thread_root_message_id)`. Channel threads and direct-message threads use the
same relationship; the request's `slack_conversation_type` records their surface.

| Group | Columns |
|---|---|
| Identity and parent | `id`, `integration_id` |
| Slack thread | `slack_channel_id`, `slack_thread_root_message_id` |
| Backend identity and context | `backend_conversation_id`, `backend_principal_id`, `backend_protocol_messages`, `backend_protocol_state` |
| Gateway access and lifecycle | `gateway_access_mode`, `gateway_binding_owner_id`, `gateway_binding_state` |
| Row and lifecycle dates | `created_at`, `updated_at`, `last_activity_at`, `closed_at`, `retention_delete_started_at`, `retention_deleted_at` |

`gateway_binding_state` describes the gateway's local binding lifecycle, not
remote backend cancellation. Principal and owner retain separate contracts even
when they have equal values in shared-principal mode. Protocol messages/state are
opaque backend data; the gateway does not rename keys inside those payloads.
Retention keeps one closed binding as a permanent marker for each fully removed
physical thread. `retention_delete_started_at` fences new context work before
bounded deletion begins. `retention_deleted_at` records that deletion finished;
the retained marker no longer contains backend conversation or protocol context.

### `gateway_job`

Each `gateway_job` is one durable prompt-processing job. Execution and publication
have independent states, reasons, counters and update dates in that same row;
their shared identity does not require a second status table.

| Group | Columns |
|---|---|
| Identity and relationships | `id`, `gateway_request_id`, `integration_id`, `conversation_binding_id` |
| Slack source | `slack_event_id`, `slack_channel_id`, `slack_conversation_type`, `slack_thread_root_message_id`, `slack_prompt_message_id`, `slack_prompt_author_id` |
| Prompt | `prompt_text`, `prompt_has_attachments` |
| Gateway execution | `gateway_execution_state`, `gateway_execution_reason`, `gateway_execution_outcome`, `gateway_execution_result_text`, `gateway_execution_claim_count` |
| Backend submission and polling | `backend_submission_started_at`, `backend_next_poll_at`, `backend_poll_attempts`, `backend_poll_ready` |
| Backend observation | `backend_observed_state`, `backend_observed_at`, `backend_observation_uncertain_since` |
| Slack progress content and target | `slack_progress_mode`, `slack_progress_message_id`, `slack_progress_phase` |
| Slack progress publication | `slack_progress_state`, `slack_progress_reason`, `slack_progress_revision`, `slack_progress_sent_revision`, `slack_progress_attempts` |
| Slack progress dates | `slack_progress_next_attempt_at`, `slack_progress_refresh_at`, `slack_progress_rate_limited_until`, `slack_progress_first_sent_at`, `slack_progress_last_sent_at` |
| Row, execution and cleanup dates | `created_at`, `gateway_execution_updated_at`, `gateway_status_updated_at`, `gateway_execution_finished_at`, `content_purged_at` |

`gateway_execution_outcome` includes failures established locally before any
backend submission. `gateway_execution_result_text` is the selected result before
Slack presentation; individual outgoing messages contain the presented parts.
`gateway_execution_claim_count` counts work claims, including observation work,
not the number of prompt submissions.

A completed execution can still have pending or uncertain delivery. It does not
mean that every outgoing message and status update has finished. An absent
submission date, observation date or first-publication date is SQL `NULL`.

### `gateway_elicitation`

One record per job and native form ID holds the producer schema, schema
fingerprint, original invitation index, and the exact Slack response while
it is processed. Pending submissions have a claim fence, an attempt count and
a next-attempt time. The job owns the records through a cascading foreign key.
Content retention removes these records and clears the invitation blocks.
See [forms requested by an agent](elicitation.md).

### `slack_outgoing_message`

`slack_message_blocks` stores optional serialized Slack blocks for an
elicitation invitation. Its nullable value preserves ordinary and historical
delivery entries.

| Group | Columns |
|---|---|
| Identity and parent | `id`, `job_id` |
| Message | `slack_message_index`, `slack_message_kind`, `slack_message_text`, `slack_message_format`, `slack_message_id` |
| Markdown split ancestry | `parent_outgoing_message_id`, `markdown_split_depth` |
| Delivery | `slack_delivery_state`, `slack_delivery_attempts`, `slack_delivery_next_attempt_at` |
| Row dates | `created_at`, `updated_at` |

Answer-part `slack_message_index` values start at zero within a request;
`authentication_notice` uses negative indices. `(job_id, slack_message_index)` is
unique. Message kinds distinguish answer parts, length-repaired
`response_truncated` parts, authentication notices, integration-closure notices
and bounded `delivery_failure_notice` messages. Authentication and failure
notices do not count as answer parts or block subsequent final-answer delivery.
A Slack message ID confirms a known send or an
operator's explicit delivered assertion; it is separate from the prompt ID.

Root parts have `parent_outgoing_message_id=NULL` and `markdown_split_depth=0`.
Emergency Markdown children retain the replaced part's ID and increase its depth
by one. The parent index supports reconstruction of repeated splits. Ancestry
does not add a self-referencing foreign key: the existing job cascade removes the
whole outbox and its history without imposing a database cascade-depth limit.

Each part permits three total claims, including failures before HTTP. Ordinary
retry dates are local to that row; actual Slack 429 responses retain a shared bot
cooldown. Permanent rejection or exhaustion marks the part `abandoned` and skips
remaining unsent parts of that answer. These terminal states release later
answers. Legacy `failed` records are finalized locally without another send.
See [automatic delivery](operations.md#automatic-delivery-and-attempt-history).

### `slack_delivery_attempt`

One child records one claimed outbox publication attempt. Unique
`(outgoing_message_id, attempt_number)` preserves durable numbering; history is
not fabricated for claims made by older versions. A claim can fail before the
Slack POST, so `started` does not mean that Slack received a request.

| Group | Columns |
|---|---|
| Identity and parent | `id`, `outgoing_message_id`, `attempt_number` |
| Observed dates | `started_at`, `finished_at` |
| Result | `outcome`, `error_code`, `error_category`, `http_status`, `duration_ms`, `details`, `slack_message_id` |
| Operation and decision | `operation`, `stage`, `error_origin`, `decision`, `max_attempts`, `retry_after_ms`, `next_attempt_at` |
| Immutable claim snapshot | `payload_kind`, `payload_format`, `payload_characters`, `payload_bytes`, `payload_sha256`, `application_version` |
| Correlation when available | `slack_request_id` |

Outcomes are `started`, `delivered`, `rejected`, `unknown` and `not_sent`.
Successes have history too. Claim creation and parent counter advancement commit
together; the receipt and parent delivery transition also commit together.
An interrupted open attempt becomes `unknown` during recovery. Missing finish,
HTTP and duration observations remain SQL `NULL` and JSON `null`; an observed
zero duration is valid. The new columns are nullable, including on historical
rows whose facts were never observed. Claim metadata freezes the exact saved text
hash/counts and current CLI application version; it is not a copy of the text or
encoded request. The writer chooses the historic decision and next-attempt date
in the same transaction as the delivery result.

New `details` values contain bounded, redacted diagnostic JSON version 1 with
selected native errors/messages/warnings, structural transport/JSON facts and
available expected/observed receipt IDs. Redaction and truncation are explicit;
old plain-text descriptions remain unchanged. Descriptions may quote message
content, so content retention clears them in bounded leaf updates. Raw dependency
errors, complete HTTP bodies and credentials are not retained. Request IDs and
other unavailable facts remain NULL; adding the column is not proof of native
SDK support or reliable per-attempt correlation.

The error-history index is `(error_code, finished_at, id)`; a separate index covers
`slack_request_id`. Existing uniqueness and cascading parent FK are unchanged.
The existing operator `--limit` independently bounds history to 100 rows by
default and 1000 maximum. The table covers outbox publications, not progress
edits or native session calls.

### `slack_delivery_resolution`

| Group | Columns |
|---|---|
| Identity and parent | `id`, `outgoing_message_id` |
| Resolution | `resolution_action`, `duplicate_delivery_risk_accepted`, `slack_message_id` |
| Audit date | `created_at` |

This is an append-only audit of operator decisions for uncertain delivery. A
provided Slack ID is an operator assertion, not a separately verified Slack API
receipt. There is no `updated_at` because existing audit rows are not edited.
An eligible full graph purge can remove audit rows with their outgoing message;
append-only does not require retaining them after their parent graph is deleted.

### `slack_agent_session_publication`

One native Slack session concerns the physical app/workspace/channel/thread and
may span assignment changes. Its `initial_integration_id` remains the original
anchor. `latest_status_job_id` identifies the latest native/hybrid request
that created or refreshed the publication. `status_source_job_id` supplies
the original author/access context for a particular publication.

| Group | Columns |
|---|---|
| Identity and references | `id`, `initial_integration_id`, `latest_status_job_id`, `status_source_job_id` |
| Slack thread and initiator | `slack_channel_id`, `slack_thread_root_message_id`, `slack_initiator_user_id` |
| Native Slack status | `slack_agent_desired_status`, `slack_agent_observed_status`, `slack_session_observed_status` |
| Local publication | `slack_publication_state`, `slack_publication_reason`, `slack_publication_warning`, `slack_publication_revision`, `slack_publication_sent_revision`, `slack_publication_claimed_revision`, `slack_publication_attempts` |
| Publication dates | `slack_publication_next_attempt_at`, `slack_publication_refresh_at`, `slack_publication_rate_limited_until`, `slack_publication_first_sent_at`, `slack_publication_last_sent_at` |
| Row dates | `created_at`, `updated_at` |

Desired status, Slack's returned status for this agent, aggregate session status
and local publication state are different facts. Native `active` means readiness
for another question, not that the conversation is permanently closed. The
workflow preserves source-author authorization when ending historical progress.

## Dates and time ownership

MySQL uses `DATETIME(3)`; SQLite uses `DATETIME` through native Datly time values.
The application normalizes moments to UTC and truncates to milliseconds before
writing/comparing them. Optional moments use SQL `NULL`, not numeric zero or
zero dates. Numeric IDs, counters, revisions and measured durations are not dates.

| Date | What advances it |
|---|---|
| `created_at` | Initial row creation only |
| `updated_at` | Mutation of its owning binding, integration, outgoing message or session publication |
| `gateway_execution_updated_at` | Operations that previously updated the execution/job record |
| `gateway_status_updated_at` | Backend observation/outcome and progress publication, initialization, reconciliation and recovery |
| `gateway_execution_finished_at` | First actual transition to local `completed` or `rejected`; not `needs_review` |
| `last_activity_at` | Accepted nonduplicate prompt, local execution completion or confirmed outgoing delivery |
| `closed_at` | First local closure of the binding |
| `content_purged_at` | Completed removal of a settled request's redundant bodies and its outgoing bodies |
| `retention_delete_started_at` | First durable retirement of a physical thread for full context removal |
| `retention_deleted_at` | Completion of the retained binding marker's context removal |

`gateway_execution_finished_at` is not a declaration that body cleanup is safe.
That stage must also inspect outstanding delivery/publication and unresolved
review states. Full thread retirement instead uses inactivity and explicit owner
permission, then fences and drains local context work. Execution/status update
timestamps preserve their separate operation ownership; neither is an automatic last-change date for every column
in the merged request.

Binding activity moves forward monotonically. Polling, heartbeat, retry scheduling,
configuration reconciliation itself and body redaction do not extend conversation
activity. `content_purged_at` remains `NULL` until eligible body cleanup commits.
Retention lifecycle timestamps are monotonic; resuming a started purge does not
restart its age clock or make a retired physical thread active again.

Operator JSON dates retain Unix-millisecond numbers with `_ms` suffixes; missing
moments are represented as `0` except nullable delivery-history observations,
which remain `null`. A measured acknowledgment latency is a duration:
unknown is `null`, while a known measurement can validly be zero. See
[operator diagnostics](operations.md).

<a id="future-retention-contract"></a>

## Retention

One process-wide worker performs two independent cleanup stages using the existing
Datly workflow and physical-thread owners. New cleanup is disabled unless the
logical integration explicitly configures `retention.enabled: true`. Settings
belong only in `integrations[]`, and apply to historical assignments with the same
logical `name`. The defaults are seven days for settled bodies, 60 days of thread
inactivity, an hourly pass, batches of 100 application rows, a 100 ms pause between
batches and a 30-second work budget per integration. See
[configuration and operation](operations.md#retention).

The worker discovers candidates without loading message bodies, checks eligibility
before mutation and yields between bounded batches. It makes no backend API calls.
Removing or disabling a configured integration stops new cleanup for it; deletion
already begun remains durable and resumes after restart until complete. Startup
checks for unfinished deletion even when new retention is disabled. An explicit
`integrations: []` finishes already-started cleanup before exiting.

Individual sign-in additionally stores `backend_user_session`, unique by
`(integration_id, slack_user_id)`, and its single-use `backend_login_attempt`
records. `backend_user_session.session_value` holds the exact opaque Agently
session ID without encryption or additional encoding; treat it as a credential.
`slack_user_display_name` is an optional informational label recorded at sign-in,
stored as empty text when unavailable. It does not participate in keys or access
checks. The original backend account remains in
`conversation_binding.backend_principal_id`; the current linked account is in
`backend_user_session.backend_principal_id`.
Attempts reference their originating jobs. Account-link and credential lifetimes
are independent of conversation-content retention; see [individual sign-in](user-auth.md).

### Remove redundant bodies and preserve continuation

For an eligible, settled request, cleanup clears in bounded atomic batches:

- `gateway_job.prompt_text`;
- `gateway_job.gateway_execution_result_text`;
- `slack_outgoing_message.slack_message_text` for that request;
- then records `gateway_job.content_purged_at` only after all outgoing bodies are
  cleared, together with the request's own body removal in the final transaction.

A request with many outgoing parts can require several batches. A partial body
cleanup never claims completion by setting `content_purged_at` early.
Execution completion and every outgoing message's terminal update must both be
older than `content_days`. Redaction preserves their activity and delivery times;
clearing an early batch does not restart the retention clock for the remaining parts.

Rows, identifiers, deduplication, original author/access data, states, counters,
resolution audit, technical attempt metadata and binding remain. Diagnostic
`details` are cleared under the same physical row budget as other content.
New questions in the old
thread continue through the same backend conversation. Work with pending/sending messages,
uncertain delivery or unresolved intervention must not be treated as redundant
simply because its creation or execution-completion date is old.
This cleanup uses `UPDATE`; delete cascades do not affect body redaction.

`backend_protocol_messages` and `backend_protocol_state` remain for both backend
kinds while continuation is preserved. Agently owns server-side history; generic
AG-UI uses the saved protocol context when constructing its next run. Protocol
context may contain the same text, so this partial cleanup removes redundant
copies rather than promising complete erasure of conversation content.

### Forget the entire old conversation

Full cleanup removes old local context and its request/delivery graph, while
retaining one minimal closed `conversation_binding` as a permanent physical-thread
marker. The marker loses backend conversation and protocol context when
`retention_deleted_at` is set. A later prompt in that Slack thread receives a local
notice to start a new thread; it cannot silently start a replacement backend
conversation without its former history. The original Slack and backend
conversations are not deleted.

Deletion must consider the entire physical Slack thread across historical
assignments, not just one binding. Session publication pointers can reference
requests from earlier assignments. Admission checks the physical thread's
inactivity and all affected logical owners' opt-in once. Full removal does not
wait indefinitely for aged executions or uncertain delivery to settle. Cascades
do not decide eligibility or authorize deletion. Before the graph is removed,
`retention_delete_started_at` and local closure are committed under the physical
thread owner. That fence prevents fresh prompts or late context operations from
reviving it. Local context operations are canceled and drained before deletion;
remote work is not canceled and unknown sends are not declared delivered. Bounded
deletion then follows this dependency order:

```text
backend_login_attempt / slack_agent_session_publication
                         ↓
slack_delivery_resolution / slack_delivery_attempt
                         ↓
slack_outgoing_message
                         ↓
gateway_job
                         ↓
conversation_binding (remove other bindings; retain one closed marker)
```

The foreign-key cascades remain defined, but retention explicitly removes leaf
rows in bounded batches before deleting their parents. Cascaded children count
toward the mutation budget; a single parent must not hide an unbounded delete.

Remove login attempts referencing the deleted jobs before those jobs. A user's
`backend_user_session` can serve other conversations and is retained. Conversation
retention does not delete accounts or reusable sessions. DM account commands and
local rejection notices continue through the existing unbound inbox/outbox path
while the old context is being removed.

An integration can be removed only when it is no longer active in configuration
and has no remaining references, including permanent closed-thread markers.
Integration and binding deletion do not cascade; publication source authors are
not implicitly reassigned. Removing an old unresolved delivery does not declare
success or unblock a conversation: the physical thread stays permanently closed.

The indexes support candidate scans by `(content_purged_at,
gateway_execution_finished_at, id)` and `(last_activity_at, id)`, request lookup
by binding/completion, and indexed traversal of outgoing-message and native
publication foreign keys. They support bounded batches without indexing every
timestamp. Neither cleanup stage performs `VACUUM`, `OPTIMIZE TABLE` or automatic
file compaction. Clearing redundant bodies does not promise complete erasure while
protocol snapshots are kept for continuation.

The observation fields retain the last confirmed backend state and its timestamp.
A nullable `backend_observation_uncertain_since` records the start of a continuous
loss of current confirmation. Repeated errors and restarts do not advance it; a
current confirmation clears it. The 20-minute uncertainty budget is independent
of total execution duration.

`gateway_job.gateway_job_kind` distinguishes prompts from local DM account
commands. Existing records default to `prompt`. Account commands use the same
durable jobs and outbox, without a backend conversation binding or agent progress.
