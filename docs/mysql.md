# MySQL storage

The gateway supports SQLite and MySQL 8.0 through the same embedded Datly object
graphs: generated readers/writers and one private typed storage workflow run
inside the gateway. The configured driver and DSN select the database connection;
the generated Go and SQL are shared. No separate Datly HTTP service is required.

Use one dedicated database per gateway process. Multiple configured integrations
share one assignment table with numeric identities and scoped conversation and
queue records. Multi-process recovery and HA are not supported; stop the runtime
before operator commands. See [multiple integrations](integrations.md).
The local E2E database is named `slack_ai_gateway`, while its tables and
gateway behavior remain independent of the configured Agently agent.

## Provision a local database

The explicit Endly workflow requires Docker, Endly and local MySQL credentials.
Prepare the credentials once before initializing the local fixture or using
the default local connection for standalone Datly transcription/validation.

First check whether `~/.secret/mysql-e2e.json` already exists. It may be shared
with Agently Core or other local E2E workflows. Reuse it only when its credentials
match the local gateway MySQL server; do not overwrite an existing shared file
just to configure this project.

If the credential file does not exist, create it through Endly:

```sh
endly -c=mysql-e2e
```

Enter username `root` and password `dev` for the project's standard local
fixture. Endly writes `~/.secret/mysql-e2e.json` and owns its credential encoding
and encrypted-password loading. Do not handwrite a plaintext JSON credential
file. For an existing MySQL volume, the password must match the one used when
that volume was initialized; creating credentials does not change MySQL's password.

If the existing shared credential belongs to another server, create a separate
one with `endly -c=mysql-slack-e2e` and select it with
`mysqlCred=mysql-slack-e2e.json` on the initialization, transcription and
validation commands below. `mysqlCred=/absolute/path/another.json` is also
supported. Keep the shared file intact; see the
[credential setup examples](../e2e/mysql/README.md#create-local-credentials-once).

Then, from `e2e/`:

```sh
endly -t=init
```

Stop the gateway first. This workflow creates or reuses the project's own MySQL
container and persistent volume, bound to `127.0.0.1:3309`. **Every `init` drops
and recreates only `slack_ai_gateway`**, then applies
`script/mysql/schema_versioned.ddl`. All previous local gateway tables and rows
are removed; the current schema starts empty without migrating old data.

The container, volume, authentication and other databases remain unchanged.
Use the original password when restarting an existing volume. This explicit
local reset does not run during gateway startup or reset Agently test databases.
See the [fixture instructions](../e2e/mysql/README.md).

For another environment, have its database administrator apply the versioned
schema explicitly and configure the gateway's DSN for that database. The gateway's
`run`, `status` and `resolve-delivery` commands do not create, migrate or repair a
MySQL schema and do not check its version. `migrate` supports SQLite only.

The current MySQL schema is **version 7**. The version-1 baseline contains the
original eight business tables, individual authentication, account-command
classification, runtime indexes and the two delivery-leaf cascades.
`schema_upgrade_2` adds the retention timestamps and supporting indexes.
`schema_upgrade_3` adds the owned `gateway_job_attachment` table without changing
existing tables or rows. `schema_upgrade_4` adds `slack_delivery_attempt` through
the exact `3 -> 4` transition. `schema_upgrade_5` extends that history through the
exact `4 -> 5` transition with fourteen nullable diagnostic columns and the
`(error_code, finished_at, id)` and `slack_request_id` indexes.
`schema_upgrade_6` adds nullable `parent_outgoing_message_id`, non-null
`markdown_split_depth` with default zero, and the parent index through `5 -> 6`.
It can adopt the same complete definition provisioned by Skeema. No self-referencing
foreign key is added; deletion remains owned by the existing job cascade.

`schema_upgrade_7` adds the owned `gateway_elicitation` table and a nullable
`slack_message_blocks` column through `6 -> 7`. Both definitions can be
prepared through Skeema.

An empty database receives all seven steps. Compatible unversioned gateway tables
are retained through native `CREATE TABLE IF NOT EXISTS`; no row-emptiness check
is required. Applying the current script preserves existing rows along each path:

| Installed version | Applied transitions |
| --- | --- |
| 1 | `1 -> 2 -> 3 -> 4 -> 5 -> 6 -> 7` |
| 2 | `2 -> 3 -> 4 -> 5 -> 6 -> 7` |
| 3 | `3 -> 4 -> 5 -> 6 -> 7` |
| 4 | `4 -> 5 -> 6 -> 7` |
| 5 | `5 -> 6 -> 7` |
| 6 | `6 -> 7` |
| 7 | No business-table DDL |

Reapplication does not repair arbitrary schema drift. Recognizably incompatible
unversioned definitions are rejected. The script applies only exact known
transitions; unrecognized installed versions leave business tables and version
metadata unchanged. Each future MySQL change adds one exact-version transition
and records the next version only after its changes succeed.

## Prepare an existing database for delivery recovery

The canonical Skeema definition of `slack_delivery_attempt` has 26 columns,
including the original twelve, the unique `(outgoing_message_id, attempt_number)`
key and cascading FK to `slack_outgoing_message.id`. It adds fourteen nullable
columns for operation, stage, origin, decision, budget, retry timing, payload
metadata, Slack request ID and application version. `details` remains nullable
`TEXT`, preserving earlier plain-text diagnostics alongside new structured JSON.
Existing history, IDs and counters remain intact; absent historical observations
stay NULL and are not reconstructed from today's payload or application version.

Before its first production use, Skeema can create the complete table ahead of
the application update. If the 040 runtime has already used the database, the
table can contain attempt history: preserve it when extending the definition.
The added nullable columns also allow the earlier MySQL runtime's reads and
writes to continue. Creating the FK or altering the table can briefly wait for
metadata locks. This additive runtime compatibility does not make an older
provisioning script compatible with the new definition.

Before any DDL, verify the server and schema using the actual deployment
connection:

```sql
SELECT @@hostname AS server_host, @@port AS server_port,
       DATABASE() AS selected_schema;
```

For databases managed solely through Skeema, applying the complete matching
table definitions is sufficient for runtime compatibility. MySQL runtime does
not require `schema_version` or `get_schema_version()`. Version 7 describes the
repository's versioned provisioning path; Skeema maintains definitions only.
If that path is used and its function exists, inspect `SELECT get_schema_version()`
separately. Do not call a nonexistent version function to verify the target host.

The versioned script contains `USE slack_ai_gateway`; another selected Workbench
schema does not change its target server. Verify the approved host and the
`slack_ai_gateway` schema before applying either the Skeema definition or script.
Never use the destructive local `endly -t=init` workflow on a deployed database.

For an application update using versioned provisioning, stop all gateway writers
and operator processes, take a consistent backup, then apply the complete matching
`script/mysql/schema_versioned.ddl` from this release. Both the `3 -> 4` and
`4 -> 5` transitions validate the exact original twelve-column shape or the
complete canonical 26-column Skeema shape, including types, nullability, defaults,
collations, indexes and the cascading FK. Partial extensions and incompatible
definitions are rejected before that transition changes tables or its version.
The `4 -> 5` step extends a conforming twelve-column table or adopts an already
complete Skeema table, then records version 5 only after validation succeeds.

The `5 -> 6` step then adds or adopts split ancestry on `slack_outgoing_message`,
preserving all existing rows, IDs, counters and attempt history. Historical
messages retain a NULL parent and depth zero.

Verify `get_schema_version() = 7`, `SHOW CREATE TABLE slack_delivery_attempt`,
`SHOW CREATE TABLE slack_outgoing_message`, and
the retained attempt rows and counters before starting the new binary. Compare
the row count with the pre-upgrade count; it need not be zero if 040 has been
used. The upgrade never fabricates old attempts or fills unobserved diagnostic
fields. Runtime startup does not perform this upgrade or require version
metadata; its native mapped reads and writes require the prepared columns.

Run one gateway writer version at a time. After the new runtime has written
`abandoned`, `skipped`, `response_truncated` or attempt history, an older binary
cannot safely take over that queue without a separate rollback assessment.
Keep the expanded schema and history; do not reset counters or downgrade the DDL.
No production DDL or deployment is performed by these setup instructions.

## Prepare an existing database for attachments

Apply `script/mysql/schema_versioned.ddl` directly to the gateway's verified
MySQL server and schema after taking a consistent backup. The existing version-2
runtime can continue using the expanded schema while the new attachment table is
empty. Creating the child FK can briefly wait for a metadata lock on `gateway_job`.
Never use the destructive `endly -t=init` fixture for a deployed database.

Before applying the script, check `SELECT DATABASE(), get_schema_version()` on
the intended connection. The current script finishes at version 7. The newly
created `gateway_job_attachment` table is empty only when uploads have not
already been used; an existing table and its rows are preserved. The script
itself contains `USE slack_ai_gateway`; selecting a different Workbench tab does
not change its target server.

This is storage preparation, not activation of uploads. Deploy the uploader,
receipt recovery and attachment retention together after Slack permission setup.
Do not mix old and new workers after file jobs are accepted: old code cannot
prepare their files. A later code rollback requires resolving unfinished file
jobs and maintaining retention of their metadata; keep the expanded schema.

## Upgrade an existing database for retention

1. Stop every gateway and operator process using the database.
2. Take a consistent backup.
3. Apply the current versioned DDL directly to the gateway database:

   ```sh
   mysql --host=DB_HOST --port=3306 --user=DB_USER --password slack_ai_gateway < script/mysql/schema_versioned.ddl
   ```

4. Start the new gateway version with its normal configuration. Retention stays
   disabled until explicitly enabled for an integration.

Run the command from the repository root and adjust the host, port, user and
database to the deployment. The client prompts for the password. This upgrade
adds nullable `conversation_binding.retention_delete_started_at` and
`retention_deleted_at` plus indexes; it does not reset the database or remove
existing jobs, bindings or linked sessions. Runtime startup does not apply DDL.
**Do not use `endly -t=init` to preserve data:** that local fixture command always
drops and recreates `slack_ai_gateway`. See [retention operation](operations.md#retention).

## Configure the gateway

Replace the entire `storage` section in the existing runtime configuration:

```yaml
storage:
  driver: mysql
  dsn: '${Username}:${Password}@tcp(127.0.0.1:3309)/slack_ai_gateway?parseTime=true&loc=UTC&timeout=5s&readTimeout=5s&writeTimeout=5s'
  secret:
    URL: file:///absolute/path/mysql.json
    Key: blowfish://default
```

The DSN retains the address, database and options; Scy loads the username/password
from the resource, and Datly performs native substitution when opening storage.
Do not set `storage.path` with MySQL. `storage.secret` is optional when using a
complete DSN for local development. There is no environment-variable fallback.

The process shares one Datly connection pool across all integrations: at most
10 open connections, with up to 4 retained idle. Native identity allocation uses
this same pool; its additional transaction is included in the budget. Independent
operator processes and schema tools have their own connections and must be
accounted for separately when setting a database-user connection limit.

The driver `timeout`, `readTimeout` and `writeTimeout` options bound transport
operations. A canceled context alone does not prove that COMMIT or ROLLBACK has
finished. Thread executors remain occupied until native completion; shutdown
joins them before closing storage.

Create the runtime credential file with `scy secure --target basic`, following
[secret setup](secrets.md). Use the actual credentials of an existing volume.
The runtime resource is independent of the credential file selected by Endly for
provisioning and Datly discovery. Keep real credentials and resource locations
outside version control.

For production, set the database address and choose an AWS Secrets Manager
resource in `storage.secret.URL`. Configure verified MySQL TLS when supported by
the deployment, for example by adding `&tls=true` when its certificate is trusted
by the gateway. The configured database must already be provisioned.

```sh
go run ./cmd/slack-ai-gateway validate-config --config /absolute/path/gateway.local.yaml
go run ./cmd/slack-ai-gateway run --config /absolute/path/gateway.local.yaml
```

Validation checks configuration without loading credentials or connecting.
Commands that open MySQL load its credential resource at that point. Missing or
unavailable storage causes an error; the gateway never switches to SQLite.

The MySQL baseline includes `gateway_job_state`,
`slack_agent_session_publication_cooldown`, `integration.backend_identity_mode`,
`backend_user_session` and `backend_login_attempt`. The latter has both its job
index and `backend_login_attempt_session (backend_user_session_id,
session_revision, id)` for per-user latest-attempt lookup.

Four owned leaf relationships use `ON DELETE CASCADE`:
`slack_outgoing_message.job_id` and `gateway_job_attachment.job_id` →
`gateway_job.id`, and `slack_delivery_resolution.outgoing_message_id` and
`slack_delivery_attempt.outgoing_message_id` → `slack_outgoing_message.id`.
Other foreign keys remain restrictive. `gateway_job.gateway_job_kind` is
`VARCHAR(128) NOT NULL DEFAULT 'prompt'`; historical prompt text is not
reclassified as commands. `backend_user_session.slack_user_display_name` is
unindexed `TEXT NOT NULL DEFAULT ('')`. The native Agently session ID is stored
directly in `session_value`, without an application session-encryption key.

SQLite uses the unchanged `001_initial.sql` baseline followed by
`002_delivery_attempt.sql`, `003_delivery_attempt_diagnostics.sql`,
`004_markdown_split_lineage.sql` and `005_elicitation.sql`.
Stop every runtime and operator process, take a consistent backup, then run
explicit offline `migrate` before opening a canonical version-1 through version-4
database with this release. Migration 002 expands the outgoing-message state/kind
checks, preserves outbox rows, resolution audit and identity sequences while
rebuilding those existing leaves, and creates the attempt table. Migration 003
adds the fourteen nullable diagnostics and two indexes without rebuilding attempt
history. It preserves rows, IDs, FK cascades and `sqlite_sequence`; migration
002 and its checksum remain unchanged. Newly added facts for old attempts remain
NULL. Migration 004 adds nullable parent IDs, depth defaulting to zero and a
parent index. Migration 005 adds elicitation storage and rebuilds the outbox
and its two delivery-history leaves, preserving their rows, ancestry and
sequences. Earlier migration checksums remain unchanged.

An older SQLite runtime rejects the newer migration history by design; additive
MySQL compatibility is not a SQLite rollback guarantee. Unsupported earlier
development histories are rejected and never silently rebaselined or erased.
See [offline SQLite migration](operations.md#initialize-a-database-offline).

Stop the gateway before applying this DDL. Use direct DDL application when
keeping existing data: **`endly -t=init` still drops and recreates its local
database**. Fresh MySQL databases finish at version 7.

The [eleven business tables](schema.md) use fourteen single-column foreign keys to
stable parent IDs. `integration` records Slack app/workspace and backend/agent
assignments, with a logical name and configuration-derived `active` flag. The
gateway reconciles assignments at startup; replacing/removing one closes its old
local work. Numeric IDs are internal and inactive historical IDs are never revived.
See [assignment lifecycle](integrations.md#recorded-assignments-and-restarts).

`gateway_job` combines each prompt's execution, backend observation and Slack
progress metadata. It and `conversation_binding` reference their numeric
assignment. `slack_outgoing_message` obtains its Slack destination through
`job_id`. Deduplication is global `UNIQUE(slack_event_id)` while request primary
keys remain numeric. Native session publications retain an immutable
`initial_integration_id`; their source/latest requests must agree on the physical
Slack app/workspace/channel/thread. The transactional workflow owns these
cross-record agreements; individual foreign keys enforce parent existence.

Slack message IDs remain text: `slack_prompt_message_id`,
`slack_thread_root_message_id`, `slack_progress_message_id` and `slack_message_id`.
`backend_conversation_id` identifies the backend conversation.
`gateway_request_id` remains stable across observation/recovery;
`backend_submission_started_at` records the start of a submission attempt, not
proof of remote acceptance. There is no duplicated `turn_id` column.

Bounded external IDs and Slack message/thread IDs use `VARCHAR(255)`; fixed
state, mode, outcome, kind, format, backend-type and resolution-action values
use `VARCHAR(128)`. Reason codes remain `VARCHAR(255)` and open-ended backend
IDs/endpoints remain `TEXT`. The largest declared key,
`gateway_job_thread`, fits at 2,568 bytes on the verified 16 KiB InnoDB setup.
DDL and Skeema definitions use the server default row format, without an explicit
`ROW_FORMAT` clause. See [capacity contracts](schema.md#naming-and-capacity-contracts).

Persisted moments use `DATETIME(3)` in UTC, with absent/not-yet moments as SQL
`NULL`. IDs, attempts, revisions and duration measurements remain numeric.
Application-supplied moments are normalized to UTC and truncated to milliseconds;
the native MySQL driver reads dates with `parseTime=true&loc=UTC`. Timestamp fields
in operator JSON remain Unix-millisecond numbers, independent of the database
representation. Required row creation/update dates and the separate execution
and status update dates retain their operation-specific meanings.

Optional [retention](operations.md#retention) removes redundant prompt/result/
outgoing text while preserving IDs, metadata and protocol context needed to
continue old threads. Full inactive-thread cleanup removes the local conversation
graph and retains one permanent minimal closed-thread marker. Body cleanup uses
bounded `UPDATE` batches and does not activate delete cascades. Full cleanup
explicitly removes referencing login attempts, session publications, resolution
audit rows, delivery-attempt history and outgoing messages in bounded leaf batches before removing jobs
and surplus bindings. The cascade definitions remain, but are not used to hide an
unbounded child deletion inside a parent batch. Integrations and linked account
sessions are retained. See [the schema contract](schema.md#retention).

Query and delivery authorization continues through the existing policy and
original author/binding context. Terminal notices can use a still-authorized
transport for the same Slack app/workspace without starting the old backend;
missing historical credentials are never reconstructed from the database.

Selecting MySQL does not copy SQLite rows, conversation bindings, pending replies
or thread history. Keep the previous database if it is needed for inspection.
Diagnostics and uncertain-delivery reconciliation use the same commands and JSON
format with either driver; see [operations](operations.md).

## Generate and verify Datly graphs

Use the stock Datly v1 CLI matching the Datly revision in `go.mod`. Authoritative
sources live in [`dql/`](../dql/README.md); generated Go and embedded SQL live
under `internal/datly/`. Edit DQL rather than generated files. Application-owned
sidecars and shared predicates also live under `internal/datly/`; the storage
adapter and transactional orchestration stay in `internal/storage/`.
MySQL remains the reference metadata source for generation. These same components
run on SQLite without regeneration or a MySQL server.

From `e2e/datly/`:

```sh
endly -r=run
```

This workflow starts an isolated MySQL container on a random loopback port,
applies the DDL and transcribes the common graphs once. It validates them against
both MySQL and a temporary SQLite fixture, then runs the SQLite, MySQL and shared
Datly storage suites. Each live MySQL test receives its own database. The disposable
container and storage are removed afterward. This does not reset the persistent
database on port 3309 and requires neither the personal MySQL credential file
nor Slack or Agently credentials.

For generation or validation against the initialized local fixture, use
`endly -r=transcribe` or `endly -r=validate` from `e2e/datly/`. They load the
local E2E credentials through Endly and connect to
`127.0.0.1:3309/slack_ai_gateway`. These standalone commands use the existing
fixture; they do not start MySQL, recreate the database or run initialization.
Their default credential name is `mysql-e2e.json`; use `mysqlCred` to choose
another file. An explicit `dsn` workflow parameter overrides the discovery
connection and bypasses the personal credential file, without changing local
initialization.
The gateway runtime uses its configured DSN and optional Scy credential resource.
Ordinary `go test ./...` skips live MySQL tests unless
`SLACK_AI_GATEWAY_MYSQL_TEST_DSN` is set. Details and test-user requirements are in
the [Datly workflow instructions](../e2e/datly/README.md).

## Audit retention indexes

The opt-in MySQL retention audit compares both retention child indexes, each
index removed separately, and both removed. It creates a fresh test database for
each trial on the server selected by `SLACK_AI_GATEWAY_MYSQL_TEST_DSN`; use an
isolated disposable MySQL 8.0 server with administrative test credentials.
Provisioning, seeding and assertions are excluded from operation latency.

```sh
SLACK_AI_GATEWAY_RETENTION_LOAD=1 go test ./internal/storage/datly \
  -run '^TestRetentionMySQLIndex(Audit|ReviewAudit)$' \
  -count=1 -timeout=12h -v
```

The large audit uses 100,000 jobs and 250,000 outgoing parts, additional extreme
threads, repeated native operations, captured SQL and `EXPLAIN ANALYZE`. It can
take several hours. Run it without competing database loads. Structured
`mysql_retention_index_audit` records contain dataset fingerprints, operation
timings, SQL counters, plans and InnoDB index-page estimates. Native operation
deadlines remain in force; a failed baseline or unstable comparison does not
justify removing an index.

Run the independent correctness companions separately:

```sh
SLACK_AI_GATEWAY_RETENTION_LOAD=1 go test ./internal/storage/datly \
  -run '^TestRetentionMySQLIndex(Contract|ExtremeContract|Worker)$' \
  -count=1 -timeout=1h -v
```

They check continuation, recovery, foreign keys, complete extreme cleanup,
observed transaction row limits and foreground work during paced cleanup.
Passing these checks does not replace the timing acceptance criteria. These are
development experiments, not machine-speed assertions in the normal test suite
or a production load test.
