# Slack AI Gateway

A Go service connecting Slack channels and opt-in direct messages to Agently or
protocol-only AG-UI backends.
Each Slack thread maps to a conversation under its saved backend execution identity.
Questions in a channel require a bot mention, including thread follow-ups. Direct
messages use a separate access policy and do not require mentions.

New Agently conversations receive a title from the first question, with whitespace
collapsed and a limit of 200 Unicode characters including a trailing ellipsis when
shortened. The full question is unchanged. Follow-ups and restarts do not rename
conversations; existing conversations are not backfilled.

DM reply broadcasts (`thread_broadcast`, shown as "Also sent as direct message")
are intentionally ignored. Send an ordinary threaded reply to continue; see
[broadcast replies](docs/direct-messages.md#broadcast-replies).

The gateway persists questions, conversation bindings, final replies and progress
state in SQLite or MySQL. It reports progress while Agently works and delivers completed
answers in the selected presentation mode. Interrupted executions are observed
without resubmitting prompts; uncertain remote effects require operator review.
Answer text is not streamed to Slack.

Both database drivers use the same embedded Datly readers, writers and storage
workflow. The configured driver selects the connection; it does not select a
separate implementation or require regenerating code. Schema installation and
SQLite file preparation remain specific to the selected database.

The [storage schema](docs/schema.md) groups execution and progress in one
`gateway_job` table. Eight business tables preserve routing, backend conversation
identity, delivery history, individual sign-in and native Slack publication
metadata. Dates use UTC with millisecond precision. Optional
[retention](docs/operations.md#retention), configured per integration, removes
redundant bodies while preserving continuation or removes inactive local context
while retaining a permanent closed-thread marker. New cleanup is disabled by
default; reusable user sessions and remote Slack/backend history are retained.

## Requirements

- Go 1.26 or newer when building from source.
- An Agently deployment with the configured agent and a permitted account, using
  shared `oob_session` or individual `user_oauth` sign-in, or a compatible AG-UI
  execution endpoint. Individual sign-in supports DMs only and has an
  [unresolved Core dependency](docs/user-auth.md).
- A Slack app installed in one workspace, with Socket Mode enabled.
- SQLite storage, or a provisioned MySQL 8.0 database. Socket Mode is the supported transport.

Shared-account integrations execute through their configured backend identity.
Individual `user_oauth` integrations use each DM user's verified Agently identity.
Slack access rules govern invocation; they do not grant backend data/tool permissions
or hide responses from channel readers.

## Build release archives

From the repository root, run:

```sh
endly build
```

The workflow requires Endly, Go 1.26 or newer, Bash, `tar` and `shasum` on the
build host. It reads and trims the root `Version` file once, without changing it,
and builds Linux amd64, macOS amd64/arm64 and Windows amd64 with CGO disabled.
An empty version or a failed build stops the workflow.

For `Version` containing `v0.1.0`, the following files appear next to `build.yaml`:

```text
slack-ai-gateway_linux_amd64_v0.1.0.tar.gz
slack-ai-gateway_darwin_amd64_v0.1.0.tar.gz
slack-ai-gateway_darwin_arm64_v0.1.0.tar.gz
slack-ai-gateway_windows_amd64_v0.1.0.tar.gz
SHA256SUMS
```

Each archive contains only `slack-ai-gateway`, or `slack-ai-gateway.exe` on
Windows. Temporary compilation files are removed on success or failure; the
development executable in `bin/` is not replaced. Verify the archives with
`shasum -a 256 -c SHA256SUMS`, then attach the four archives and checksum file to
the release manually. The workflow does not create tags, publish releases or
package private configuration, credentials or databases.

The release executable reports the embedded `Version` with `--version` or `-v`,
without reading configuration or connecting to services. A normal `go build`
reports `dev`. Cross-compilation verifies the target binary can be built; native
runtime verification on the destination operating system remains separate.

Each `run` invocation logs the embedded version once, before parsing command flags
or loading configuration, including when startup later fails:

```text
time=... level=INFO msg=gateway_starting version=v0.1.0
```

This records a startup attempt; component readiness is reported separately. A
normal `go build` or `go run` logs `version=dev`. The startup entry identifies the
version used by that process, while `--version` checks the executable currently
at the supplied path, which may have been replaced since the process started.

## Setup

The following setup uses a shared `oob_session` account. For individual DM sign-in,
follow [individual Agently sign-in](docs/user-auth.md).

1. Create/install the app using the [Slack manifest](examples/slack-app-manifest.yaml).
   Create an app-level token with `connections:write` and obtain the bot token.
   Invite the bot to each channel where it should respond.
2. Prepare a personal configuration outside the repository:

   ```sh
   install -d -m 700 "$HOME/.slack-ai-gateway/config" "$HOME/.slack-ai-gateway/db"
   cp -n examples/gateway.example.yaml "$HOME/.slack-ai-gateway/config/gateway.local.yaml"
   chmod 600 "$HOME/.slack-ai-gateway/config/gateway.local.yaml"
   ```

   `cp -n` preserves an existing file. Edit the placeholder Slack app, workspace
   and channel IDs, access policy, Agently URL, agent and execution principal.
   The single [runtime example](examples/gateway.example.yaml) starts with one
   selected public channel. See [access policy](docs/access-policy.md) for workspace
   routing, private channels and user restrictions, or [DM setup](docs/direct-messages.md).
3. Create or reuse the private Scy resources referenced by that configuration:

   | Configuration field | Resource contents |
   | --- | --- |
   | `integrations[].slack.app_token_secret` | App-level token beginning with `xapp-` |
   | `integrations[].slack.bot_token_secret` | Bot token beginning with `xoxb-` |
   | `integrations[].backend.auth.secret` | Basic credentials for the execution account |

   Each resource has `URL` and explicit `Key: blowfish://default` fields.
   Local resources use absolute file paths or local `file://` URLs; production
   resources can use AWS Secrets Manager. Follow [secret setup](docs/secrets.md)
   for interactive `scy secure` commands and production examples. The configured
   `principal_id` must match the authenticated Agently subject; see
   [authentication](docs/agently-contract.md).

   The runtime does not read Slack tokens, OOB references or MySQL DSNs from
   environment variables. Keep real resource locations and credentials outside
   version control, in a private configuration and secret store.
4. Build, validate, check the backend, then start:

   ```sh
   go build -o bin/slack-ai-gateway ./cmd/slack-ai-gateway
   ./bin/slack-ai-gateway validate-config --config "$HOME/.slack-ai-gateway/config/gateway.local.yaml"
   ./bin/slack-ai-gateway check-agently --config "$HOME/.slack-ai-gateway/config/gateway.local.yaml"
   ./bin/slack-ai-gateway run --config "$HOME/.slack-ai-gateway/config/gateway.local.yaml"
   ```

`validate-config` is entirely offline. `check-agently` is an optional, bounded,
one-shot diagnostic: it logs in and verifies the session identity and protected
agent listing, without gateway storage, Slack or a conversation/query. It does
not verify downstream tool permissions.

For `oob_session`, `run` connects Slack and establishes the Agently session
independently.
Wait for both `slack_connection state=ready` and `agently_backend state=ready`
before testing a new question. Temporary backend or IdP failures keep Slack
connected while authentication recovers. Questions received before readiness or
during an outage get a durable notice that they were not submitted; they never
run automatically after recovery. Started requests are observed using their
original identifiers without submitting another prompt. Invalid configured
secrets, configuration, storage or Slack setup still prevent normal startup. See
[connection recovery](docs/operations.md#agently-connection-recovery).
Individual `user_oauth` sign-in has no integration-wide backend readiness; see
[user behavior and recovery](docs/user-auth.md#user-behavior-and-recovery).

Replies require `chat:write`. Channel support also needs `app_mentions:read` and
`channels:read`; private channels need `groups:read`. Both `workspace_members_only` and
`workspace_members_and_guests` require `users:read` to verify active local accounts.
DM needs `im:read`,
`im:history` and `message.im`. Reinstall the app after changing scopes. The manifest
includes the agent experience used by optional native progress indicators.

Files uploaded directly to Slack can be sent to Agently with or without text.
Grant the bot `files:read`, reinstall/reauthorize the app, and prepare MySQL version-6 table definitions (or their canonical Skeema equivalents)
before deploying this version. Files are uploaded before Query, with a 64 MiB limit per
file; a failed file never falls back to a text-only question. See
[file uploads](docs/attachments.md) and
[database preparation](docs/mysql.md#prepare-an-existing-database-for-attachments).

## Configuration and storage

Always pass `--config`; there is no automatic configuration discovery. The example's
`../db/gateway.sqlite` resolves relative to the copied YAML, placing data in
`~/.slack-ai-gateway/db/`. The SQLite path does not expand `~` or environment
variables. Use absolute locations for local secret resources.
These directories are a recommended layout, not a dependency on Agently's own storage.

`run` automatically creates a missing SQLite file and its current schema, with
file mode `0600`. The parent directory must already exist. Existing databases are
checked, never automatically migrated or overwritten. `migrate` remains available
for offline initialization, including an existing empty file. The current SQLite
schema is version 4: explicit `migrate` preserves canonical version-1, version-2
and version-3 databases while adding delivery history, diagnostics and Markdown
split ancestry. Unsupported prerelease histories remain incompatible.
See [operations](docs/operations.md) for backups, schema checks and recovery.

For MySQL, replace the example's entire `storage` section with:

```yaml
storage:
  driver: mysql
  dsn: '${Username}:${Password}@tcp(127.0.0.1:3309)/slack_ai_gateway?parseTime=true&loc=UTC'
  secret:
    URL: file:///absolute/path/mysql.json
    Key: blowfish://default
```

Scy reads the credential resource and Datly fills the username/password in the
DSN when storage opens. Configuration validation reads no secrets and makes no
connection. Provision MySQL explicitly before `run`.
The gateway does not create or migrate its MySQL schema, check its schema version,
or fall back to SQLite. See [MySQL setup and Datly verification](docs/mysql.md).

Runtime connections always use `integrations[]`, including a single bot. Each
entry groups technical Slack settings, its backend connection and independent
`access.channels` / `access.direct_messages` rules. A present surface requires
explicit `enabled`; omission disables it. The general channel rule has `scope`,
channel filters, privacy and `users.scope`. An exact `channel_overrides` entry
replaces that whole rule, with no inherited fields or lists. The channel master
switch still disables all exact rules. See the
[complete worked example](examples/access/full.yaml) and
[nine smaller access recipes](examples/access/README.md).

The former single-integration format, `access_mode`, `slack.channel_id`,
`slack.channels`, global/default user layers and old mode names are rejected.
Rewrite the private YAML before starting this version; permission-only changes
require no database migration. See [upgrading access configuration](docs/access-policy.md#offline-verification-and-upgrading).

For several bots, use [self-contained integration blocks](docs/integrations.md).

Each integration may set `display_name: Viant Steward` (or another name) for
textual progress, sign-in and response-link labels. Omit it for neutral wording.
It does not rename the Slack app or change the backend agent/account. Changing
the label preserves existing assignments, sessions and conversations. See
[response presentation](docs/response-presentation.md), including local workspace
verification while the matching SDK change is unpublished.
Each entry has a stable logical `name`, nested Slack settings and its complete
backend connection. Numeric assignment IDs are generated by the database.
Changing an execution assignment closes its old conversations; new top-level
messages use the new assignment. An unchanged restart retains normal recovery.

Use one gateway process per database; configured integrations share scoped storage. Stop the runtime
before operator commands. Deployment exclusivity is an operational requirement for
both SQLite and MySQL; a second process is not automatically rejected. Multi-process
recovery and HA are unsupported. SQLite uses its native database locking without
an additional application `.lock` file. Old `.lock` files are ignored and left untouched.
Keep SQLite on local disk and protect database access and backups: questions and
answers are stored. Do not reuse a Slack-only smoke database
for real Agently conversations. Changing the storage configuration does not copy
existing conversations or pending work between databases.

YAML changes require restart. `slack.status.mode` selects one edited progress
message (`message`, default), a native indicator (`agent_session`), or both
(`hybrid`). `slack.status.refresh_interval_sec` controls message refresh in positive
whole seconds, default 30. Existing questions keep their saved status mode.

`slack.response.mode` selects `raw` (default), `cli_compatible`, `summary`,
`normalized_summary`, or `report_text`. A separate link to the full response
precedes the answer when the backend supplies a browser URL. Start with `summary`
for readable rich-report summaries; `report_text` includes authored report prose,
static inline JSON tables and single-record KPIs.
`slack.response.markdown_max_split_depth` limits successive emergency Markdown
splits per branch (default `3`; `0` goes directly to the existing text fallback).
Ordinary retries retain their persisted content; confirmed format rejections can
replace a part with smaller Markdown or plain-text parts without resubmitting
the question. See [response presentation](docs/response-presentation.md).

## Documentation

| Reference | Purpose |
| --- | --- |
| [Access policy](docs/access-policy.md) | Channel/DM scopes, complete overrides and worked examples |
| [Direct messages](docs/direct-messages.md) | Slack app setup and independent DM authorization |
| [Individual sign-in](docs/user-auth.md) | Per-user Agently sessions, DM-only configuration and known Core dependency |
| [Request status](docs/request-status.md) | Progress modes, timing and failure behavior |
| [Response presentation](docs/response-presentation.md) | Answer modes and rich-content limitations |
| [Operations](docs/operations.md) | Storage initialization, diagnostics and uncertain-delivery resolution |
| [MySQL](docs/mysql.md) | Docker provisioning, MySQL configuration and Datly graph verification |
| [Multiple integrations](docs/integrations.md) | Self-contained configuration, assignment history and Agently/AG-UI backends |
| [Secrets](docs/secrets.md) | Local Scy resources, production AWS references and configuration migration |
| [Agently contract](docs/agently-contract.md) | Authentication, SDK operations and execution correlation |

## Development

Ordinary tests need no credentials or live services:

```sh
go test ./...
go test -race ./...
go vet ./...
SLACK_AI_GATEWAY_LIVE=0 AGENTLY_LIVE=0 go test -tags 'slack_live agently_live' ./internal/integration ./internal/agently
```

For an explicitly enabled Slack-only test, use the [integration test instructions](internal/integration/README.md).
Its channel and DM configurations are test fixtures with a fake backend, not
alternative runtime examples.

Live MySQL storage tests run only when explicitly configured. From `e2e/datly/`,
`endly -r=run` provisions a disposable MySQL server, regenerates the common Datly
components once, validates them against MySQL and SQLite, and runs both storage
suites. Ordinary SQLite use requires neither the Datly CLI nor Docker.
See the [Datly workflow](e2e/datly/README.md).

Default transcription/validation against the persistent local MySQL fixture
requires a one-time Endly credential setup. Follow the
[local MySQL instructions](e2e/mysql/README.md) before `endly -t=init`,
`endly -r=transcribe` or `endly -r=validate`. The isolated full E2E workflow
uses its own credentials. Gateway runtime configuration uses its own Scy
resources, independently of the Endly credential used for tooling.

Authoritative Datly contracts and their SQL assets live in [`dql/`](dql/README.md).
Transcription generates components and embedded SQL under `internal/datly/`;
application-owned sidecars and shared predicates remain alongside those
components. The storage adapter, transactional workflow and database
initialization stay in `internal/storage/`.

| Directory | Contents |
| --- | --- |
| `cmd/` | Executable entry point |
| `dql/` | Authoritative Datly contracts and adjacent source SQL assets |
| `internal/datly/` | Generated components, embedded SQL, authored sidecars and shared predicates |
| `internal/storage/` | Shared storage adapter and workflow, database initialization and storage tests |
| `internal/` | Configuration, adapters, gateway workers and remaining tests |
| `migrations/sqlite/` | Immutable baseline and ordered offline schema upgrades |
| `script/mysql/` | Explicit versioned MySQL schema |
| `e2e/` | Local MySQL provisioning and shared Datly generation/verification for both drivers |
| `examples/` | Runtime configuration and Slack app manifest |
| `docs/` | User, operator and integration references |

Local configurations, databases, build output, IDE files and `_LOCAL/` are ignored.
`_LOCAL/` is a personal archive and is not required to build or run the project.
