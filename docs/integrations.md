# Multiple integrations

One gateway process owns one database and can run several independent integrations.
Each configuration entry describes its complete Slack-to-backend connection.
Agently and protocol-only AG-UI backends can run in the same process. SQLite and
MySQL use the same native Datly storage workflow.

See the [complete multi-integration example](../examples/gateway.multi.example.yaml).
Runtime connections use `storage` plus `integrations[]`, with optional root settings
such as `oob_login_mode` and `user_auth`. The former
single-integration syntax, its top-level connection/access fields and the earlier
four-dictionary prerelease format are rejected. A single bot still uses a list
with one complete entry; `default` remains a valid ordinary name, not an implicit
legacy integration.

## Configuration

Each item in `integrations` has:

- `name`: a stable logical identifier, unique within the configuration, with at
  most 128 bytes and no whitespace. Numeric database IDs are assigned internally.
- `display_name`: an optional presentation name, such as `Viant Steward` or
  `Support Assistant`. Omitted, empty or whitespace-only names select neutral
  wording. Surrounding whitespace is removed; the remaining name is plain text.
  The same name is used in textual progress, sign-in pages/invitations and response
  links. It does not select an agent, change the authenticated account, or rename
  the Slack app. Configure the latter separately in the Slack app manifest.
- `transport`: `socket`.
- `slack`: app/workspace, token resources and response/progress presentation.
- `access`: independent `channels` and `direct_messages` blocks, with explicit
  `enabled` and complete user policies. Channel routing belongs here, not under
  `slack`. Exact `channel_overrides` replace complete channel rules, including
  routing/privacy and users. See [access policy](access-policy.md).
- `backend`: `type`, execution connection, authentication and backend agent selector
  where needed. `type: agently` uses `base_url` and required `agent_id`.
  Shared `oob_session` requires `principal_id` and an account credential resource;
  individual `user_oauth` omits both, supports DMs only, and requires root
  `user_auth` settings. See [individual sign-in and its known Core dependency](user-auth.md).
  `type: agui` uses `endpoint`, a local `principal_id`, and explicit `auth.mode: bearer` with a
  Scy secret, or `auth.mode: none` on loopback. Generic AG-UI need not specify an
  Agently agent ID.

Several entries can repeat the same backend connection settings with different
agent selectors. There is no separate backend or agent dictionary to maintain.
List order never selects an agent or changes existing work. Credential values
are loaded through existing resources and never saved in the integration table.

The current Socket Mode runtime requires a distinct `app_id` for each active
entry. Shared-bot routing, menus and automatic selection among multiple agents
behind one Slack app are not implemented. Channel intake requires the bot mention;
DM intake does not. Both use a main message and thread replies for conversation
mapping.

An explicitly present empty list is meaningful:

```yaml
storage:
  driver: sqlite
  path: gateway.sqlite
integrations: []
```

It deactivates the recorded assignments, closes unfinished work locally, and
exits successfully without opening Slack/backend clients. It cannot notify old
Slack threads without a remaining authorized Slack transport. Omitting the list
is an error for runtime/connection validation; `integrations: null` is invalid.
Storage-only operator commands may omit integrations without deactivating them.

## Recorded assignments and restarts

The `integration` table stores non-secret snapshots with an automatically
assigned numeric `id`, logical `name`, `active`, Slack app/workspace, backend
connection, backend agent selector and identity mode. Shared assignments also
record their configured execution principal.

At startup the gateway validates the whole configuration, then reconciles it in
one storage transaction before intake or execution workers start:

- An unchanged, currently active assignment keeps its numeric ID.
- A changed agent, backend, identity mode, execution principal or Slack app/workspace
  creates a new assignment. The previous row becomes inactive.
- Removing a name deactivates its previous assignment.
- Returning to an inactive historical assignment creates a new row rather than
  reviving old conversations.
- Changing `display_name`, credential resources, channel/user policies, response presentation or
  status refresh settings alone does not create another assignment.
- Disabling channels, DM or both changes access only. It retains assignment
  identity and history; it is not equivalent to removing the integration.

`active` records configuration membership, not process or backend availability.
It is not an independent SQL administration switch. Several historical rows may
have the same logical name.

An ordinary restart keeps the existing recovery policy: started Agently runs can
be observed through their original identifiers without sending the prompt again.
Previously unsubmitted work is handled by the existing outage notice behavior;
it is not silently replayed. An ID saved before a backend call records a possible
submission, not proof that the backend received the request.

Replacing or removing an assignment closes its bindings and unfinished jobs.
Pending response parts stop; already delivered IDs and uncertain-delivery audit
facts remain. The gateway does not restart the old backend to finish them or
transfer their conversation to a different agent. Local closure does not cancel
external execution automatically.

Where an authorized current transport can still reach the same Slack app and
workspace, the existing outbound queue publishes a final notice and ends known
progress messages/native activity. One notice is recorded per unfinished physical
thread. Without such access, local closure is still final and diagnostics explain
why Slack publication was unavailable.

A new prompt in a closed old thread receives a local explanation to start a new
thread, without another backend conversation or query. A new top-level message
uses the current active assignment.

## Messages, deduplication and native status

Each accepted prompt creates one numeric `gateway_job.id`. Its `slack_event_id` is
unique across the gateway database, so Slack retry after a configuration change
cannot create a second job under a new assignment ID. Independent events must
have independent event IDs.

Bindings are unique by assignment, channel and `slack_thread_root_message_id`.
They own `backend_conversation_id`, execution identity, and generic AG-UI
messages/state. Replies reference their original job; their destination is read
through the job and recorded assignment. Slack message IDs remain opaque text,
even though the wire API calls them `ts` and `thread_ts`.

The stable `gateway_request_id` correlates the backend run with its prompt.
`backend_submission_started_at` is written before the external call and replaces
the old duplicated `turn_id` marker. `NULL` means no submission attempt began;
a populated timestamp means an attempt may already have reached the backend.
Backend replies still have to match the original request identity.

Native Slack status belongs to the physical app/workspace/channel/thread across
assignment changes. Its original assignment is an anchor; source/latest jobs may
belong to another assignment of that same physical Slack thread. Closed work does
not keep the agent working indefinitely. Message progress, notices and native
status retain the existing access policy, pacing and retry rules.

## Runtime and diagnostics

```sh
go run ./cmd/slack-ai-gateway validate-config --config /absolute/path/gateway.yaml
go run ./cmd/slack-ai-gateway run --config /absolute/path/gateway.yaml
go run ./cmd/slack-ai-gateway status --config /absolute/path/gateway.yaml
go run ./cmd/slack-ai-gateway status --config /absolute/path/gateway.yaml --integration steward
go run ./cmd/slack-ai-gateway check-agently --config /absolute/path/gateway.yaml --integration steward
```

`validate-config` resolves and checks configuration offline, without storage,
credential loading or network calls. It reports each integration's effective
access and presentation settings. `--integration NAME` selects a logical name;
`--channel-id` reports the effective general/override/disabled rule for that
candidate, even outside a general selected-channel list. `check-agently` checks the
selected configured Agently entry, or all configured Agently entries when omitted.
For `user_oauth`, it reports that individual browser sign-in is required without
establishing a user session. It does not submit a prompt.

`status --integration NAME` includes recorded history for that name, including
inactive assignments. Diagnostics distinguish logical name, numeric assignment ID
and activity. `resolve-delivery` also accepts the logical name, remains offline,
and retains its explicit delivery confirmation and duplicate-risk requirements.
An old uncertain delivery can be confirmed for audit; retrying an ordinary response
must not reactivate an inactive conversation. Stop the runtime before operator
commands.

Each active entry has its own access policy and lifecycle. Shared `oob_session`
entries have integration-wide backend readiness; `user_oauth` resolves sessions
per Slack user without an integration-wide backend readiness state. An individual
user's missing session does not block other users. Each integration retries
temporary Slack startup and directory failures independently. Rejected Slack
credentials can stop that integration while others continue. A common storage
failure stops the process. See [Slack connection and access checks](operations.md#slack-connection-and-access-checks).

Work scheduling is shared by the process. Four admission-step slots and four
separate outbound-step slots serve the configured integrations in rotation.
Admission slots cover claiming and preparing a request; backend query/stream
observers have independent lifetimes, so four slots do not limit the gateway to
four ongoing conversations. Each integration retains its scoped atomic claims
and serialized outbound worker.

Committed changes and backend readiness transitions wake scheduling. Persisted
poll, retry and status-refresh deadlines determine later wakeups; a shared
five-second reconciliation also checks for missed changes. Idle integrations do
not run their own database-polling loops. The database remains authoritative
after restart, and notification hints never authorize a query or Slack write.

## Generic AG-UI

Generic AG-UI uses the native SDK run transport and protocol state projection.
The gateway retains messages/state for subsequent turns, publishes completed
root-run output, and keeps child output/tool data separate from Slack text.
The endpoint owns agent selection. Base AG-UI has no standard `agent_id` wire
field; this adapter does not forward that optional configuration metadata as a
producer-specific selection extension.

The pinned SDK supports the `/v1/ag-ui/run` execution path. Other paths require
native configurable-endpoint support; the gateway does not rewrite URLs.

A disconnect after submission may leave the backend's outcome unknown. Base AG-UI
has no Agently-equivalent durable attachment or canonical turn lookup. Existing
review behavior remains for an unchanged active integration; the prompt is not
repeated. Deactivation closes that local work according to the rules above.
Frontend tool execution, approval UI and cancellation remain separate capabilities.
