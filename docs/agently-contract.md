# Agently API and authentication contract

This document describes an integration with `backend.type: agently`. Its native
conversation, BFF/OOB authentication, transcript and durable attachment APIs are
Agently-specific. A protocol-only `backend.type: agui` has a separate bearer or
loopback-only unauthenticated contract; see [generic AG-UI](integrations.md#generic-ag-ui).

The gateway uses the Go client in `github.com/viant/agently-core/sdk` for native
AG-UI execution and attachment, and `sdk/slack` for completed-answer presentation.
The selected SDK version is declared in [go.mod](../go.mod). It does not invoke
the Agently CLI or change browser/CLI rendering.

## Configuration scope

Current settings belong to an `integrations[]` entry: `backend.base_url`,
`backend.agent_id` and `backend.auth`. Shared `oob_session` also requires
`backend.principal_id`; individual `user_oauth` omits it and uses each DM author's
verified Agently identity. Individual sign-in supports DMs only; see
[its configuration and known Core dependency](user-auth.md). Each integration has
independent `access.channels` and `access.direct_messages` policies. Only complete
`integrations[]` entries are supported; former top-level `agently` settings are
rejected. See
[multiple integrations](integrations.md) and [access policy](access-policy.md).

## Operations and identities

| Operation | Request | Expected response |
| --- | --- | --- |
| Discover OAuth configuration | `GET /v1/api/auth/oauth/config` | `configURL`, base `scopes`, `cliScopes`, `webUIScopes`, `mobileUIScopes` |
| Establish BFF session | `POST /v1/api/auth/session` | Session cookie; token bundle in request, no username override |
| Verify effective identity | `GET /v1/api/auth/me` | Expected execution `subject`, `provider: session` |
| Verify agent listing | `GET /v1/workspace/metadata` | Configured agent in `agentInfos[].id` |
| Create conversation | `POST /v1/conversations`, JSON `agentId` | Nonempty conversation ID |
| Verify ownership and wire mapping | `GET /v1/conversations/{id}?includeTranscript=false` | Matching `id`, `createdByUserId`, `agentId`; optional `aguiThreadId` |
| Upload an original Slack file | `POST /v1/files`, native SDK multipart | Confirmed file `id` and `uri`; optional canonical name, MIME and size |
| Submit chat once | `POST /v1/ag-ui/run`, `Accept: text/event-stream` | Root `RUN_STARTED` with matching thread/run, protocol `1.0`, native turn identity |
| Observe an admitted run | Same endpoint, `operation: run.attach`, empty `messages` | Replay of the exact run without a new prompt |
| Read the canonical turn | `GET /v1/conversations/{id}/transcript` | Matching conversation and exactly one matching native turn |

The native conversation ID identifies metadata and transcript resources. The wire
`threadId` comes from authenticated `aguiThreadId`, falling back to the conversation
ID only when that field is absent/null; an explicitly empty mapping is rejected.
The durable `gateway_request_id` is the wire `runId`, the new wire user message
ID (`messages[0].id`) and extension `requestId`. Native persisted message and turn
IDs are separate identities. Core's native turn ID comes from root
`RUN_STARTED.metadata.agently` with `identityVersion: "1"`; it need not equal those
request IDs. The store records `backend_submission_started_at` before submission;
it does not retain a second copy of the gateway request ID as `turn_id`.

Chat sends only the new user message, an `agently` version-1 extension with
operation `chat`, and payload `agentId`, `useServerState: true`, plus native
`attachments` when files have been uploaded and their receipts persisted.
Upload uses the original native conversation ID, while chat keeps its existing
wire thread/run identities. Files never change the durable request ID.
Core owns history.
No user, owner, client-state, tools or parent-run override is supplied. See
[file preparation, restart and failure behavior](attachments.md).

The SDK owns SSE parsing and observes the root run. Child-run completion does not
finish the observer. After root completion, the adapter immediately reads the exact
canonical turn. A completed canonical turn found during replay can finish earlier.
The latest turn, matching prompt text and `startedByMessageId` are not substitutes
for native turn identity. Stream narration and deltas are never Slack final text.

Only canonical `completed` permits final text: `assistant.final.content`, or, when
that final object is absent, the last matching execution page marked `finalResponse`.
The SDK also selects that turn's public standalone assistant messages by ownership
and ID, excluding execution narration, internal messages and tool results. Each
public message is projected independently through `sdk/slack`, then combined and
chunked for Slack delivery; one backend message does not imply one Slack post. See
[presentation](response-presentation.md).

Agently's canonical transcript projection maps stored success states such as
`succeeded` to `completed`; the gateway requires that canonical status.
Previously produced text or a visible report is not proof of that
terminal state: an execution can produce content and subsequently fail.
Failure/cancellation produces controlled text. Waiting for unsupported
interaction, inconsistent IDs or invalid responses closes local handling of the
Slack thread. No structured approval is automatically accepted.

## Durable observation

The binding and query-start marker are persisted before submission. After an
uncertain query or restart, the adapter verifies ownership, attaches the original
run and reads its native turn. It never resends the prompt or replaces the run.
Correlation IDs are not a backend idempotency guarantee. An uncertain conversation
creation closes local handling because no safe lookup/retry contract is available.
The original prompt is never automatically repeated.

If the native client proves that a creation POST was never dispatched, the
gateway atomically releases its local `creating` reservation and finishes that
question as `not_submitted`. Existing sign-in or backend recovery handles the
access failure. After access is restored, the user can send the question again
in the same Slack thread. An HTTP error from an actual creation POST, a timeout
after dispatch, or an interrupted process without a committed disposition still
uses the conservative unknown-creation policy.

The same distinction applies to a fresh query in a known conversation. The
adapter performs read-only preflight checks after the durable query-start marker.
If that invocation proves its chat POST never entered the underlying transport,
the gateway atomically clears the provisional marker, finishes only that question
as `not_submitted`, and preserves the ready conversation and its history. The
user can send another question in the same Slack thread after access returns.
The cleanup is fenced by the current job claim, request and binding identities;
an actual backend execution observation or a newer claim prevents it. Once the
POST enters the underlying transport, even a connection error or HTTP rejection
retains the existing reconciliation policy. An attachment uses the same AG-UI
POST endpoint but can never supply this fresh-query evidence. A restart before
cleanup commits also retains the conservative policy; missing runs alone cannot
prove non-submission.

The local `gateway_job` row combines execution and progress facts. Its numeric `id`
links outgoing Slack messages, while `gateway_request_id` remains the separate
128-bit random value encoded as 32 hexadecimal characters. It is not a formatted
UUID, and the database additionally enforces uniqueness. Renaming storage columns
does not rename AG-UI's `runId`, `threadId` or the Agently extension fields.

Opt-in retention can clear redundant local bodies while preserving continuation.
Agently retains history on the server through `useServerState: true`; the
protocol-only AG-UI adapter sends its saved `backend_protocol_messages` and
`backend_protocol_state` on the next run.
Those opaque protocol values must remain while preserving continuation, even if
redundant prompt, result and outgoing-message bodies are cleared. Full local
context removal clears those snapshots and the old request/delivery graph, but
retains a permanent closed-thread marker. A later prompt receives a local notice
to start a new Slack thread instead of creating a backend conversation with lost
history. Retention does not call backend APIs or delete backend conversations or
reusable user sessions. See [the storage schema](schema.md#retention).

Ordinary API operations have a 120-second timeout. Each execution attachment has
up to 120 seconds for its first current confirmation; a confirmed queued/running
stream then retains runtime lifetime, including quiet tools. Attachment retries
wait 2, 4, 8, then 15 seconds. These are implementation defaults, not YAML options.
Four admission workers are shared process-wide; execution observers run outside
them, and questions within one thread remain ordered.

The first unconfirmed observation saves a 20-minute uncertainty deadline that
survives restart. Current confirmation clears it. After expiry a final current
verification has up to 120 seconds, including readiness/cooldown waits, before
local handling closes. Historical needs_review and interrupted uncertain creation
are repaired during startup; submitted age alone does not close an execution.

A timeout, disconnect or missing attachment is not proof that a prompt was rejected.
Transient uncertainty schedules further observation, never a replacement chat.
Expiry stops observation without canceling the backend. Jobs without sufficient
correlation facts are not automatically replayed. Local closure ends outstanding
queued questions as not submitted and records one collective Slack notice.
Late responses cannot reopen the old thread. Subsequent permitted messages in
that thread receive a local reply requesting a new Slack thread, without a new
backend conversation or processing indicator. A new Slack root can start a fresh
conversation; it does not automatically replay or inherit queued prompts.

## Authentication

An Agently integration explicitly selects `backend.auth.mode: oob_session` for
a shared execution account or `user_oauth` for individual DM sign-in. Individual
sign-in uses native OAuth/BFF sessions; see [individual sign-in](user-auth.md)
for configuration, session attachment, and the unresolved Core OAuth state
dependency. It never falls back to the shared account.

The remainder of this section describes `oob_session`. Login discovers
the trusted server's OAuth configuration, loads the configured Scy basic credential
resource, performs OOB login with PKCE/state, validates the exact callback and
creates an Agently BFF session. The callback `https://localhost/callback.html`
is parsed, never followed;
there is no browser or local listener. The IdP must support this OOB form flow.

Scopes are normalized base `scopes` plus the first nonempty normalized group in
order `cliScopes`, `webUIScopes`, `mobileUIScopes`, deduplicated in order; an empty
result defaults to `openid`. Discovered scopes replace those in the referenced
OAuth configuration. This requests scopes, not role assignment or an IdP bypass.

`integrations[].backend.auth.secret` supplies a native Scy resource with `URL`
and `Key` fields. Basic credentials use an absolute local file, a local `file://`
URL or an AWS Secrets Manager resource. Arbitrary HTTP/inline OOB credential locations are
rejected. The binary registers the AWS storage provider and Blowfish support;
examples explicitly select `blowfish://default`. See [secret setup](secrets.md)
for local creation, production access and rotation. The backend's OAuth
`configURL` remains trusted discovery configuration and uses its existing
Scy-compatible OAuth formats; it is not overridden by the gateway YAML.

A private in-memory cookie jar holds the BFF session. The `/me` subject must match
`principal_id` exactly, with provider `session`. Before create, the session is
verified. Before each file upload, query or reattachment, the conversation owner and agent
are also verified; canonical transcript reads then belong to that verified
observation. Ownership lookup is not repeated before every transcript GET.
Cookie-authenticated mutations send the destination's scheme and authority as
`Origin`, excluding its base path. HTTPS is required outside loopback; redirects
are disabled and normal TLS verification remains enabled.

Each Agently integration has a connection manager that shares authentication
across its workers and publishes `starting`, `ready`, `recovering` or `blocked`.
Slack connectivity and outbound delivery continue independently. Readiness requires
the expected `/me` subject and session provider, protected workspace metadata and
the configured agent. Healthy sessions are probed every 30 seconds. A successful `/me` alone
does not establish protected API access or downstream tool permissions.

Recovery first verifies the existing cookie session, allowing Agently's native
token refresh to run. A protected `401` retains the native refresh cooldown of
at least 30 seconds; it does not immediately repeat OOB login. A new OOB flow is
also permitted when the same protected `401` persists after that cooldown and
one more verification, even if `/me` still recognizes the identity. Successful
verification reuses the session. A missing session can trigger OOB directly;
other verification failures retain their existing classification. Authentication
is serialized, and stale worker clients cannot invalidate a newer verified
generation. A query-specific `403` remains a local access/closure condition.

Network failures, timeouts, `408`, `429` and server errors retry verification or
authentication with exponential intervals around 1, 2, 4, 8, 16 and 30 seconds,
with jitter and any longer `Retry-After` respected. Remote login, token/session
exchange and readiness refusals, including HTTP `401`/`403`, rejected passwords,
missing remote agents and invalid remote OAuth configuration, retry 60–75 seconds
after each failed attempt finishes. The first token-exchange `401` in an outage
uses the existing shorter 3–7-second delay. Longer `Retry-After` values take precedence.
Each attempt is bounded by 90 seconds; its duration is additional to the retry
interval. Correcting the remote cause can restore readiness without restarting.
The existing manager publishes readiness to the existing scheduler; no new work
queue, shared login session or cross-integration login mutex is introduced.

Invalid local gateway configuration or credential-reference definitions, confirmed
principal/provider/ownership/conversation-agent mismatches, and endpoint,
redirect/state/PKCE security violations remain hard failures. They enter `blocked`
or retain their existing local startup rejection; correct the cause and restart.
A remote HTTP `403` alone is not evidence of a confirmed identity mismatch.
Remote refusal retries retain every verification; they do not bypass access
checks or automatically change OAuth AuthStyle. The underlying provider cause of
an observed token-exchange `401` still requires evidence.

Offline `validate-config` checks the declared authentication mode and topology;
it does not load credentials or verify the referenced location. Backend login
validates the supported file/AWS resource definition before I/O. A missing,
malformed or unsupported reference blocks only that integration's backend until
configuration is corrected and the process restarted. Resource read, decode and
credential-content failures instead use the existing bounded login attempts and
backoff indefinitely, until recovery or shutdown. Correcting the referenced
secret can restore access without restart. Authorized Slack transport remains
available to deliver notices. Each new OOB login reads the resource again.
Slack token and MySQL credential rotation require restart; no account switching
or general configuration hot reload is provided.

Recovery never repeats conversation creation or a chat POST. Unsubmitted questions
finish locally with a durable Slack notice and never run after recovery. Started
requests attach/read using the original correlation and persisted uncertainty deadline;
uncertain creation closes local handling. These behaviors are implemented only
in the gateway; Core session, refresh and SDK contracts are unchanged.

`check-agently` remains a bounded, one-shot identity and protected agent-listing
diagnostic. `--integration NAME` selects an Agently integration; when omitted,
all configured Agently integrations are checked. The diagnostic can use named
backend entries without Slack or storage settings; it still requires the
`integrations[]` syntax. It can create server
authentication state but no conversation; it does not start the recovery loop or
contact Slack.

Login is bounded by 90 seconds overall and 30 seconds per HTTP request. JSON
support/transcript responses are limited to 8 MiB; oversized conversations require
local closure rather than silent truncation. Errors omit raw URLs, bodies and credentials.
There is no transcript pagination, backend cancellation or Slack interaction UI.
See [operations](operations.md) for persisted closure facts and delivery recovery.

### Current observation and quiet executions

Root `agently.turn` activity snapshots confirm queued/running state through the
existing native SDK stream. A missing canonical turn immediately after
`RUN_STARTED` is an initial visibility race, not an observation failure. Each
attachment has up to 120 seconds for its first current confirmation. Once
confirmed, a quiet healthy stream may remain attached for longer than 20 minutes.
Subagent frames cannot settle the root execution.

Reattachment starts with a current canonical read. Replayed state-change hints
require canonical confirmation before they replace durable observations. Repeated
identical activity states and text fragments do not cause additional observation
writes or per-fragment canonical requests. A conflicting hint/canonical state
returns the current canonical state to the existing reattachment scheduler.
Terminal results and response text are always read canonically.

The first actual loss of confirmation sets a durable uncertainty timestamp; only
a current correlated state clears it. At 20 minutes of continuous uncertainty,
a final attempt has up to 120 seconds, including backend readiness/cooldown waits,
before local Slack handling closes. Neither closing the local thread nor
detaching the SDK stream cancels backend execution or repeats its prompt.
