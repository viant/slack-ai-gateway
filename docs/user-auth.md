# Individual Agently sign-in

`backend.auth.mode: user_oauth` lets permitted Slack users connect their own
Agently account. The first version supports one-to-one direct messages only.
Existing `oob_session` integrations continue using their configured execution
account. Authentication is selected per integration; individual sign-in never
falls back to that shared account.

## Configuration

Start with [the individual sign-in example](../examples/gateway.user-oauth.example.yaml).
The root `user_auth` block configures one HTTP listener shared by these
integrations. Keep it absent when only using existing authentication modes.

```yaml
user_auth:
  listen: "127.0.0.1:9188"
  public_url: "https://gateway.example.test"
```

`public_url` is the browser-visible origin, without a path, query, credentials or
fragment. HTTPS is required outside loopback. A reverse proxy may terminate HTTPS
and forward to the private listener. The gateway uses the configured public URL
for redirects and origin checks; request Host/forwarded headers cannot select
the destination. Socket Mode still receives Slack events; this listener only
handles browser sign-in.

For each individual integration, select `backend.auth.mode: user_oauth`, omit
`backend.principal_id` and `backend.auth.secret`, disable channels, and configure
the independent DM user policy. Existing Slack tokens and `users:read` remain
necessary. Use different Slack app IDs for independently active integrations.

Set the integration's optional `display_name` to personalize invitations and
browser pages, for example `Sign in to Viant Steward` and `Connected to Viant
Steward as alice.` With no name they say `Sign in` and `Connected as alice.`
The actual account name still comes from Agently; this setting does not change
the integration identifier, callback URL, saved session or permissions.

Agently owns the IdP client registration, client secret, scopes, token exchange
and refresh. There is no second IdP client configuration in the gateway.

## Session persistence

The gateway stores the exact opaque Agently session ID in
`backend_user_session.session_value`, without encryption, prefixes or additional
encoding. No separate application session key is required. It does not persist
IdP passwords, access tokens or refresh tokens; Agently owns its token storage
and refresh behavior.

Session IDs are credentials. Protect the gateway database and its backups with
the existing database and filesystem access controls. The gateway keeps these
values out of logs and operator diagnostics. Slack, MySQL and shared-account
credential resources continue using the existing [secret configuration](secrets.md).

`backend_user_session.slack_user_display_name` stores the Slack profile name
observed at successful sign-in. The gateway uses the existing cached Slack
directory, preferring `profile.display_name`, then `profile.real_name`, then
`real_name`. Missing profile names or an unavailable profile lookup leave an
empty label and do not prevent sign-in. The label is informational; Slack IDs
and backend subjects remain the authority for access decisions.

## Account commands in direct messages

Send one command as a separate message:

| Command | Behavior |
|---|---|
| `!account login` | Keeps a verified session and reports its account. Otherwise, creates a new sign-in link and replaces unfinished attempts. Temporary verification failures preserve the saved credential. |
| `!account logout` | Signs out of this gateway integration and invalidates its pending sign-in links. Works without Agently being available. |
| `!account status` | Reports the verified account, an outstanding sign-in step with its remaining validity, or that sign-in is needed. Temporary verification failures are reported separately. |

Commands work in any permitted one-to-one DM thread, including a thread started
under another account. Their results do not continue that backend conversation.
Invalid `!account` syntax and commands with attachments return usage instructions;
they are never sent as prompts. Shared-account integrations explain that these
individual commands are unavailable. No Slack manifest, scopes or configuration
changes are needed.

Every distinct ordinary question that needs sign-in and has not been submitted
to Agently creates a fresh ten-minute invitation, including after deliberate
logout. A new invitation replaces all earlier unfinished attempts for that
Slack user in the integration, across threads, even when an earlier attempt has
already reached the IdP. An open browser form does not disappear, but its old
callback is rejected. After signing in, resend the question; it is never replayed
automatically.

If a browser flow or sign-in message is lost, send another question or
`!account login`. A repeated delivery of the same Slack event or replay of an
already completed job does not create another invitation. A question already
waiting in the queue before logout follows the same rule if it has not yet been
submitted. Existing work scheduling is unchanged.

Login while already signed in reports the current account without replacing its
session. To deliberately sign in again, use `!account logout`, then
`!account login`. A timeout or temporary Agently failure during verification does
not sign you out. If the account changes while an explicit login command is
being prepared, the command asks you to retry rather than silently replacing
the newer state.

Status distinguishes a link waiting to be opened from a browser sign-in already
in progress. Remaining validity is shown as `MM:SS` at the time of the command;
it is not a live countdown. Each invitation expires ten minutes after creation;
status and link previews do not extend it. A new question requiring sign-in
replaces the attempt and starts a new ten-minute deadline even before the earlier
link expires. Expiry alone does not create an invitation or notification.

Only the most recently generated and committed link works. Link delivery follows
normal thread ordering; messages in different threads can arrive in a different
order. The valid link is not necessarily attached to the newest Slack message
or the most recently delivered reply.

Logout clears only the gateway's saved session. It does not sign out of Agently
or the browser's IdP session, and the IdP may reuse the previous account at the
next login. It does not cancel accepted questions or running work. Previously
accepted work retains its existing execution and reconciliation rules and may
resume after sign-in; it is never blindly submitted again.

Background observation of submitted work never replaces a valid invitation.
After deliberate logout it neither creates nor renews invitations. Existing
recovery from authentication loss without deliberate logout retains its normal
invitation deduplication, renewal and uncertainty budget.

While signed out, a submitted job emits at most one notice per continuous
authentication interruption, even if checks alternate between authentication
being unavailable and being required. Successful authorization clears the stale
authentication status in the existing progress message, while retaining the
continuous uncertainty deadline and interruption-notice deduplication until a
current backend observation confirms the execution. A later interruption may
notify again after that confirmation.
An interruption already in progress before logout remains the same episode.
The notice describes a past pause and conditionally asks for sign-in, so its
wording remains valid if it arrives after login completes. Already queued or
in-flight notices remain history, and older Slack messages are not rewritten.
Only superseded pending authentication notices may be retired when a question is
proven not to have been submitted and receives its terminal disposition.

If a successful sign-in commits while an ordinary question is preparing its
invitation, the saved session wins: no new invitation is issued. An unsubmitted
question receives a terminal sign-in-completed notice asking for the question
again; submitted work resumes observation of its existing request. A temporary
authentication-service outage retains the usual unavailable-session behavior.

Account verification has a three-second aggregate budget. Browser begin and
callback have ten- and thirty-second budgets respectively; final persistence
uses a separate three-second budget. Unavailable authentication services produce
an actionable reply. Persistent database failures retain the existing runtime
fail-stop behavior.

## User behavior and recovery

A permitted user without an available session receives a private sign-in link.
The prompt has not been submitted and no backend conversation is created. The
link first displays confirmation so a link preview cannot start or consume login.
After connecting, the user sends the question again. Login attempts expire after
ten minutes and are single-use.

If access is lost while preparing the first backend conversation and the native
client proves that its creation POST was not dispatched, the gateway atomically
releases the local creation reservation and finishes the question as
`not_submitted`. Existing sign-in or availability handling applies. After access
is restored, send the question again in the same Slack thread; the original
question is never submitted automatically. A dispatched POST with an unknown
outcome retains the conservative conversation-closure policy.

This also applies to the chat POST for a new question in an existing conversation.
If its read-only preflight or credential-generation check fails before the chat
POST enters the transport, the gateway atomically finishes that question as
`not_submitted`, using the current claim and binding to fence the cleanup. The
existing backend conversation stays available for later questions from its
original owner. A successful conversation creation followed by an unsent chat
also preserves that known conversation. Sign in or wait for access to recover,
then send the question again; it is never automatically replayed. An attachment,
a missing run, or a restart without committed cleanup cannot establish that a
previous prompt was unsent.

Ordinary outage notices describe the failed attempt in the past tense. Current
authentication and execution status appears in the editable progress message.
Restoring access changes progress back to checking the existing request without
extending its uncertainty deadline or repeatedly posting the same interruption
notice.

Sign-in links are private, single-use account-link invitations for the original
Slack recipient. Do not forward them. The confirmation page identifies the
Slack user and integration being connected; browser binding does not independently
authenticate the visitor to Slack. No matching by display name or email grants
authority.

If a user signs in with a different backend account and sends another question
in an existing thread, the gateway rejects that new question and posts a private
account-mismatch notice naming the original and current subjects. It uses the
existing `conversation_binding.backend_principal_id` and linked-session subject,
which are the login names for the configured IdP; it does not infer a login from
a display name or email. Other providers may use opaque subjects.

For example, a thread owned by `alice-login` cannot be continued by `bob-login`.
The user can start a new Slack thread under `bob-login`, or sign in as
`alice-login` and send another question in the original thread. Rejected
questions are not replayed automatically. The rejection and its plain-text
`authentication_notice` are recorded atomically without creating a login
attempt or closing the binding. Normal Slack delivery ordering and cooldowns
still apply; an earlier failed or uncertain answer does not block this account
notice. Generic access denials do not disclose account identities.

When authentication is lost after submission, the job remains associated with
its original owner. The gateway requests sign-in and, after the same identity
returns, reads the existing execution. It never resubmits the prompt. A different
account cannot take over that conversation. The existing continuous uncertainty
budget still applies; healthy long-running work has no total-duration timeout.
Unless the user deliberately signed out, if a running job still needs sign-in
after its link expires or the browser flow fails, the next scheduled
authentication check issues one replacement link.
This does not restart the execution or extend the uncertainty deadline. A prompt
that was never submitted remains finished; send it again after signing in.

Only the affected user's work is delayed. Other users and shared-account
integrations continue independently. There is no periodic readiness probe for
every connected account. Agently owns authorization decisions and downstream
token selection; successful sign-in alone is not proof that every tool uses
personal credentials.

On restart, the gateway passes the saved opaque ID to native Agently session
attachment, then verifies the expected subject and protected agent
access. Missing/expired sessions require sign-in. Temporary native availability
errors retain the account link. No custom persistent cookie jar or gateway token
refresher is used.

Changing an integration's identity mode creates a new recorded assignment and
closes superseded work through the normal reconciliation path. Prompt/result
content retention is separate from account-link and credential lifetime.
Login attempts reference their originating job; future whole-conversation
deletion must remove those attempts before deleting jobs. Expiry validation is
implemented, while scheduled historical-data deletion remains outside this change.

## Prepare the real integration

Prepare the matching gateway schema before running the binary. Use fresh
disposable databases for development or explicitly apply the required DDL
through your schema tooling. Never run the destructive E2E initializer against
data you intend to keep.

The MySQL version-1 baseline already includes `session_value`,
`gateway_job_kind`, the optional `slack_user_display_name` label, and the
session/revision/ID index for per-user login-attempt lookup. Reapplication to the
canonical baseline preserves sessions, account identifiers and existing rows;
it does not complete missing schema fields in an already-versioned database.

SQLite retains its separate history: migration 004 renames the session column
without converting or invalidating values, migration 005 adds the optional
Slack label, and migration 006 adds job classification and the login-attempt
index. Historical prompts default to `prompt`; their text is not parsed again
as commands.

Register the exact gateway callback in both Agently's allowed OAuth redirects
and the existing IdP client registration. Browser clients need access to the
public URL; the gateway needs access to Agently, and Agently needs access to the
IdP. Client credentials remain with Agently.

For the example integration and public origin, the exact callback is
`https://gateway.example.test/auth/agently/steward-personal/callback`.
Add it to Agently's configured OAuth client `redirectURIs` and the IdP's allowed
redirects. Use the same literal URL on both sides.

Validate without opening storage or loading secrets:

```sh
./bin/slack-ai-gateway validate-config --config /absolute/path/gateway.local.yaml
```

When the environment is prepared, run one gateway process for its database:

```sh
./bin/slack-ai-gateway run --config /absolute/path/gateway.local.yaml
```

The implementation's automated tests use synthetic identities and local HTTP
fixtures. Before actual use, manually verify:

1. Two permitted Slack users sign in and obtain their own Agently identity and
   tool permissions; a denied user cannot begin sign-in through the bot.
2. An unsigned-in prompt is not submitted; after connecting, sending it again
   creates one conversation and one execution.
3. Gateway restart restores a valid session and an existing thread.
4. IdP expiration/revocation and temporary unavailability affect only that user.
5. Signing in again during an existing execution resumes observation without a
   second prompt; signing in as another account does not take over the thread.
6. Concurrent web and Slack sessions for the same person preserve Core's native
   token refresh and revocation behavior.
7. Both authentication modes and all three progress presentation modes work.

Keep real credentials, account identifiers, captures and integration logs out of
public commits.

## Separate Agently Core dependency

The previously identified Agently Core OAuth-state issue is independent of
gateway session storage. Verify that the issue is resolved in the deployed Core
version before production use; removing gateway session encryption does not
resolve that dependency.
