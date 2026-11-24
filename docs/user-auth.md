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

## User behavior and recovery

A permitted user without an available session receives a private sign-in link.
The prompt has not been submitted and no backend conversation is created. The
link first displays confirmation so a link preview cannot start or consume login.
After connecting, the user sends the question again. Login attempts expire after
ten minutes and are single-use.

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
If a running job still needs sign-in after its link expires or the browser flow
fails, the next scheduled authentication check issues one replacement link.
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

Prepare the expanded gateway schema before running the new binary; existing
prerelease definitions are not automatically upgraded. Use fresh disposable
databases for development or explicitly review and apply the required DDL through
your schema tooling. Never run the destructive E2E initializer against data you
intend to keep.

The current schema uses `session_value`. MySQL schema version 5 and SQLite
migration 004 only rename the earlier column; they do not convert or invalidate
session data.
MySQL schema version 6 and SQLite migration 005 add the optional
`slack_user_display_name` label. Existing sessions and account identifiers are
preserved, and old rows start with an empty label.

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
