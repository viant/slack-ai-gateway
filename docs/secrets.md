# Secret configuration

The gateway reads configured Scy resources rather than Slack tokens, OOB
references or MySQL DSNs from environment variables. Keep the runtime YAML
outside version control: resource names and database locations may themselves
be sensitive. `validate-config` checks the configuration offline; resource
contents are loaded only by commands that need them.

The account credential steps below apply to shared `oob_session` authentication.
Individual `user_oauth` omits that account secret and needs no separate session
key. Its saved Agently session IDs are sensitive database values; see
[individual sign-in](user-auth.md#session-persistence).

## Prepare local resources

Install the Scy CLI used by your environment. Check for existing resources
before creating anything; reuse a compatible credential instead of overwriting
another application's file.

```sh
install -d -m 700 "$HOME/.secret/slack-ai-gateway"
umask 077
```

The following commands prompt interactively. Enter the Slack token twice;
the `basic` target asks for a username and password. Do not put real values in
command arguments, shell history or temporary plaintext files. Run each
creation command only when its destination does not already exist.

```sh
scy secure --target raw --key blowfish://default \
  --dest "file://$HOME/.secret/slack-ai-gateway/slack-app-token.enc"
scy secure --target raw --key blowfish://default \
  --dest "file://$HOME/.secret/slack-ai-gateway/slack-bot-token.enc"
scy secure --target basic --key blowfish://default \
  --dest "file://$HOME/.secret/slack-ai-gateway/mysql.json"
scy secure --target basic --key blowfish://default \
  --dest "file://$HOME/.secret/slack-ai-gateway/agently-service.json"
```

Use the execution account for `agently-service.json`; its authenticated subject
must match `integrations[].backend.principal_id`. An existing compatible OOB credential file can
be referenced directly. Create `mysql.json` only when using MySQL, with the actual
credentials of that database. The standard local E2E fixture uses `root`/`dev`;
an existing volume retains its original password.

The raw token files contain encrypted text. A `basic` JSON resource contains
`Username` and `EncryptedPassword`; the username remains readable in that private
file. Scy decrypts the password when loading the resource.

Set created files to `0600`, and the private runtime YAML to `0600`. Use the
actual filenames when reusing resources:

```sh
chmod 600 "$HOME/.secret/slack-ai-gateway/"*.enc \
  "$HOME/.secret/slack-ai-gateway/"*.json
chmod 600 "$HOME/.slack-ai-gateway/config/gateway.local.yaml"
```

Replace the example locations in the YAML with absolute paths. The resource
keys are the native, case-sensitive Scy names `URL` and `Key`:

```yaml
storage:
  driver: mysql
  dsn: '${Username}:${Password}@tcp(127.0.0.1:3309)/slack_ai_gateway?parseTime=true&loc=UTC'
  secret:
    URL: file:///absolute/path/mysql.json
    Key: blowfish://default
integrations:
  - name: steward
    slack:
      app_token_secret:
        URL: file:///absolute/path/slack-app-token.enc
        Key: blowfish://default
      bot_token_secret:
        URL: file:///absolute/path/slack-bot-token.enc
        Key: blowfish://default
    backend:
      auth:
        mode: oob_session
        secret:
          URL: file:///absolute/path/agently-service.json
          Key: blowfish://default
```

This is a fragment: replace these fields inside the existing named integration,
retaining its transport, IDs, backend/agent settings and access policy from
the [runtime example](../examples/gateway.example.yaml). Do not create duplicate
`slack`, `backend` or `integrations` keys. With SQLite, keep its
`storage.driver` and `storage.path`; no MySQL resource is needed. A complete MySQL
DSN without `storage.secret` is also supported for local development. Datly owns
the native `${Username}`/`${Password}` substitution; these are not environment
variables or general YAML interpolation.

## Production resources

The same fields can reference AWS Secrets Manager:

```yaml
storage:
  driver: mysql
  dsn: '${Username}:${Password}@tcp(mysql.internal:3306)/gateway_database?parseTime=true&loc=UTC&tls=true'
  secret:
    URL: aws://secretmanager/us-east-1/secret/production/example-gateway/mysql
    Key: blowfish://default
```

Use corresponding resources for the Slack tokens and OOB account. Publish through
a Scy CLI with its AWS provider linked, or through the native Scy/AFS writer used
by deployment automation. For example, this command prompts for a raw token and
creates or replaces the selected secret; run it only for an intended provisioning
or rotation operation:

```sh
scy secure --target raw --key blowfish://default \
  --dest aws://secretmanager/us-east-1/secret/production/example-gateway/app-token.enc
```

Use `--target basic` for MySQL and OOB credentials. The publishing identity needs
the relevant create/update permissions; the running gateway only needs read
access. The `tls=true` example assumes MySQL presents a certificate trusted by the
gateway.

The pinned AFS provider publishes ASCII payloads as `SecretString`. For other
payloads, including usual raw token ciphertext, it places base64 text in the
`SecretBinary` payload, in addition to the AWS SDK's transport encoding, and
removes that layer when reading. Native
Scy/AFS publication preserves this representation. A standard AWS binary upload
of the raw local `.enc` bytes does not provide that envelope and cannot be read
by this provider. Deployment tooling must use native publication or preserve its
representation; no gateway-specific decoding fallback is provided.

Provide the private YAML through deployment automation and grant the deployed
service identity access only to the required secrets and any applicable AWS KMS
keys. A role assigned to the workload avoids distributing static cloud keys
through application configuration. The standard AWS credential chain remains
owned by the AWS SDK; no gateway-specific AWS credential fields are introduced.

`blowfish://default` selects a shared key compiled into Scy. Treat AWS Secrets
Manager authorization, IAM and access to the private configuration as the access
boundary. This selection is separate from AWS Secrets Manager's encryption at
rest and does not select a managed application KMS adapter.

## OAuth client authentication style

The OAuth configuration referenced by Agently's authentication metadata is a
native Scy OAuth resource. It is separate from the gateway YAML and from the
OOB account credential. If the provider's registered client requires a specific
token-endpoint authentication method, its existing `Endpoint.AuthStyle` selects:

| Value | Native style | Client credentials |
| --- | --- | --- |
| `0` | AutoDetect | Native detection and fallback |
| `1` | InParams | Token request form |
| `2` | InHeader | HTTP Basic authentication |

For a JSON OAuth resource, set the numeric `AuthStyle` inside its existing
`Endpoint` object, retaining the authorization/token URLs and other client
configuration. The native YAML spelling is `endpoint.authstyle`, also numeric.
Encrypted and inline native resources retain the same setting. Use the native
resource's existing format rather than adding a gateway YAML option. A flat
`authStyle: params` field from another configuration format does not select this
setting in the Scy loader.

Choose an explicit style only from provider/client evidence. The diagnostic
`configured_auth_style=auto_detect` reports the setting, not the actual first
attempt or a confirmed explanation of HTTP401. Keep a private backup and use the
existing restart procedure after a verified configuration correction.

## OOB login concurrency

The optional root setting `oob_login_mode` controls initial OOB login concurrency
for all `oob_session` Agently integrations in one gateway process. It does not
control individual browser sign-in. It belongs beside `storage`
and `integrations`, rather than inside an integration's `backend.auth` block:

```yaml
# Default; omitting this field has the same behavior.
oob_login_mode: serial_per_user
```

The default `serial_per_user` prevents simultaneous OOB flows for the
same OAuth token endpoint and actual username loaded from the credential resource.
Set `oob_login_mode: parallel` to allow those logins to overlap explicitly. All
`oob_session` integrations use the same process policy, so an integration cannot
bypass a peer's serialization. Different usernames or token endpoints can still
log in concurrently. Slack app IDs, agent IDs, `principal_id` and secret file paths
do not define this grouping. The grouping identity stays in memory and is not
written to logs or the gateway database.

Serialization covers the existing OOB authorization and token exchange. Waiting
is cancellable and shares the existing 90-second login budget; cancellation while
waiting sends no login credentials. The slot is released on success, failure or
cancellation, before Agently session creation and verification. Each integration
retains its own session and cookie jar. OAuth scopes, PKCE, state validation, TLS
and the native authentication style remain unchanged. No fixed pause is inserted.

This setting does not coordinate separate gateway or CLI processes and does not
serialize conversations, queries or existing session refreshes. Restart after
changing it. The default examples use serialization. See
[connection recovery](operations.md#viant-steward-connection-recovery) for the
first token-exchange `401` retry after 3–7 seconds, later retries after 60–75 seconds,
and the server `Retry-After` floor.

## Migration and rotation

The former `app_token_env`, `bot_token_env`, `secrets_url_env` and `dsn_env`
configuration fields are removed. A configuration containing them is rejected.
Replace them with resource mappings and the mixed DSN shown above. Exporting
the former runtime variables does not supply missing resource configuration.

Verify new resources without revealing their values: run `validate-config`,
then `check-agently`, and `status` for an initialized database. Do not use
`scy reveal` merely to check that setup succeeded. `check-agently` verifies the
session identity and protected agent listing without Slack or a conversation.

After rotating Slack tokens or MySQL credentials, restart the gateway to rebuild
its clients and connection pool. Each OOB login reads its configured resource
again. Correcting a remote password/account/permission refusal can recover on the
next authentication attempt without restart. Restart after changing YAML or
correcting a hard local configuration or unreadable credential-resource problem,
confirmed identity or security failure; see [connection recovery](operations.md#viant-steward-connection-recovery).
Preserve
existing sources until the replacement has been verified; no automatic
configuration or credential hot reload is provided.
