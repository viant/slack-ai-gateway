# Local MySQL fixture

## Create local credentials once

Local initialization and the default local Datly transcription/validation use
Endly credentials from `~/.secret/mysql-e2e.json`.

Check for an existing file first: it may already be shared with Agently Core or
other E2E workflows. Reuse it when its credentials match the gateway's local
MySQL server. Do not overwrite a shared file blindly or change it simply to
reset this fixture's password.

If the file does not exist, create it with the native Endly command:

```sh
endly -c=mysql-e2e
```

When prompted, enter username `root` and password `dev` for the standard local
fixture. Endly writes `~/.secret/mysql-e2e.json`; its native credential loader
handles the stored format, including encrypted passwords. Do not handwrite
plaintext JSON credentials. An existing volume retains its original MySQL
password, so the credential must match that password. Creating a credential file
does not change the server's password.

If an existing shared `mysql-e2e.json` belongs to another server or uses a
different password, create a separate credential instead:

```sh
endly -c=mysql-slack-e2e
```

Enter the gateway server's username and password. This creates
`~/.secret/mysql-slack-e2e.json` without changing `mysql-e2e.json`. Pass
`mysqlCred=mysql-slack-e2e.json` to select it. An absolute credential-file path,
such as `mysqlCred=/absolute/path/another.json`, is also supported.

## Initialize the fixture

Run from `e2e/`:

```sh
endly -t=init
```

With the separate credential:

```sh
endly -t=init mysqlCred=mysql-slack-e2e.json
```

Stop the gateway before initialization. The workflow starts MySQL 8.0 with the
project's own container and persistent volume, bound to `127.0.0.1:3309`.
**Every invocation drops and recreates only the `slack_ai_gateway` database**,
then applies `script/mysql/schema_versioned.ddl`. All previous local gateway
tables and rows are removed, including conversation mappings and pending work.
The fixture applies the version-1 definition and the additive transitions to
the current version 6, including attachment metadata, delivery-attempt diagnostics
and Markdown split ancestry.

The existing container, volume, server credentials and other databases are
preserved. The workflow does not run during gateway startup. Use one gateway
process per database; this fixture is intended for local development only.

Applying the versioned DDL directly is different: an empty database receives the
version-1 baseline followed by the retention, attachment, attempt-history,
diagnostics and split-ancestry transitions. Existing databases receive only their
remaining ordered transitions; reapplication at version 6 preserves business
tables and data.
Compatible unversioned gateway tables
are retained through native `CREATE TABLE IF NOT EXISTS` when completing the
baseline. Completed transitions do not repair arbitrary missing fields or indexes.
Recognizably incompatible unversioned definitions are rejected; an unknown newer
version is left unchanged.
Future changes append a new exact-version transition. The explicit local `init`
workflow performs its reset before that DDL runs.

Configure the gateway with `storage.driver: mysql`, a mixed `storage.dsn`
targeting `127.0.0.1:3309/slack_ai_gateway` and `storage.secret` pointing to a
private Scy basic credential resource. See [runtime MySQL setup](../../docs/mysql.md#configure-the-gateway)
and [secret creation](../../docs/secrets.md). The runtime does not read a DSN
environment variable or implicitly load Endly's credential file.
Use the original password when restarting an existing volume; the image does
not reset it. Keep real credentials and resource locations outside version control.

After initialization, run from `e2e/datly/`:

```sh
endly -r=transcribe
endly -r=validate
```

Use the same `mysqlCred` override for both commands when initialization used a
separate credential:

```sh
endly -r=transcribe mysqlCred=mysql-slack-e2e.json
endly -r=validate mysqlCred=mysql-slack-e2e.json
```

These commands use the same Endly credentials and existing local fixture; they
do not start Docker, recreate the database or run initialization. See the
[Datly workflow instructions](../datly/README.md).
For standalone transcription/validation, an explicit `dsn` workflow parameter
overrides the credential-based local connection and bypasses the personal
credential file. It does not change local provisioning or the password in an
existing volume. See the Datly workflow instructions for connection selection and logging.

Run `endly -t=verify` for schema acceptance on a separate temporary container.
It checks the fresh version-1 baseline, non-destructive reapplication, rejection
of newer schema versions and incompatible unversioned schemas, compatible
unversioned adoption, runtime indexes, delivery-leaf cascades, uniqueness, case
sensitivity, foreign keys, absence of MySQL CHECK constraints and large Unicode
payloads. It does not modify the persistent local fixture or require the personal
MySQL credential file or Slack/Agently
credentials. The full `endly -r=run` workflow in `e2e/datly/` also uses its own
isolated fixture and credentials.
