# File uploads

An authorized user can upload files directly to Slack with or without a question
in the same message, in a DM or an allowed channel mention. A file-only message
starts or continues the conversation using native attachments and empty text;
the gateway adds no instructions. Subsequent questions can continue in that
Slack thread under the original backend account without resending the file.

## Setup

- Grant the Slack bot `files:read` and reinstall/reauthorize its installation.
  Keep the existing Socket Mode events and routing rules.
- Provision MySQL schema version 6 (or matching Skeema table definitions) before
  deploying this version. SQLite uses the ordered migrations through version 4.
- Use the existing Agently backend/session configuration and `backend.base_url`.
  There is no separate upload URL, public gateway download proxy or upload flag.
- Agently owns file/model capabilities. The generic AG-UI backend currently
  returns an explicit unsupported-file notice instead of discarding the files.

See [MySQL preparation](mysql.md#prepare-an-existing-database-for-attachments).
DDL alone can precede this release while the attachment table is empty. Do not
mix old and new workers after file jobs have been accepted.

## Processing

1. The Slack adapter accepts human `file_share` events and ordinary messages
   containing actual `files[]`. Link previews/unfurls are not uploaded as files.
2. The job and ordered file metadata are committed together before ACK. No file
   HTTP operation runs on the ACK path; repeated events remain deduplicated.
3. The worker checks Slack authorization, the user's backend session and the
   original conversation/account binding before downloading any bytes.
4. The native Slack SDK fetches current metadata and downloads the original
   bytes using the bot installation that accepted the message. Private download
   URLs exist only in memory. Declared and actual lengths are bounded at
   **64 MiB per file**, matching Agently's native upload limit.
5. Files are prepared sequentially. Each non-idempotent native `POST /v1/files`
   is preceded by its durable marker and followed by a saved receipt.
6. Only after every receipt is confirmed does the existing Query send the text
   with native `AttachmentRef` values. Run, request and message IDs keep their
   original durable identities.

Progress shows “Preparing your files…”. The configured agent decides how to
handle a file-only message and may ask what to do with it. Externally linked
Slack resources are not fetched; upload the original file directly to Slack.
Supported content interpretation depends on the configured agent/model and its
native resource tools, rather than a gateway MIME registry.

## Failures, logout and restart

A download/upload failure ends that question as `not_submitted` with a controlled
notice. The gateway does not submit bare text or only a subset of the files.
An existing ready conversation is kept usable, and later queued questions can
continue. After signing in, resend both the question and its files when the
original question was marked unsubmitted.

Confirmed receipts survive restart and are reused. If the process stops during
an upload without a saved receipt, the gateway cannot determine whether Agently
stored the bytes: the native endpoint has no caller idempotency key. Recovery
marks the attempt uncertain and asks for resending; it does not blindly repeat
POST or start Query. A partially successful preparation can leave unused files
in Agently, but no model query was sent for that attempt.

Logout or account replacement fences the captured client before dispatch and
after upload completion. A new login cannot submit the original question under
a different account. Existing behavior for a Query already dispatched remains
read-only reconciliation; files are not uploaded again while polling.

Shared-backend connection cleanup can finish an unsubmitted job while an upload
is in flight. Late receipts are fenced; its original notice remains the only
outcome and no Query is dispatched.

## Storage, retention and download links

`gateway_job_attachment` stores source IDs/metadata and confirmed native file
references, without bytes, bot tokens or private Slack URLs. Existing bounded
content, context and technical retention remove these metadata rows. Agently
owns the uploaded bytes and its own storage lifecycle; local metadata cleanup
does not delete remote files.

Generated-file links keep the existing `/v1/api/generated-files/.../download`
handling. Native `/v1/files/<id>?conversationId=...` links in delivered prose use
the same backend base URL and `raw=1` for browser downloads. Native references
sent to the model remain unchanged. Code examples, images, unrelated schemes and
the canonical stored answer are not rewritten; the outbox retains its immutable
delivery copy.
