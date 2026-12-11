# Response presentation

Select how completed backend answers are shown on Slack. Put this fragment inside
the chosen `integrations[]` entry:

```yaml
display_name: Viant Steward # Optional; omit for neutral wording.
slack:
  response:
    mode: summary
```

Omitting this section selects `raw`. The setting is
shared by channels and DM of that integration. Other integrations have independent
presentation settings. Restart the gateway after changing it. It applies to
answers finalized by the new process, including queries recovered after restart.
Already-persisted outbox messages retain their content through ordinary retries.
A confirmed Slack length rejection can persist a smaller same-format replacement,
as described below; it never changes the stored backend result.
`validate-config` reports
`response_mode` and rejects unknown values before startup/network calls.

| Mode | Behavior |
| --- | --- |
| `raw` | Unchanged public message bodies and full final, including Forge fences |
| `cli_compatible` | Prose and frozen CLI summary rules, including `[Interactive content]` and `[report]` |
| `summary` | Same extraction with readable report headings, no technical markers |
| `normalized_summary` | Prose and summary of the final native assembled report after accepted changes |
| `report_text` | Prose and authored textual parts of final `report-document-v1` reports |

All modes put the conversation link first when the adapter supplies one.

For Agently, every mode includes the exact canonical turn's standalone
public assistant messages before its final answer/report. This preserves
separately authored findings, including their original headings. The native SDK
selects messages by ownership and ID, excluding execution narration, internal
messages, tool results and the final itself. No heading detection or semantic
deduplication is used. Messages are processed separately, so Forge transactions
from independent messages cannot be combined. Nothing is published before the
turn completes; recovery follows the same selection path.

Start with `summary`. Use `cli_compatible` to compare with the CLI extraction
baseline. These modes extract the first nonempty Markdown block from matching
`start`/`commit` pairs, in commit order; they deliberately ignore
append/patch/replace. They do not reproduce infrastructure lines or earlier
stream narration from CLI stdout, and do not execute the CLI.

`normalized_summary` and `report_text` reuse the SDK's native report assembler,
including implicit commit. They may therefore differ from the frozen baseline.
`summary` and `normalized_summary` can be identical when there are no changes
to the selected summary. Accepted updates can change `normalized_summary` while
`summary` continues to use its frozen start/commit extraction.
The three summary modes cap each summary at 8192 Unicode characters with an
explicit notice. `report_text` reads document title, subtitle and description,
and authored text/labels from Markdown, info panels, callouts, sections and
groups. It includes all sections once, without following references again.
It does not evaluate expressions or convert KPI, tables, chart configuration or
datasets. Other grammars produce prose and a notice, with a link when available.
Existing native report bounds and the gateway's Markdown chunker still apply.

When the adapter supplies a conversation URL, all five modes begin with
`[View full response](URL)`, or `[View full response in Viant Steward](URL)`
when `display_name: Viant Steward` is configured. The same integration name is
used in textual progress and sign-in. Omitted, empty and whitespace-only names
select neutral wording. Names are plain text, not authored Markdown.

The link occurs once, before chunking, including for greetings and empty answers.
The Agently adapter builds its URL from `backend.base_url` and the confirmed
conversation ID, preserving a deployment prefix and escaping the ID. Normal
execution and recovery use that same adapter path. Generic AG-UI currently
supplies no browser URL, so no link is invented. Recipients need browser access
to the supplied address; a localhost URL refers to their own computer.

Agently also supplies its backend base URL for generated-file links. After native
response presentation, the gateway makes inline Markdown destinations shaped as
`/v1/api/generated-files/<id>/download` absolute against that base, preserving
deployment prefixes, query strings and fragments. This applies to final prose,
standalone public messages and report text exposed by the selected mode, before
chunking and outbox persistence. Code, reference links, plain paths, absolute
URLs and other relative destinations retain their original content. Canonical
answers are unchanged. Existing outbox rows are delivered as stored, so older
relative links are not repaired during retry. The gateway does not fetch or
upload files; browser authentication and download authorization remain unchanged.

Non-raw modes retain available public prose and summaries and never revert to raw
Forge. With a URL, omission/incomplete-content notices refer to the full response
using neutral wording or the configured name. Without a URL they only explain
that content could not be presented in Slack; a name alone does not advertise
another interface. Only one notice is added across messages, with incomplete
presentation taking precedence. It is a
presentation limitation, not a failed backend query. The gateway stores the
original final result in `gateway_job.gateway_execution_result_text`; complete
presentation is stored separately in `slack_outgoing_message.slack_message_text`.
The source history, browser output, prompts, client
capabilities and progress/status behavior remain on their existing paths.
Logs include mode, duration, character count and fixed diagnostic codes without
answer payloads.

## Slack delivery limits and shortened responses

Normal long answers use the existing renderer and chunking: Markdown parts up to
12,000 Unicode characters and plain parts up to 4000 characters including escaped
entities. Answers are not proactively shortened to fit an assumed smaller limit.
Ordinary retries resend the exact stored part, without changing presentation mode
or asking a model to summarize it.

Only an explicit length rejection, `msg_too_long` or `msg_blocks_too_long`, can
trigger shortening while another delivery attempt remains. A generic
`invalid_blocks_format`, timeout, HTTP failure or missing acknowledgement does
not justify changing the text. Other permanent rejections end that response.

The replacement retains a prefix of the rejected part in its original
Markdown/plain format. Its total budget is half the current persisted payload,
including any closing code fence and the complete warning footer. The existing
renderer preserves Unicode, prefers paragraph/line boundaries and keeps plain
entities intact. The footer is outside a Markdown code block and clearly says:

```text
⚠️ RESPONSE SHORTENED
This response was shortened to fit Slack.
Open the full response: <existing conversation URL, when available>
```

Markdown uses a bold warning heading and the existing full-response link label.
Link labels use `display_name` when configured and neutral wording otherwise.
The URL comes from the same backend browser-route provider as the normal
conversation link; no new URL setting or upstream change is required. If that
provider has no browser address, the warning remains and no link is invented.

For multipart answers, already delivered prefixes remain. The rejected part
becomes `response_truncated`; later unsent parts of that same answer become
`skipped` atomically, so text cannot continue after a missing middle. The complete
backend result and web conversation remain unchanged. Other jobs are unaffected.
The replacement and its marker are committed before the next POST. Restart or
an ambiguous send retries exactly that saved version, with one footer. A further
explicit length rejection can halve it again only within the same three-attempt
budget. If a useful replacement cannot fit or the budget ends, delivery finishes
as `abandoned` and queues one bounded failure notice instead.

A confirmed shortened response ends with `completed_shortened` progress. The
ordinary `completed` message is reserved for confirmation of every planned part
without delivery shortening. Details about attempt limits, recovery, failure
notices and accepted duplicate risk are in
[delivery operation](operations.md#automatic-delivery-and-attempt-history).

## Local verification

No credentials or live Slack/Agently instance are needed:

The pinned SDK supplies the native response presentation used by these checks;
no local module replacements are needed.

```sh
go test ./...
go test -mod=readonly ./internal/slack -run '^TestResponsePresentationThroughHTTPAndDurableOutbox$' -v
go test github.com/viant/agently-core/sdk/slack
go run ./cmd/slack-ai-gateway validate-config --config examples/gateway.example.yaml
```

The integration regression uses local HTTP servers and temporary SQLite. It
checks all five modes, normal/recovered execution, exact turn selection, public
findings once without execution/tool/internal messages, original
result persistence, multipart native Markdown delivery, prefix-preserving links
in the first part, corrected generated-file destinations without file requests,
unchanged code and unrelated destinations, and unchanged outbox retries after a
mode change. Existing tests cover progress,
authorization and Slack delivery failures. Check configuration locally, then use
your usual `run --config ...` command for manual acceptance.
