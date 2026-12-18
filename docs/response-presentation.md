# Response presentation

Select how completed backend answers are shown on Slack. Put this fragment inside
the chosen `integrations[]` entry:

```yaml
display_name: Viant Steward # Optional; omit for neutral wording.
slack:
  response:
    mode: summary
    markdown_max_split_depth: 3
```

Omitting this section selects `raw`. The setting is
shared by channels and DM of that integration. Other integrations have independent
presentation settings. Restart the gateway after changing it. It applies to
answers finalized by the new process, including queries recovered after restart.
Already-persisted outbox messages retain their content through ordinary retries.
A confirmed Slack format/size rejection can persist smaller Markdown or full
plain-text replacements, as described below; it never changes the stored backend result.
`validate-config` reports
`response_mode` and the effective `markdown_max_split_depth`, and rejects invalid
configuration before startup/network calls.

| Mode | Behavior |
| --- | --- |
| `raw` | Unchanged public message bodies and full final, including Forge fences |
| `cli_compatible` | Prose and frozen CLI summary rules, including `[Interactive content]` and `[report]` |
| `summary` | Same extraction with readable report headings, no technical markers |
| `normalized_summary` | Prose and summary of the final native assembled report after accepted changes |
| `report_text` | Prose, authored report text, static JSON tables and single-record KPIs from final `report-document-v1` reports |

All modes put the conversation link in a separate first message when the adapter
supplies one. It uses the same durable queue and ordering as the answer parts.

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

In `report_text`, a `tableBlock` can read its referenced inline JSON records and
produce a Markdown table. Declared column labels and order, followed by the
original row order, are retained. A `kpiBlock` with exactly one inline JSON
record produces `**label:** value`, using `valueLabel` or its title and Forge's
opt-in text value formatting when declared. Declared table-column formats use that
same formatter; unformatted scalar values retain their literal text, including
large integer identifiers. Scalar strings, numbers and booleans are supported;
null or missing values use `—`. Data is escaped as literal text, table pipes
are protected, and cell line breaks become spaces. An empty supported table
shows `No data`.

Supported numeric formats are `currency`, `currency2`, `percent`,
`percentFraction`, `percentFraction2`, `integer`, `compact`, `compactNumber`,
`number`, `number0`, `number1`, `number2` and `number5`. `number` and `number5`
group thousands and retain their existing maximum of three and five fractional
digits. Literal formats are empty, `text`, `id`, `raw` and `plain`; they retain
their spelling without grouping. Other formats omit the whole element.

| Format | Example |
| --- | --- |
| `percentFraction2` | `0.125` → `12.50%` |
| `currency2` | `1234.5` → `$1,234.50` |
| `number0` | `1234.5` → `1,235` |
| `number1` | `1234` → `1,234.0` |
| `number2` | `1234.5` → `1,234.5` |
| `number` | `901214` → `901,214` |

The text formatter is explicitly selected by the Slack presenter; existing
Forge formatting and other Agently Core consumers keep their current behavior.

Each table or KPI is converted as a whole. If one cell, field or dataset cannot
be converted, that entire element is omitted, including its heading and any
earlier rows. Other elements and public prose remain in order. The existing
limitation notice appears once across the answer, and the separate browser link
still provides the complete report. Dynamic expressions, charts and CSV datasets
remain unsupported; no browser calculations or data requests are performed.
KPI body templates and body/both presentation modes, and tables declaring pivot,
hierarchy or summary rows, are also omitted as whole elements.
Other grammars produce prose and a notice, with a link when available. Existing
native report bounds and the gateway's Markdown chunker still apply, including
repeated table headers when a large converted table needs several messages.

When the adapter supplies a conversation URL, all five modes publish
`[View full response](URL)`, or `[View full response in Viant Steward](URL)`
when `display_name: Viant Steward` is configured, as a dedicated short Markdown
message. The same integration name is
used in textual progress and sign-in. Omitted, empty and whitespace-only names
select neutral wording. Names are plain text, not authored Markdown.

The link occurs once before the body parts, including for greetings and empty
answers. It is not included in their text, so replacing or splitting an answer
part cannot duplicate the link or expose it as literal Markdown in a text fallback.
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
Forge. Native omission/incomplete-content notices explain that content could not
be presented in Slack, using neutral wording or the configured name. The separate
conversation link provides browser access when available; a name alone does not
invent another interface. Only one notice is added across public messages, with incomplete
presentation taking precedence. It is a
presentation limitation, not a failed backend query. The gateway stores the
original final result in `gateway_job.gateway_execution_result_text`; complete
presentation is stored separately in `slack_outgoing_message.slack_message_text`.
The source history, browser output, prompts, client
capabilities and progress/status behavior remain on their existing paths.
Logs include mode, duration, character count and fixed diagnostic codes without
answer payloads.

## Slack delivery limits and emergency Markdown splitting

Normal long answers retain the existing preventive renderer: Markdown parts up
to 12,000 Unicode characters and 50 estimated expanded blocks. Tables and code
have their existing structural safeguards. These bounds do not guarantee Slack
acceptance: the server can reject a smaller rich message with
`msg_blocks_too_long` because its internal size accounting also depends on content
and structure. Plain parts retain their 4000-character escaped-text budget and
are sent as native `plain_text` sections.

After an explicit `invalid_blocks`, `invalid_blocks_format`, `msg_too_long` or
`msg_blocks_too_long` rejection of a Markdown response part, the gateway tries to
replace it with two smaller Markdown parts. The split uses parsed section and
paragraph boundaries near a balance of length and estimated blocks, keeps a
heading with following content, protects inline constructs and containers, and
preserves table headers and code fences when splitting those supported constructs.
Each replacement part must be nonempty and smaller than its parent, including
any repeated framing. Unsplittable content uses the existing full text fallback.

`slack.response.markdown_max_split_depth` is a nonnegative integer, independent
for each integration. It defaults to `3` when omitted; `0` disables emergency
Markdown splitting, while values such as `5` and `10` allow more levels. Original
preventively rendered parts have depth zero. Each Markdown split increases its
children's depth by one. Only a rejected branch is divided again; confirmed parts
are never republished. At the depth limit the rejected part is rendered in full
as plain text. The current configured limit applies to the next rejection;
changing it never reopens parts already delivered or replaced.

The rejected source remains in the outbox as `skipped`. Its replacement parts,
stable parent IDs, depth, ordering and attempt history are committed together
before another publication. A restart resumes those persisted parts and does
not reset their depth. Delivery attempt numbers remain separate from the split
depth. Timeout, rate limiting, an authentication error or an uncertain receipt
does not trigger a new split.

The transition to text preserves source text, including literal Markdown
markers. Existing bounded delivery retries and final text-size shortening remain
available; any actual shortening retains its explicit warning. A lossless split
or format change is not reported as a shortened answer. Confirmed earlier parts
and later parts retain their logical order. Details about delivery attempts,
failure notices and retained history are in
[delivery operation](operations.md#automatic-delivery-and-attempt-history).
See [Markdown recovery](markdown-recovery.md) for examples and job-scoped SQL
which distinguishes a successful Markdown recovery from a switch to text.

## Local verification

No credentials or live Slack/Agently instance are needed:

These checks use the native Core SDK and Forge modules selected by the gateway's
`go.mod`.

```sh
go test ./...
go test -mod=readonly ./internal/slack -run '^TestResponsePresentationThroughHTTPAndDurableOutbox$' -v
go test -mod=readonly ./internal/slack -run '^TestReportText.*047$' -v
go test -mod=readonly ./internal/slack -run '^(TestTextFormatsThroughHTTPAndDurableSlack048|TestUnsupportedDateRemainsAtomicThroughDurableSlack048)$' -v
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

The additional synthetic report regressions exercise inline JSON tables and KPI
formatting through local HTTP, the native presenter, SQLite restart and the Slack
SDK. They check scalar/null values, cell escaping, column and row order, atomic
omission of a broken element, one aggregate notice, and every cell of a large
table after durable splitting. They do not require credentials or a live service.

An additional live check is disabled by default. With authorization to publish
synthetic content in the fixed development DM, run:

```sh
SLACK_AI_GATEWAY_LIVE_047=1 go test -mod=readonly ./internal/slack -run '^TestLiveReportText047$' -count=1 -v
```

It verifies the authenticated development bot and destination, uses an isolated
SQLite database, and stops at the first uncertain response or Slack warning.
At most 32 messages can be published. Returned Slack blocks, selected request
fields and the local database are saved under
`_LOCAL/verification/plan_047/live-*`; credentials are excluded. The fixture
contains a KPI, cell escaping/null cases, an omitted broken table and 121 rows
split into native tables. It makes no Agently or LLM request.

The numeric-formatting live check uses the same fixed development DM and
isolated delivery path, with a limit of 12 publications. It verifies actual
returned table cells and KPI values for the additional numeric formats,
thousands grouping and an unchanged literal identifier:

```sh
SLACK_AI_GATEWAY_LIVE_048=1 go test -mod=readonly ./internal/slack -run '^TestLiveTextFormats048$' -count=1 -v
```

Selected requests, credential-free replies and local receipts are saved under
`_LOCAL/verification/plan_048/live-*`. No Agently or LLM request is made.
