# Markdown delivery recovery

The response first uses the existing preventive Markdown renderer. If Slack
definitely rejects a Markdown response with `invalid_blocks`,
`invalid_blocks_format`, `msg_too_long` or `msg_blocks_too_long`, the delivery
worker tries two smaller Markdown parts. It prefers safe structural boundaries
near balanced character and estimated block counts. The estimate cannot predict
every restriction in Slack's server-side conversion.

Code fences are repeated around complete code lines. Tables repeat their header
and split between complete rows. Inline constructs, list and quote contexts are
kept together. An indivisible paragraph or unsupported structure can therefore
go directly to the existing complete plain-text representation. Recovery never
rewrites the canonical backend result and does not ask the model to shorten it.

```yaml
integrations:
  - name: assistant
    slack:
      response:
        markdown_max_split_depth: 3
```

The default is three consecutive splits along each branch. `0` disables
emergency Markdown splitting and keeps direct plain-text recovery. Other
nonnegative values, such as `1`, `5` or `10`, use the same mechanism. A child has
its own ordinary delivery-attempt budget. HTTP retries do not increase split
depth. A larger depth can create more parts; a depth of three permits up to
eight Markdown leaves per initial part when both branches keep being rejected.

```text
original Markdown, depth 0 -> rejected -> skipped; decision=markdown_split
├── left Markdown, depth 1 -> delivered
└── right Markdown, depth 1 -> rejected -> skipped; decision=markdown_split
    ├── left Markdown, depth 2 -> delivered
    └── right Markdown, depth 2 -> delivered
# Entire original part recovered as Markdown. No source text was discarded.
# Two split events; maximum branch depth is two.
```

At the configured depth, or when no safe split is possible, the rejected part
uses plain-text children. Each child records its source as
`parent_outgoing_message_id`; Markdown children increment `markdown_split_depth`,
and plain children retain it. Previously delivered parts remain delivered.
Transport uncertainty, rate limits and permission failures keep their existing
handling and do not trigger Markdown splitting.

Source state, replacement rows, ordering and attempt history are committed in
one transaction. A repeated receipt creates no extra children. Restart resumes
the persisted rows and depth. Subsequent rejections use the current integration
setting; changing the limit does not reopen completed parts.

## Investigation

Run the read-only queries in
[`script/diagnostics/markdown_recovery.sql`](../script/diagnostics/markdown_recovery.sql)
after replacing the job ID. They work with MySQL 8 and SQLite. The first query
distinguishes a complete Markdown recovery, recovery involving plain text, and
an incomplete tree. It reports the deepest branch separately from the total
number of split events. The second query includes the exact parent IDs and
attempts, including the real Slack error and its request ID when available.

Attempt `decision=markdown_split` records an actual committed split;
`decision=plain_fallback` records a switch to text. Versioned diagnostic JSON
contains `recovery.source_outgoing_message_id`, the source's
`parent_outgoing_message_id`, `split_depth`, `max_split_depth`, replacement count
and `reason` when text is chosen (`split_depth_exhausted` or
`no_safe_markdown_split`). Part indices describe that attempt's ordering and
can change after a later split. Use the stable IDs to reconstruct ancestry.

Content retention clears source text and diagnostic `details`, as before.
Parent/depth fields, decisions and technical error codes remain until full
retention removes the job graph. Ancestry and the recovery result remain
inspectable during that interval; cleared text and detailed explanations cannot
be reconstructed. Existing rows from before this change have no invented
ancestry and retain `NULL` parent / depth `0`. A historical replaced source with
no recorded children is reported as `lineage_unavailable`, rather than inferring
success or failure from missing ancestry.

## Deployment

Apply the additive schema first: MySQL version `6` or SQLite migration `004`.
Skeema carries the table definitions, without schema-version management. The
new columns are nullable parent ID plus depth defaulting to zero, with an index
on the parent ID. There is no self-referencing foreign key; the existing job
cascade removes the complete graph, including branches deeper than fifteen.
Run one gateway deployment against its database, as required by the existing
worker contract. No Slack scope, Core SDK or backend configuration change is
needed for this recovery mechanism. The depth setting is optional.
