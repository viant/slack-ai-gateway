# Forms requested by an agent

When Agently pauses a task for input, the Slack thread receives one invitation
for that form. **Open full form** opens the original Agently conversation.
**Fill in here** appears when Slack can represent the complete form. Submitting
in either place resumes the original task and sends its result to the original
Slack thread.

Slack supports flat forms with text, finite numbers, safe integers, booleans,
dates and static single or multiple choices. The gateway keeps field order,
option values, required fields and supported defaults. Nested data, dynamic
choices, conditional schemas and unsupported constraints use the full form.
Closing a modal leaves the task waiting. Use Agently for skip and cancel.

Static lists that Agently presents as checkboxes use grouped checkboxes in
the Slack modal. Each group contains at most ten options. Continue validates
the selection across groups and returns it as a single field. Slack uses a
dropdown for other supported multiple-choice fields or when checkbox groups
would exceed the modal's block limit. Both layouts shorten long visible option
labels with […], preserving the exact submitted values. If shortening makes
two options look the same, Slack offers the full form.

The original Slack author can respond using the account that owns the task.
This rule applies to shared backend accounts as well. The gateway verifies the
Slack app, workspace, author, access policy and current backend identity.

Slack first shows a loading view. On submission, the gateway saves the exact
answer before acknowledging it. A brief durable delay lets the response proceed
if acknowledgment is interrupted. Ambiguous failures retry the saved answer
through the existing Core receipt, up to three attempts. The retry delays are
15 seconds and one minute, extended by a longer server `Retry-After`. After
exhaustion, Slack offers the full form while the gateway keeps checking the
original task. A validation rejection lets the user correct the saved draft.

While input is pending, the gateway checks the task every 30 seconds. This
confirmed wait leaves the backend outage budget available for actual connection
failures. Account commands stay available during the wait. Follow-up questions
remain queued in the thread during normal operation. During a
[Slack metadata outage](operations.md#slack-connection-and-access-checks),
saved form answers wait for authorization without consuming Core attempts.
Unsubmitted follow-up questions require a manual resend.

## Storage

MySQL version 7 adds `gateway_elicitation` and nullable
`slack_outgoing_message.slack_message_blocks`. Apply
`script/mysql/schema_versioned.ddl` or the matching Skeema table definitions.
SQLite uses the offline `005_elicitation.sql` migration. The job owns the form
record, and content retention removes saved schemas, answers and invitation
blocks. See [Slack setup](slack-elicitation-setup.md) for rollout.
