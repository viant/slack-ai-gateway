# Request status

The gateway reports progress while waiting for the backend, then sends completed
answers through the durable outbox. It does not stream answer text to Slack.
Set `slack.status` inside the chosen `integrations[]` entry; this is a fragment:

```yaml
slack:
  status:
    # message (default), agent_session, or hybrid; restart to apply.
    mode: message
    # Positive whole seconds for message/hybrid refresh; default 30.
    refresh_interval_sec: 30
```

Settings apply to channels and DM of that integration; other integrations have
independent settings. Each question saves its status mode
at intake; changing the mode affects new questions, including new ones in existing
threads. Existing message statuses adopt a changed refresh interval after their next
successful update. First acknowledgments, phase changes and completion do not wait
for the heartbeat, but share outbound pacing and Slack cooldowns. A fast final reply
can skip the first status entirely. Socket envelope ACKs separately follow durable
inbox commit.

Textual statuses use the integration's optional `display_name`: for example,
`Viant Steward is working on your request.` Without a name, wording is neutral,
such as `Processing your request.` A name change applies on the existing next
phase/heartbeat update after restart, without changing the question's identity or
saved status mode. Native `agent_session` status sends state values only; Slack
controls that UI's wording. In `hybrid`, the textual message uses the configured
name.

The interval does not change update retries (30 seconds), the first-confirmation
budget (120 seconds), or the continuous observation-uncertainty budget (20 minutes).
Confirmed queued/running executions have no gateway lifetime cap. There is no
status-disable or answer-streaming switch.

## Message mode

`message` creates at most one bot-owned progress message per question and edits it
with phase and elapsed time, without a technical request header. Elapsed time starts
at intake and includes waiting for delivery. Queues, metadata calls and rate limits
can delay updates. This is wall-clock request age, not backend execution time.
Final conversation-closure messages omit elapsed time and are not refreshed.

| Phase | Meaning |
| --- | --- |
| `received` | Durable intake; awaiting a worker |
| `queued` | An earlier unresolved request owns the thread |
| `blocked` | Legacy progress awaiting automatic thread closure during recovery |
| `contacting` | Local work or HTTP request started; no confirmed running state |
| `backend_queued`, `running` | The correlated backend execution confirmed this state |
| `checking` | The current state cannot be confirmed; the existing request is checked without resubmission |
| `backend_recovering` | Connection unavailable; existing submitted request will be checked without resubmission |
| `backend_blocked` | Connection requires administrator attention; existing request will not be resubmitted |
| `authentication_required` | The affected DM user must sign in; a durable authentication notice provides the link, including in native-only progress mode |
| `authentication_unavailable` | The affected user's session cannot currently be verified; an existing submitted request remains under observation without resubmission |
| `authentication_completed` | Sign-in finished while an unsubmitted question was preparing its invitation; resend the question. This is terminal and does not claim that an agent response was produced |
| `not_submitted` | Question finished locally during an outage; it will never execute automatically |
| `delivering` | A completed backend response is being prepared, or final response parts still await delivery confirmation |
| `completed` | The backend succeeded and every final part is delivered |
| `failed`, `canceled` | The backend confirmed failure or cancellation |
| `delivered` | Local help was delivered without a backend execution |
| `needs_review` | Legacy state finalized by startup recovery; no automatic query replay |
| `delivery_uncertain` | A final part is uncertain or permanently failed |
| `conversation_closed` | Local handling ended; queued questions were not submitted; start a new thread |

Retention does not use Slack status updates, polling or elapsed time as conversation
activity. Body cleanup preserves completed progress metadata. Full local context
removal applies only after the retention eligibility checks and leaves a permanent
closed-thread marker. A later prompt in that Slack thread receives a local notice
to start a new thread; it cannot recreate the removed backend mapping. Existing
backend execution and Slack message history are not deleted. Account commands and
their authentication notices remain usable. See
[retention](operations.md#retention).

For individual authentication phases and recovery, see [individual sign-in](user-auth.md#user-behavior-and-recovery).

Messages contain status and elapsed time only. Last confirmed facts and the
start of uncertainty remain available in diagnostics. Heartbeats are not proof
of backend activity. No percentages, ETAs, tool details or model-generated
progress text are emitted. A gateway deadline does not cancel remote execution.

A confirmed completion enters `delivering` before response preparation and outbox
persistence finish. It does not return to `contacting`; final `completed` still
requires confirmation of every response part. Backend connection recovery cannot
replace an already prepared or confirmed-complete response with an outage status.
Once the completed job and response are persisted, textual status updates pause
while delivery remains pending. The existing message keeps its last text and
elapsed time, including after restart; a real delivery receipt can reactivate the
final status. Pausing the status does not retry or unblock response delivery.

## Automatic conversation closure

A confirmed queued/running execution may continue beyond 20 minutes, including
through a quiet tool call. The first current confirmation of an attachment has
a 120-second budget; a missing turn immediately after `RUN_STARTED` remains
contacting while that budget is available.

The first failure to confirm the state saves `backend_observation_uncertain_since`.
Repeated errors and restarts do not move this timestamp. A current correlated
confirmation clears it; historical replay alone cannot clear it. After 20 minutes
of continuous uncertainty the gateway makes a final verification attempt of up
to 120 seconds, including any wait for backend readiness/cooldown. If the outcome
remains unknown, local handling ends. A restart can repeat an interrupted short
final check, but never grants another 20-minute window. No replacement prompt is
submitted. If abrupt process termination prevented the uncertainty write, its
start is recorded at first detection after restart.
An unsafe or unsupported execution state, uncertain conversation creation or an
interaction requiring approval also closes local handling instead of waiting
for an operator. A normal access-policy rejection before submission does not
close an otherwise valid conversation.

Closure is atomic with the durable notice and completion of unsubmitted queued
questions. One collective reply explains whether the original question may have
executed or was definitely not submitted; it never claims cancellation of remote
work. Existing progress messages receive a terminal update without a growing
timer. Late backend results cannot reopen the thread or publish another answer.

Further permitted questions in the same Slack thread receive a local
not-submitted reply directing the user to a new thread; they do not start backend
work or another processing indicator. A new top-level DM message or a new channel
thread is independent. The gateway does not move old queued prompts to that new
conversation. Startup applies the same rule to historical `needs_review` and
unsafe records without requiring backend authentication. Submitted executions
are recovered by observing the existing run, regardless of their submission age.

## Native agent sessions

`agent_session` uses the Slack SDK's `SetAgentSessionStatusContext` for the channel
and root thread timestamp. Normal progress uses the native indicator without an
ordinary message, custom phase or elapsed text. `hybrid` publishes both the native
indicator and the message.

A backend connection outage is an exception: an already submitted request also
gets one ordinary progress message explaining the connection problem. Further
updates, including completion, edit that same message. Questions that were not
submitted get an ordinary durable reply in every status mode. This makes the
required user action visible even when a native indicator cannot explain it.
If the result is already confirmed before an outage fallback is claimed, no
ordinary progress message is opened. An outage publication already claimed keeps
its receipt and is updated with the newer phase after that receipt is recorded.

| Current thread facts | Native state |
| --- | --- |
| Accepted/queued/running work, observation retry or pending final parts | `processing` |
| No remaining work and all required final parts delivered | `active` |
| Uncertain/failed final delivery while local handling remains open | `suspended` |
| Automatically closed local conversation | Terminal `active` cleanup, or skip if never published |

A blocker takes precedence over queued work. The indicator aggregates the thread,
including different authors; completing one question cannot clear another's
processing state. `active` clears this app's working indicator; it does not imply
that a locally closed conversation accepts more backend questions. The ordinary
closure reply explains that a new Slack thread is required. Indicator failure
does not block execution or final answers.

Unchanged processing is renewed every 10 minutes, independently of
`refresh_interval_sec`; Slack expires it after one hour without renewal. An open
native cycle includes new message-mode work until the final active state is
confirmed. Later message-only questions leave the indicator alone; a new
agent-session/hybrid question opens another cycle. If all work finishes before the
first publication claim, an idle session can be skipped.

The app must declare `features.agent_view` and its installed bot token needs
`chat:write`. The [manifest](../examples/slack-app-manifest.yaml) includes the
agent declaration and `assistant:write`. A permanent `feature_disabled` or
`missing_scope` error is recorded without automatic fallback. After repairing the
installation, a new accepted question allows another attempt without query replay.
Stop/cancellation is not implemented; no active Stop control is promised.

## Persistence and scheduling

Message-progress intent is stored in `gateway_job` with execution state in the
same inbox transaction; duplicate events cannot create another intention.
Native thread publications are persisted in `slack_agent_session_publication`,
with revisions, acknowledgments and retry facts. Both are included in the
initial schema. Progress observes the existing
execution; it never creates another conversation, binding or backend query.

One physical Slack thread owns its short state transitions, including progress
claims and receipts. Preparation reads the durable destination and original
author inside that owner; policy checks and Slack HTTP run outside it. A bot's
send permit remains reserved until its receipt is persisted, so valid
`429 Retry-After` also gates other threads and historical assignments of that
bot. First acknowledgments and changed states retain priority over periodic
refreshes, with one-second bot pacing. Hybrid targets retain independent
publication and retry states; one failing target does not disable the other.

Retrying observation or claiming a submitted job does not itself change the
visible phase. While a connection remains unavailable, unchanged message status
and elapsed time obey the configured refresh interval, measured from the previous
acknowledged update. A change to the effective visible phase remains urgent,
subject to the same pacing and cooldowns. The existing backend-state
notification wakes publication after recovery without waiting for that interval.

Cancellation before Slack HTTP restores the claimed work to `pending`/`ready`;
it does not invent an uncertain send. Once HTTP starts, the existing uncertain
delivery rules apply. No native store borrowed during preparation is retained
by a network operation or receipt callback.

Every publication rechecks the original persisted author's policy and binding,
with fresh channel metadata. Denial stops publication. Unavailable metadata or
rejected Slack credentials preserve unsent work and stop the runtime. Status
never bypasses authorization. See [access policy](access-policy.md).

## Failure and restart

| Operation/result | Action |
| --- | --- |
| First message POST ambiguous or interrupted before result persistence | `delivery_unknown`; no automatic retry |
| Update of known timestamp ambiguous | Retry the latest snapshot after 30 seconds |
| Native setter ambiguous/interrupted | Retry the current thread projection after 30 seconds |
| Native setter permanently rejected | `failed`; final delivery continues |
| Deleted/uneditable message or permanent rejection | `failed`; no replacement message |
| Valid `429` | Persist retry/cooldown across restart |
| Slack authentication/metadata unavailable | Preserve work and stop safely |
| Temporary Agently/IdP failure | Keep Slack connected, recover authentication and observe started requests without replay |
| Shared `oob_session` authentication/readiness refusal | Keep Slack connected; retry after 60–75 seconds or longer `Retry-After`, without replay |
| Shared `oob_session` invalid local backend configuration/credential resource, confirmed identity mismatch or security failure | Keep Slack connected in `blocked`; administrator fixes the cause and restarts |
| New/unstarted question while backend unavailable | Persist a not-submitted reply; never run it automatically later |
| Continuous uncertainty expired and final verification failed, or execution cannot safely continue | Atomically close local handling and queued work; direct the user to a new thread |

Status failure or ambiguity does not block the final outbox. Restart reprojects
current facts instead of replaying missed progress messages. Backend recovery
retains each submitted request's identifiers and current uncertainty deadline;
it does not cancel remote execution or send the prompt again. Outage notices use
the same policy checks, sender pacing and durable delivery rules as other replies.
For final delivery ambiguity and automatic closure metadata, see [operations](operations.md).
Final answer formatting is described separately in [response presentation](response-presentation.md).
