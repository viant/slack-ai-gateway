package workflow

import (
	"context"
	"fmt"
	"regexp"
	"time"
	"unicode/utf8"

	dr "github.com/viant/slack-ai-gateway/internal/datly/deliveries/read"
	dw "github.com/viant/slack-ai-gateway/internal/datly/deliveries/write"
	jw "github.com/viant/slack-ai-gateway/internal/datly/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

var deliveryDiagnosticCode = regexp.MustCompile(`^[a-zA-Z0-9_.:-]+$`)

func deliveryThread(d *dr.SlackOutgoingMessage) gateway.PhysicalThreadKey {
	return gateway.PhysicalThreadKey{AppID: d.SlackAppId, WorkspaceID: d.SlackWorkspaceId, ChannelID: d.SlackChannelId, RootTS: d.SlackThreadRootMessageId}
}

func attemptFor(d *dr.SlackOutgoingMessage, number int) *dr.SlackDeliveryAttempt {
	for _, a := range d.DeliveryAttempts {
		if a.AttemptNumber == number {
			return a
		}
	}
	return nil
}

func safeDeliveryCode(code string, limit int) string {
	if len(code) > limit || !deliveryDiagnosticCode.MatchString(code) {
		return ""
	}
	return code
}

// Diagnostics are built from controlled facts. An upstream error string or
// caller-provided free text is never copied into durable history.
func deliveryDetails(d *dr.SlackOutgoingMessage, r gateway.DeliveryResult) *string {
	text := ""
	switch {
	case r.Replacement != nil:
		text = fmt.Sprintf("Response shortened from %d to %d characters.", utf8.RuneCountInString(deref(d.SlackMessageText)), utf8.RuneCountInString(r.Replacement.Text))
	case r.Code == "interrupted":
		text = "Publication was interrupted before its result was recorded; delivery is uncertain."
	case r.Outcome == gateway.DeliveryOutcomeNotSent:
		text = "No Slack message request was sent."
	case r.Outcome == gateway.DeliveryOutcomeUnknown:
		text = "Slack did not confirm whether the message was accepted."
	case r.Outcome == gateway.DeliveryOutcomeRejected:
		text = "Slack explicitly rejected the publication."
	}
	if text == "" {
		return nil
	}
	return &text
}

func completeAttempt(d *dr.SlackOutgoingMessage, a *dr.SlackDeliveryAttempt, r gateway.DeliveryResult, now time.Time) *dw.SlackDeliveryAttempt {
	patch := &dw.SlackDeliveryAttempt{}
	patch.SetId(a.Id)
	patch.SetFinishedAt(timePointer(now))
	patch.SetOutcome(string(r.Outcome))
	patch.SetErrorCode(safeDeliveryCode(r.Code, 255))
	patch.SetErrorCategory(safeDeliveryCode(r.Category, 128))
	patch.SetSlackMessageId(r.SlackTS)
	patch.SetHttpStatus(nil)
	if r.HTTPStatus >= 100 && r.HTTPStatus <= 599 {
		status := r.HTTPStatus
		patch.SetHttpStatus(&status)
	}
	patch.SetDurationMs(nil)
	if r.DurationMS != nil && *r.DurationMS >= 0 {
		duration := *r.DurationMS
		patch.SetDurationMs(&duration)
	}
	patch.SetDetails(deliveryDetails(d, r))
	return patch
}

func legacyDeliveryReceipt(d *dr.SlackOutgoingMessage, in *Input, now time.Time) *dw.SlackDeliveryAttempt {
	a := attemptFor(d, d.SlackDeliveryAttempts)
	if a == nil || a.Outcome != string(gateway.DeliveryOutcomeStarted) {
		return nil
	}
	r := gateway.DeliveryResult{Outcome: gateway.DeliveryOutcomeUnknown}
	switch in.Action {
	case "delivered":
		r.Outcome, r.SlackTS = gateway.DeliveryOutcomeDelivered, in.Text
	case "retry_delivery":
		r.Outcome = gateway.DeliveryOutcomeNotSent
	case "fail_delivery":
		r.Outcome = gateway.DeliveryOutcomeRejected
	case "delivery_unknown":
	default:
		return nil
	}
	return completeAttempt(d, a, r, now)
}

func sameDeliveryReceipt(a *dr.SlackDeliveryAttempt, r gateway.DeliveryResult) bool {
	return a != nil && a.FinishedAt != nil && a.Outcome == string(r.Outcome) && a.SlackMessageId == r.SlackTS &&
		a.ErrorCode == safeDeliveryCode(r.Code, 255) && a.ErrorCategory == safeDeliveryCode(r.Category, 128)
}

func validReplacement(d *dr.SlackOutgoingMessage, r gateway.DeliveryResult) bool {
	return r.Replacement != nil && r.Outcome == gateway.DeliveryOutcomeRejected &&
		(r.Code == "msg_too_long" || r.Code == "msg_blocks_too_long") && gateway.ResponseDelivery(d.SlackMessageKind) &&
		d.SlackDeliveryAttempts < gateway.MaxDeliveryAttempts && string(r.Replacement.Format) == d.SlackMessageFormat &&
		utf8.RuneCountInString(r.Replacement.Text) > 0 && utf8.RuneCountInString(r.Replacement.Text) < utf8.RuneCountInString(deref(d.SlackMessageText))
}

func (x *execution) finishDelivery(ctx context.Context, d *dr.SlackOutgoingMessage, in *Input, out *Output) error {
	s, r := in.SlackOutgoingMessage, in.DeliveryResult
	if s.ID != int64(d.Id) || s.JobID != int64(d.JobId) || s.ThreadKey != (gateway.ThreadKey{WorkspaceID: d.SlackWorkspaceId, ChannelID: d.SlackChannelId, RootTS: d.SlackThreadRootMessageId}) {
		return gateway.ErrConflict
	}
	switch r.Outcome {
	case gateway.DeliveryOutcomeDelivered, gateway.DeliveryOutcomeRejected, gateway.DeliveryOutcomeUnknown, gateway.DeliveryOutcomeNotSent:
	default:
		return gateway.ErrConflict
	}
	a := attemptFor(d, s.Attempts)
	if d.SlackDeliveryAttempts != s.Attempts {
		return gateway.ErrConflict
	}
	if s.FinalizeOnly {
		if d.SlackDeliveryState == "abandoned" {
			return nil
		}
		if d.SlackDeliveryState != s.State || (d.SlackDeliveryState != "pending" && d.SlackDeliveryState != "delivery_unknown" && d.SlackDeliveryState != "failed") ||
			d.SlackDeliveryState != "failed" && d.SlackDeliveryAttempts < gateway.MaxDeliveryAttempts {
			return gateway.ErrConflict
		}
	} else if d.SlackDeliveryState != "sending" {
		if sameDeliveryReceipt(a, r) || s.FinalizeOnly && d.SlackDeliveryState == "abandoned" && d.SlackDeliveryAttempts == s.Attempts {
			return nil
		}
		return gateway.ErrConflict
	}
	if !s.FinalizeOnly && (a == nil || a.Outcome != string(gateway.DeliveryOutcomeStarted)) {
		return gateway.ErrConflict
	}
	if r.Outcome == gateway.DeliveryOutcomeDelivered && (r.SlackTS == "" || s.FinalizeOnly) {
		return gateway.ErrConflict
	}
	now := timestamp(r.FinishedAt)
	if r.FinishedAt.IsZero() {
		now = timestamp(time.Now())
	}
	if !validReplacement(d, r) {
		r.Replacement = nil
	}
	row := &dw.SlackOutgoingMessage{}
	row.SetId(d.Id)
	row.SetUpdatedAt(now)
	row.SetSlackDeliveryNextAttemptAt(nil)
	if !s.FinalizeOnly {
		row.SetDeliveryAttempts([]*dw.SlackDeliveryAttempt{completeAttempt(d, a, r, now)})
	}
	permanent := r.Outcome == gateway.DeliveryOutcomeNotSent && r.Code == "policy_denied" ||
		r.Outcome == gateway.DeliveryOutcomeRejected && r.Replacement == nil && r.RateLimitedUntil.IsZero() && r.Category != "rate_limited" && r.Category != "slack_auth_rejected"
	final := s.FinalizeOnly || d.SlackDeliveryAttempts >= gateway.MaxDeliveryAttempts || permanent
	var extra []*dw.SlackOutgoingMessage
	switch {
	case r.Outcome == gateway.DeliveryOutcomeDelivered:
		row.SetSlackDeliveryState("delivered")
		row.SetSlackMessageId(r.SlackTS)
	case final:
		row.SetSlackDeliveryState("abandoned")
		var err error
		extra, err = x.endDeliveryResponse(ctx, d, r.FailureNotice, false, now)
		if err != nil {
			return err
		}
	default:
		row.SetSlackDeliveryState("pending")
		retry := now.Add(gateway.DeliveryRetryDelay(d.SlackDeliveryAttempts))
		if r.RateLimitedUntil.After(retry) {
			retry = r.RateLimitedUntil
		}
		row.SetSlackDeliveryNextAttemptAt(timePointer(retry))
		if r.Replacement != nil {
			row.SetSlackMessageText(&r.Replacement.Text)
			row.SetSlackMessageKind(gateway.DeliveryResponseTruncated)
			var err error
			extra, err = x.endDeliveryResponse(ctx, d, nil, true, now)
			if err != nil {
				return err
			}
		}
	}
	if !r.RateLimitedUntil.IsZero() {
		job := statusPatch(d.JobId)
		job.SetSlackProgressRateLimitedUntil(timePointer(r.RateLimitedUntil))
		if err := x.writeJobs(ctx, []*jw.GatewayJob{job}); err != nil {
			return err
		}
	}
	if err := x.writeDeliveries(ctx, append([]*dw.SlackOutgoingMessage{row}, extra...)); err != nil {
		return err
	}
	out.AccountWork = d.GatewayJob != nil && gateway.JobKind(d.GatewayJob.GatewayJobKind).IsAccount()
	if !out.AccountWork {
		x.affectProgress(deliveryThread(d))
	}
	if r.Outcome == gateway.DeliveryOutcomeDelivered && !out.AccountWork && d.GatewayJob != nil {
		return x.touchBinding(ctx, deref(d.GatewayJob.ConversationBindingId), now)
	}
	return nil
}

// End only this response. Existing delivered prefixes and unrelated jobs remain
// unchanged; the new notice is not itself a response and cannot recurse.
func (x *execution) endDeliveryResponse(ctx context.Context, d *dr.SlackOutgoingMessage, notice *gateway.ReplyPart, shortened bool, now time.Time) ([]*dw.SlackOutgoingMessage, error) {
	if !gateway.ResponseDelivery(d.SlackMessageKind) {
		return nil, nil
	}
	j, err := x.publicationJob(ctx, int64(d.JobId), true)
	if err != nil {
		return nil, err
	}
	var changes []*dw.SlackOutgoingMessage
	maxPart, notified := -1, false
	for _, part := range j.SlackOutgoingMessages {
		maxPart = max(maxPart, part.SlackMessageIndex)
		notified = notified || part.SlackMessageKind == gateway.DeliveryFailureNotice
		if part.Id == d.Id || !gateway.ResponseDelivery(part.SlackMessageKind) || part.SlackDeliveryState == "delivered" || part.SlackDeliveryState == "abandoned" || part.SlackDeliveryState == "skipped" {
			continue
		}
		if shortened && part.SlackMessageIndex <= d.SlackMessageIndex {
			continue
		}
		patch := &dw.SlackOutgoingMessage{}
		patch.SetId(part.Id)
		patch.SetSlackDeliveryState("skipped")
		patch.SetSlackDeliveryNextAttemptAt(nil)
		patch.SetUpdatedAt(now)
		changes = append(changes, patch)
	}
	if shortened || notified {
		return changes, nil
	}
	if notice == nil || notice.Text == "" {
		fallback := gateway.RenderText("The response could not be delivered to this thread. Open the conversation in the agent application to view the full response.")[0]
		notice = &fallback
	}
	changes = append(changes, &dw.SlackOutgoingMessage{JobId: d.JobId, SlackMessageIndex: maxPart + 1, SlackMessageKind: gateway.DeliveryFailureNotice,
		SlackMessageText: &notice.Text, SlackMessageFormat: string(notice.Format), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now})
	return changes, nil
}

func (x *execution) recoverDeliveries(ctx context.Context, deliveries []*dr.SlackOutgoingMessage, now time.Time) error {
	var changes []*dw.SlackOutgoingMessage
	var affected []*dr.SlackOutgoingMessage
	for _, d := range deliveries {
		if d.SlackDeliveryState == "delivery_unknown" && d.SlackDeliveryAttempts >= gateway.MaxDeliveryAttempts {
			// The regular delivery owner finalizes this row without posting,
			// supplying the backend's existing browser link when available.
			continue
		}
		row := &dw.SlackOutgoingMessage{}
		row.SetId(d.Id)
		row.SetUpdatedAt(now)
		row.SetSlackDeliveryState("delivery_unknown")
		row.SetSlackDeliveryNextAttemptAt(nil)
		if a := attemptFor(d, d.SlackDeliveryAttempts); a != nil && a.Outcome == string(gateway.DeliveryOutcomeStarted) {
			r := gateway.DeliveryResult{Outcome: gateway.DeliveryOutcomeUnknown, Code: "interrupted", Category: "unknown"}
			row.SetDeliveryAttempts([]*dw.SlackDeliveryAttempt{completeAttempt(d, a, r, now)})
		}
		if d.SlackDeliveryAttempts < gateway.MaxDeliveryAttempts {
			failureAt := now
			if d.SlackDeliveryState == "delivery_unknown" {
				failureAt = d.UpdatedAt
			}
			retry := failureAt.Add(gateway.DeliveryRetryDelay(d.SlackDeliveryAttempts))
			if d.SlackDeliveryNextAttemptAt != nil && d.SlackDeliveryNextAttemptAt.After(retry) {
				retry = *d.SlackDeliveryNextAttemptAt
			}
			row.SetSlackDeliveryState("pending")
			row.SetSlackDeliveryNextAttemptAt(timePointer(retry))
		}
		changes = append(changes, row)
		affected = append(affected, d)
	}
	if len(changes) == 0 {
		return nil
	}
	if err := x.writeDeliveries(ctx, changes); err != nil {
		return err
	}
	for _, d := range affected {
		if d.GatewayJob == nil || !gateway.JobKind(d.GatewayJob.GatewayJobKind).IsAccount() {
			x.affectProgress(deliveryThread(d))
		}
	}
	return nil
}
