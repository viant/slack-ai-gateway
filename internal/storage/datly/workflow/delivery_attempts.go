package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math"
	"regexp"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/viant/slack-ai-gateway/internal/buildinfo"
	dr "github.com/viant/slack-ai-gateway/internal/datly/deliveries/read"
	dw "github.com/viant/slack-ai-gateway/internal/datly/deliveries/write"
	jr "github.com/viant/slack-ai-gateway/internal/datly/read"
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

func startDeliveryAttempt(d *dr.SlackOutgoingMessage, number int, now time.Time) *dw.SlackDeliveryAttempt {
	text := deref(d.SlackMessageText)
	digest := sha256.Sum256([]byte(text))
	operation, limit := "chat.postMessage", gateway.MaxDeliveryAttempts
	characters, bytes := utf8.RuneCountInString(text), int64(len(text))
	hash, version := hex.EncodeToString(digest[:]), buildinfo.Version()
	return &dw.SlackDeliveryAttempt{OutgoingMessageId: d.Id, AttemptNumber: number, StartedAt: now,
		Outcome: string(gateway.DeliveryOutcomeStarted), Operation: &operation, MaxAttempts: &limit,
		PayloadKind: &d.SlackMessageKind, PayloadFormat: &d.SlackMessageFormat,
		PayloadCharacters: &characters, PayloadBytes: &bytes, PayloadSha256: &hash, ApplicationVersion: &version}
}

// Typed observations are redacted by the shared diagnostic contract. Arbitrary
// caller text in DeliveryResult.Details never enters durable history.
func deliveryDetails(d *dr.SlackOutgoingMessage, r gateway.DeliveryResult) *string {
	diagnostic := gateway.DeliveryResultDiagnostics(r)
	// Recovery describes the committed action, not merely a caller proposal.
	diagnostic.Recovery = nil
	if r.Replacement != nil && r.Replacement.Mode == gateway.ReplacementShorten && diagnostic.Shortening == nil {
		diagnostic.Shortening = &gateway.DeliveryShorteningDiagnostics{
			FromCharacters: utf8.RuneCountInString(deref(d.SlackMessageText)),
			ToCharacters:   utf8.RuneCountInString(r.Replacement.Parts[0].Text),
		}
	}
	if r.Replacement.Expands() {
		diagnostic.Shortening = nil
		diagnostic.Recovery = gateway.RecoveryDiagnostics(gateway.SlackOutgoingMessage{
			ID: int64(d.Id), ParentOutgoingMessageID: int64(deref(d.ParentOutgoingMessageId)),
			MarkdownSplitDepth: d.MarkdownSplitDepth, Part: d.SlackMessageIndex,
		}, r.Replacement)
	}
	encoded := gateway.DeliveryDiagnosticsJSON(*diagnostic)
	return &encoded
}

func completeAttempt(d *dr.SlackOutgoingMessage, a *dr.SlackDeliveryAttempt, r gateway.DeliveryResult, now time.Time, decision string, retry *time.Time) *dw.SlackDeliveryAttempt {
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
	patch.SetStage(optionalDeliveryCode(r.Stage, 64))
	patch.SetErrorOrigin(optionalDeliveryCode(r.ErrorOrigin, 32))
	patch.SetDecision(optionalDeliveryCode(decision, 64))
	patch.SetNextAttemptAt(retry)
	patch.SetRetryAfterMs(nil)
	if r.RetryAfterMS != nil && *r.RetryAfterMS >= 0 {
		value := *r.RetryAfterMS
		patch.SetRetryAfterMs(&value)
	}
	patch.SetSlackRequestId(optionalDeliveryCode(r.SlackRequestID, 255))
	return patch
}

func optionalDeliveryCode(value string, limit int) *string {
	value = safeDeliveryCode(value, limit)
	if value == "" {
		return nil
	}
	return &value
}

func legacyDeliveryReceipt(d *dr.SlackOutgoingMessage, in *Input, now time.Time) *dw.SlackDeliveryAttempt {
	a := attemptFor(d, d.SlackDeliveryAttempts)
	if a == nil || a.Outcome != string(gateway.DeliveryOutcomeStarted) {
		return nil
	}
	r := gateway.DeliveryResult{Outcome: gateway.DeliveryOutcomeUnknown, Stage: "legacy_receipt"}
	decision := "unknown"
	var retry *time.Time
	switch in.Action {
	case "delivered":
		r.Outcome, r.SlackTS = gateway.DeliveryOutcomeDelivered, in.Text
		decision = "delivered"
	case "retry_delivery":
		r.Outcome = gateway.DeliveryOutcomeNotSent
		decision, retry = "retry", timePointer(in.At)
	case "fail_delivery":
		r.Outcome = gateway.DeliveryOutcomeRejected
		decision = "failed"
	case "delivery_unknown":
	default:
		return nil
	}
	return completeAttempt(d, a, r, now, decision, retry)
}

func sameDeliveryReceipt(a *dr.SlackDeliveryAttempt, r gateway.DeliveryResult) bool {
	return a != nil && a.FinishedAt != nil && a.Outcome == string(r.Outcome) && a.SlackMessageId == r.SlackTS &&
		a.ErrorCode == safeDeliveryCode(r.Code, 255) && a.ErrorCategory == safeDeliveryCode(r.Category, 128)
}

func validReplacement(d *dr.SlackOutgoingMessage, r gateway.DeliveryResult) bool {
	if r.Replacement == nil || r.Outcome != gateway.DeliveryOutcomeRejected || !gateway.ResponseDelivery(d.SlackMessageKind) {
		return false
	}
	parts := r.Replacement.Parts
	switch r.Replacement.Mode {
	case gateway.ReplacementShorten:
		return len(parts) == 1 && (r.Code == "msg_too_long" || r.Code == "msg_blocks_too_long") &&
			d.SlackDeliveryAttempts < gateway.MaxDeliveryAttempts && string(parts[0].Format) == d.SlackMessageFormat &&
			utf8.RuneCountInString(parts[0].Text) > 0 && utf8.RuneCountInString(parts[0].Text) < utf8.RuneCountInString(deref(d.SlackMessageText))
	case gateway.ReplacementMarkdownSplit:
		if d.SlackMessageFormat != string(gateway.ReplyMarkdown) || !gateway.MarkdownRejection(r.Code) ||
			d.MarkdownSplitDepth < 0 || d.MarkdownSplitDepth >= r.Replacement.MaxSplitDepth {
			return false
		}
		expected, ok := gateway.SplitMarkdown(deref(d.SlackMessageText))
		if !ok || len(parts) != len(expected) {
			return false
		}
		for i, part := range parts {
			if part != expected[i] {
				return false
			}
		}
		return true
	case gateway.ReplacementPlainFallback:
		if d.SlackMessageFormat != string(gateway.ReplyMarkdown) || !gateway.MarkdownRejection(r.Code) {
			return false
		}
		expected := gateway.RenderText(deref(d.SlackMessageText))
		if len(parts) != len(expected) {
			return false
		}
		for i, part := range parts {
			if part != expected[i] {
				return false
			}
		}
		return len(parts) > 0
	}
	return false
}

// Retain the rejected source and append its lossless replacement immediately
// after its logical position. Descending patch order avoids transient
// conflicts with UNIQUE(job_id,slack_message_index); the caller's native
// transaction owns all shifts, insertions and the observed rejection receipt.
// The native writer reserves new IDs before applying the batch updates.
func (x *execution) expandReplacementDelivery(ctx context.Context, d *dr.SlackOutgoingMessage, parts []gateway.ReplyPart, now time.Time) ([]*dw.SlackOutgoingMessage, error) {
	j, err := x.publicationJob(ctx, int64(d.JobId), true)
	if err != nil {
		return nil, err
	}
	var later []*jr.SlackOutgoingMessage
	maxPart := d.SlackMessageIndex
	for _, part := range j.SlackOutgoingMessages {
		maxPart = max(maxPart, part.SlackMessageIndex)
		if part.SlackMessageIndex <= d.SlackMessageIndex {
			continue
		}
		if gateway.ResponseDelivery(part.SlackMessageKind) && part.SlackDeliveryState != "skipped" && part.SlackDeliveryState != "abandoned" &&
			(part.SlackDeliveryAttempts != 0 || part.SlackDeliveryState != "pending") {
			return nil, gateway.ErrConflict
		}
		if part.SlackMessageIndex > math.MaxInt32-len(parts) {
			return nil, gateway.ErrConflict
		}
		later = append(later, part)
	}
	// The native MySQL allocator reserves IDs by a transient INSERT before
	// applying updates. Its first candidate must not collide with the current
	// UNIQUE(job,index) values. Stage children above the shifted suffix, then
	// move them to their final positions in the same owning transaction.
	if maxPart > math.MaxInt32-2*len(parts) {
		return nil, gateway.ErrConflict
	}
	temporaryStart := maxPart + len(parts) + 1
	sort.Slice(later, func(i, j int) bool { return later[i].SlackMessageIndex > later[j].SlackMessageIndex })
	result := make([]*dw.SlackOutgoingMessage, 0, len(later)+len(parts))
	for _, part := range later {
		patch := &dw.SlackOutgoingMessage{}
		patch.SetId(part.Id)
		patch.SetSlackMessageIndex(part.SlackMessageIndex + len(parts))
		patch.SetUpdatedAt(now)
		result = append(result, patch)
	}
	for i, part := range parts {
		value, parent := part.Text, d.Id
		depth := d.MarkdownSplitDepth
		if part.Format == gateway.ReplyMarkdown {
			depth++
		}
		result = append(result, &dw.SlackOutgoingMessage{JobId: d.JobId, SlackMessageIndex: temporaryStart + i, SlackMessageKind: gateway.DeliveryResponse,
			ParentOutgoingMessageId: &parent, MarkdownSplitDepth: depth,
			SlackMessageText: &value, SlackMessageFormat: string(part.Format), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now})
	}
	return result, nil
}

// Every source/tail row now lies below the staged children. Re-read through the
// native graph to obtain their allocated IDs, and move those existing rows into
// the vacant interval immediately after the skipped source.
func (x *execution) positionReplacementDelivery(ctx context.Context, d *dr.SlackOutgoingMessage, parts []gateway.ReplyPart, now time.Time) error {
	count := len(parts)
	j, err := x.publicationJob(ctx, int64(d.JobId), true)
	if err != nil {
		return err
	}
	rows := append([]*jr.SlackOutgoingMessage(nil), j.SlackOutgoingMessages...)
	sort.Slice(rows, func(i, j int) bool { return rows[i].SlackMessageIndex > rows[j].SlackMessageIndex })
	if len(rows) < count {
		return gateway.ErrConflict
	}
	patches := make([]*dw.SlackOutgoingMessage, 0, count)
	// expandReplacementDelivery deliberately stages the new children as the final N
	// rows, above every shifted existing index, including technical notices.
	for i := count - 1; i >= 0; i-- {
		child := rows[i]
		part := parts[count-1-i]
		expectedDepth := d.MarkdownSplitDepth
		if part.Format == gateway.ReplyMarkdown {
			expectedDepth++
		}
		if child.SlackMessageKind != gateway.DeliveryResponse || child.SlackMessageFormat != string(part.Format) ||
			deref(child.ParentOutgoingMessageId) != d.Id || child.MarkdownSplitDepth != expectedDepth ||
			child.SlackDeliveryState != "pending" || child.SlackDeliveryAttempts != 0 {
			return gateway.ErrConflict
		}
		patch := &dw.SlackOutgoingMessage{}
		patch.SetId(child.Id)
		patch.SetSlackMessageIndex(d.SlackMessageIndex + count - i)
		patch.SetUpdatedAt(now)
		patches = append(patches, patch)
	}
	return x.writeDeliveries(ctx, patches)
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
	if s.FinalizeOnly || !validReplacement(d, r) {
		r.Replacement = nil
	}
	row := &dw.SlackOutgoingMessage{}
	row.SetId(d.Id)
	row.SetUpdatedAt(now)
	row.SetSlackDeliveryNextAttemptAt(nil)
	permanent := r.Outcome == gateway.DeliveryOutcomeNotSent && (r.Code == "policy_denied" || r.Permanent) ||
		r.Outcome == gateway.DeliveryOutcomeRejected && r.Replacement == nil && r.RateLimitedUntil.IsZero() && r.Category != "rate_limited" && r.Category != "slack_auth_rejected"
	final := s.FinalizeOnly || d.SlackDeliveryAttempts >= gateway.MaxDeliveryAttempts || permanent
	var extra []*dw.SlackOutgoingMessage
	decision := "delivered"
	var next *time.Time
	switch {
	case r.Outcome == gateway.DeliveryOutcomeDelivered:
		row.SetSlackDeliveryState("delivered")
		row.SetSlackMessageId(r.SlackTS)
	case r.Replacement.Expands():
		decision = string(r.Replacement.Mode)
		row.SetSlackDeliveryState("skipped")
		var err error
		extra, err = x.expandReplacementDelivery(ctx, d, r.Replacement.Parts, now)
		if err != nil {
			return err
		}
	case final:
		decision = "abandon"
		row.SetSlackDeliveryState("abandoned")
		var err error
		extra, err = x.endDeliveryResponse(ctx, d, r.FailureNotice, false, now)
		if err != nil {
			return err
		}
	default:
		decision = "retry"
		row.SetSlackDeliveryState("pending")
		retry := now.Add(gateway.DeliveryRetryDelay(d.SlackDeliveryAttempts))
		if r.RateLimitedUntil.After(retry) {
			retry = r.RateLimitedUntil
		}
		next = timePointer(retry)
		row.SetSlackDeliveryNextAttemptAt(next)
		if r.Replacement != nil {
			decision = "shorten_then_retry"
			row.SetSlackMessageText(&r.Replacement.Parts[0].Text)
			row.SetSlackMessageKind(gateway.DeliveryResponseTruncated)
			var err error
			extra, err = x.endDeliveryResponse(ctx, d, nil, true, now)
			if err != nil {
				return err
			}
		}
	}
	if !s.FinalizeOnly {
		row.SetDeliveryAttempts([]*dw.SlackDeliveryAttempt{completeAttempt(d, a, r, now, decision, next)})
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
	if r.Replacement.Expands() {
		if err := x.positionReplacementDelivery(ctx, d, r.Replacement.Parts, now); err != nil {
			return err
		}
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
		// An exhausted interrupted claim awaits the existing local finalizer;
		// recovery has not yet performed abandonment or sent a failure notice.
		decision := "finalize"
		var next *time.Time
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
			decision, next = "retry", timePointer(retry)
			row.SetSlackDeliveryNextAttemptAt(next)
		}
		if a := attemptFor(d, d.SlackDeliveryAttempts); a != nil && a.Outcome == string(gateway.DeliveryOutcomeStarted) {
			r := gateway.DeliveryResult{Outcome: gateway.DeliveryOutcomeUnknown, Code: "interrupted", Category: "unknown", Stage: "recovery", ErrorOrigin: "recovery"}
			row.SetDeliveryAttempts([]*dw.SlackDeliveryAttempt{completeAttempt(d, a, r, now, decision, next)})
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
