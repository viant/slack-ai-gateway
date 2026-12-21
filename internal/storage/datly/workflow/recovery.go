package workflow

import (
	"context"
	"time"

	br "github.com/viant/slack-ai-gateway/internal/datly/bindings/read"
	dr "github.com/viant/slack-ai-gateway/internal/datly/deliveries/read"
	jr "github.com/viant/slack-ai-gateway/internal/datly/read"
	sr "github.com/viant/slack-ai-gateway/internal/datly/sessions/read"
	sw "github.com/viant/slack-ai-gateway/internal/datly/sessions/write"
	jw "github.com/viant/slack-ai-gateway/internal/datly/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

// Recover is invoked once before workers/intake start, with exclusive database
// ownership. External operations are reconciled or quarantined, never replayed.
func (x *execution) recover(ctx context.Context, _ *Input, out *Output) error {
	now := timestamp(time.Now())
	for _, state := range []string{"creating", "needs_review"} {
		bq := &br.Input{}
		bq.SetState(state)
		bindings, err := x.readBindings(ctx, bq, true)
		if err != nil {
			return err
		}
		if err := x.closeBindings(ctx, bindings, now); err != nil {
			return err
		}
	}
	jq := &jr.Input{}
	jq.SetMode("recover")
	jobs, err := x.readJobs(ctx, jq, true)
	if err != nil {
		return err
	}
	type closure struct {
		job    *jr.GatewayJob
		reason string
	}
	closures := map[gateway.PhysicalThreadKey]closure{}
	for _, j := range jobs {
		if gateway.JobKind(j.GatewayJobKind).IsAccount() {
			continue
		}
		reason := ""
		switch {
		case j.GatewayExecutionState == "needs_review":
			reason = j.GatewayExecutionReason
			if reason == "" {
				reason = "interrupted_external_operation"
			}
		case j.ConversationBinding != nil && j.ConversationBinding.GatewayBindingState == "closed":
			reason = "interrupted_external_operation"
		case j.GatewayExecutionState == "querying" && j.BackendSubmissionStartedAt == nil:
			reason = "interrupted_external_operation"
		}
		if reason != "" {
			key := gateway.PhysicalThreadKey{AppID: j.SlackAppId, WorkspaceID: j.SlackWorkspaceId, ChannelID: j.SlackChannelId, RootTS: j.SlackThreadRootMessageId}
			if _, exists := closures[key]; !exists {
				closures[key] = closure{j, reason}
			}
		}
	}
	for _, c := range closures {
		if err := x.closeJobThread(ctx, c.job, c.reason, now, out); err != nil {
			return err
		}
	}
	updates := make([]*jw.GatewayJob, 0, len(jobs))
	for _, j := range jobs {
		key := gateway.PhysicalThreadKey{AppID: j.SlackAppId, WorkspaceID: j.SlackWorkspaceId, ChannelID: j.SlackChannelId, RootTS: j.SlackThreadRootMessageId}
		if _, closed := closures[key]; closed && !gateway.JobKind(j.GatewayJobKind).IsAccount() {
			continue
		}
		if j.BackendSubmissionStartedAt == nil && !gateway.JobKind(j.GatewayJobKind).IsAccount() {
			reason := ""
			for _, a := range j.GatewayJobAttachments {
				if a == nil {
					reason = "attachment_metadata_missing"
					break
				}
				switch a.UploadState {
				case "pending", "uploaded":
				case "uploading", "uncertain":
					reason = "attachment_upload_uncertain"
				case "failed":
					if gateway.AttachmentNotice(a.UploadReason) != "" {
						reason = a.UploadReason
					} else {
						reason = "attachment_upload_failed"
					}
				default:
					reason = "attachment_metadata_missing"
				}
				if reason != "" {
					break
				}
			}
			if reason != "" {
				if err := x.rejectAttachmentJob(ctx, j, reason); err != nil {
					return err
				}
				continue
			}
		}
		r := jobUpdate(j)
		for _, e := range j.GatewayElicitations {
			if e != nil && (e.ElicitationState == "sending" || e.ElicitationState == "staged") {
				patch := &jw.GatewayElicitation{}
				patch.SetId(e.Id)
				patch.SetElicitationState("pending")
				patch.SetClaimCount(e.ClaimCount + 1)
				patch.SetNextAttemptAt(timePointer(now))
				if e.Attempts >= gateway.MaxElicitationAttempts {
					patch.SetElicitationState("uncertain")
					patch.SetLastError("response_unconfirmed")
					patch.SetNextAttemptAt(nil)
				}
				patch.SetUpdatedAt(now)
				r.GatewayElicitations = append(r.GatewayElicitations, patch)
			}
		}
		if len(r.GatewayElicitations) != 0 {
			r.SetGatewayElicitations(r.GatewayElicitations)
		}
		if j.BackendSubmissionStartedAt != nil {
			r.SetGatewayExecutionState("querying")
			r.SetBackendPollReady(1)
		} else if j.GatewayExecutionState == "processing" {
			r.SetGatewayExecutionState("pending")
		}
		updates = append(updates, r)
	}
	if len(updates) > 0 {
		if err = x.writeJobs(ctx, updates); err != nil {
			return err
		}
		for _, j := range jobs {
			key := gateway.PhysicalThreadKey{AppID: j.SlackAppId, WorkspaceID: j.SlackWorkspaceId, ChannelID: j.SlackChannelId, RootTS: j.SlackThreadRootMessageId}
			if _, closed := closures[key]; !closed || gateway.JobKind(j.GatewayJobKind).IsAccount() {
				x.affectJob(j)
			}
		}
	}
	dq := &dr.Input{}
	dq.SetMode("recover")
	deliveries, err := x.readDeliveries(ctx, dq, true)
	if err != nil {
		return err
	}
	if err := x.recoverDeliveries(ctx, deliveries, now); err != nil {
		return err
	}
	jq = &jr.Input{}
	jq.SetMode("recover_status")
	jobs, err = x.readJobs(ctx, jq, true)
	if err != nil {
		return err
	}
	updates = nil
	for _, j := range jobs {
		p := projectMessageStatus(j, now)
		if j.SlackProgressState == "settled" {
			// Upgrade the exact pause left by plan 038 only when the native
			// delivery predicate now confirms a real earlier-response blocker.
			if !p.DeliveryBlocked || p.Phase != "delivery_uncertain" {
				continue
			}
			r := statusPatch(j.Id)
			r.SetSlackProgressState("ready")
			r.SetSlackProgressPhase(p.Phase)
			r.SetSlackProgressRevision(j.SlackProgressRevision + 1)
			r.SetSlackProgressReason("delivery_status_blocked")
			r.SetSlackProgressNextAttemptAt(nil)
			r.SetSlackProgressRefreshAt(nil)
			r.SetGatewayStatusUpdatedAt(now)
			updates = append(updates, r)
			continue
		}
		r := statusPatch(j.Id)
		state := "ready"
		reason := "interrupted_status_operation"
		if j.SlackProgressMessageId == "" {
			state = "delivery_unknown"
		}
		if p.FinalDeliveryStatus() && j.SlackProgressPhase == p.Phase {
			state, reason = "failed", gateway.DeliveryStatusFinalPrefix+"interrupted"
			r.SetSlackProgressRefreshAt(nil)
		}
		r.SetSlackProgressState(state)
		r.SetSlackProgressReason(reason)
		r.SetSlackProgressNextAttemptAt(nil)
		r.SetGatewayStatusUpdatedAt(now)
		updates = append(updates, r)
	}
	if len(updates) > 0 {
		if err = x.writeJobs(ctx, updates); err != nil {
			return err
		}
	}
	sq := &sr.Input{}
	sq.SetMode("recover")
	sessions, err := x.readSessions(ctx, sq, true)
	if err != nil {
		return err
	}
	schanges := make([]*sw.SlackAgentSessionPublication, 0, len(sessions))
	for _, s := range sessions {
		x.affectProgress(gateway.PhysicalThreadKey{AppID: s.SlackAppId, WorkspaceID: s.SlackWorkspaceId, ChannelID: s.SlackChannelId, RootTS: s.SlackThreadRootMessageId})
		if s.SlackPublicationState != "sending" {
			continue
		}
		r := &sw.SlackAgentSessionPublication{}
		r.SetId(s.Id)
		r.SetSlackPublicationState("ready")
		r.SetSlackPublicationReason("interrupted_status_operation")
		retryAt := timestamp(now.Add(gateway.StatusRetry))
		for _, scheduled := range []*time.Time{s.SlackPublicationNextAttemptAt, s.SlackPublicationRateLimitedUntil} {
			if scheduled != nil && scheduled.After(retryAt) {
				retryAt = *scheduled
			}
		}
		r.SetSlackPublicationNextAttemptAt(timePointer(retryAt))
		r.SetUpdatedAt(now)
		schanges = append(schanges, r)
	}
	if len(schanges) > 0 {
		return x.writeSessions(ctx, schanges)
	}
	return nil
}
