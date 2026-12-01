package workflow

import (
	"context"
	"time"

	jr "github.com/viant/slack-ai-gateway/internal/datly/read"
	jw "github.com/viant/slack-ai-gateway/internal/datly/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

// resetUnsentQuery consumes evidence from the current fresh Query invocation.
// Neither absent backend observations nor an unknown historical result can
// produce that evidence. The root workflow owns this write and the subsequent
// terminal disposition/notice in one transaction.
func (x *execution) resetUnsentQuery(ctx context.Context, j *jr.GatewayJob, proof *gateway.QueryNotSentProof) error {
	b := j.ConversationBinding
	if proof == nil || proof.JobID != int64(j.Id) || proof.GatewayRequestID == "" || proof.GatewayRequestID != j.GatewayRequestId ||
		proof.ClaimCount <= 0 || proof.ClaimCount != j.GatewayExecutionClaimCount || accountJob(j) ||
		(j.GatewayExecutionState != "processing" && j.GatewayExecutionState != "querying") ||
		j.BackendSubmissionStartedAt == nil || j.BackendObservedAt != nil || j.BackendObservedState != "" ||
		x.identity == nil || proof.WorkspaceID != x.identity.WorkspaceID ||
		proof.ThreadKey != (gateway.ThreadKey{WorkspaceID: j.SlackWorkspaceId, ChannelID: j.SlackChannelId, RootTS: j.SlackThreadRootMessageId}) ||
		b == nil || proof.ConversationBindingID <= 0 || proof.ConversationBindingID != int64(b.Id) ||
		b.Id != deref(j.ConversationBindingId) || b.IntegrationId != j.IntegrationId ||
		b.SlackChannelId != j.SlackChannelId || b.SlackThreadRootMessageId != j.SlackThreadRootMessageId ||
		b.GatewayBindingState != "ready" || b.ClosedAt != nil || b.BackendConversationId == nil ||
		proof.ConversationID == "" || proof.ConversationID != deref(b.BackendConversationId) ||
		proof.Decision != (gateway.Decision{Mode: b.GatewayAccessMode, PrincipalID: b.BackendPrincipalId, OwnerID: b.GatewayBindingOwnerId}) {
		return gateway.ErrConflict
	}
	row := jobUpdate(j)
	row.SetBackendSubmissionStartedAt(nil)
	row.SetBackendNextPollAt(nil)
	row.SetBackendPollReady(0)
	row.SetBackendPollAttempts(0)
	row.SetBackendObservationUncertainSince(nil)
	now := timestamp(time.Now())
	var notices []*jw.SlackOutgoingMessage
	for _, notice := range j.SlackOutgoingMessages {
		if notice.SlackMessageKind == gateway.DeliveryAuthenticationNotice && notice.SlackDeliveryState == "pending" {
			retired := &jw.SlackOutgoingMessage{}
			retired.SetId(notice.Id)
			retired.SetSlackDeliveryState("failed")
			retired.SetUpdatedAt(now)
			notices = append(notices, retired)
		}
	}
	if len(notices) > 0 {
		row.SetSlackOutgoingMessages(notices)
	}
	if err := x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	// Existing authentication branches must see the same invocation-local
	// projection, especially when a ready login callback won before issuance.
	j.BackendSubmissionStartedAt, j.BackendNextPollAt, j.BackendObservationUncertainSince = nil, nil, nil
	j.BackendPollReady, j.BackendPollAttempts = 0, 0
	for _, notice := range j.SlackOutgoingMessages {
		if notice.SlackMessageKind == gateway.DeliveryAuthenticationNotice && notice.SlackDeliveryState == "pending" {
			notice.SlackDeliveryState = "failed"
		}
	}
	return nil
}

func (x *execution) rejectUnsubmittedQuery(ctx context.Context, j *jr.GatewayJob, proof *gateway.QueryNotSentProof, reason string) error {
	if !localBackendFailure(reason) && reason != "policy_denied" {
		return gateway.ErrConflict
	}
	if err := x.resetUnsentQuery(ctx, j, proof); err != nil {
		return err
	}
	now := timestamp(time.Now())
	row := jobUpdate(j)
	if localBackendFailure(reason) {
		closeUnstarted(row, reason, now)
	} else {
		row.SetGatewayExecutionState("rejected")
		row.SetGatewayExecutionReason(reason)
		row.SetGatewayExecutionFinishedAt(&now)
		row.SetGatewayStatusUpdatedAt(now)
	}
	row.SetGatewayExecutionOutcome("not_submitted")
	if err := x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	x.affectJob(j)
	return x.touchBinding(ctx, deref(j.ConversationBindingId), now)
}
