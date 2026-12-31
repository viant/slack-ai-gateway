package workflow

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	br "github.com/viant/slack-ai-gateway/internal/datly/bindings/read"
	bw "github.com/viant/slack-ai-gateway/internal/datly/bindings/write"
	workread "github.com/viant/slack-ai-gateway/internal/datly/operations/work"
	jr "github.com/viant/slack-ai-gateway/internal/datly/read"
	er "github.com/viant/slack-ai-gateway/internal/datly/read/event"
	sr "github.com/viant/slack-ai-gateway/internal/datly/sessions/read"
	sw "github.com/viant/slack-ai-gateway/internal/datly/sessions/write"
	jw "github.com/viant/slack-ai-gateway/internal/datly/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func (x *execution) enqueue(ctx context.Context, in *Input, out *Output) error {
	m := in.Message
	if x.identity == nil || m.AppID != x.identity.AppID || m.WorkspaceID != x.identity.WorkspaceID {
		return gateway.ErrConflict
	}
	if x.thread != nil && m.PhysicalThread() != *x.thread {
		return gateway.ErrConflict
	}
	if m.AppID == "" || m.EventID == "" || m.WorkspaceID == "" || m.ChannelID == "" || m.RootTS == "" || m.AuthorID == "" || m.MessageTS == "" {
		return fmt.Errorf("incomplete event")
	}
	exists, err := x.eventExists(ctx, m.EventID)
	if err != nil {
		return err
	}
	if exists {
		out.Duplicate = true
		return nil
	}
	requestID := in.GatewayRequestID
	if requestID == "" {
		var token [16]byte
		if _, err = rand.Read(token[:]); err != nil {
			return err
		}
		requestID = hex.EncodeToString(token[:])
	}
	now := timestamp(time.Now())
	mode := m.StatusMode
	if mode == "" {
		mode = gateway.StatusMessage
	}
	kind := m.JobKind
	if kind == "" {
		kind = gateway.JobPrompt
	}
	if kind != gateway.JobPrompt && !kind.IsAccount() {
		return gateway.ErrConflict
	}
	row := &jw.GatewayJob{GatewayJobKind: string(kind), IntegrationId: int(x.scope), SlackChannelId: m.ChannelID, SlackThreadRootMessageId: m.RootTS, SlackEventId: m.EventID, SlackPromptAuthorId: m.AuthorID, SlackPromptMessageId: m.MessageTS, PromptText: &m.Text, PromptHasAttachments: boolInt(m.HasAttachments || len(m.Files) != 0), GatewayRequestId: requestID, GatewayExecutionState: "pending", CreatedAt: now, GatewayExecutionUpdatedAt: now, SlackConversationType: string(m.MessageSurface()), SlackProgressState: "ready", SlackProgressMode: string(mode), GatewayStatusUpdatedAt: now}
	for i, f := range m.Files {
		var size *int64
		if f.SizeBytes != nil {
			v := *f.SizeBytes
			size = &v
		}
		row.GatewayJobAttachments = append(row.GatewayJobAttachments, &jw.GatewayJobAttachment{AttachmentIndex: i, SlackFileId: f.ID, FileName: f.Name, MimeType: f.MIMEType, SizeBytes: size, UploadState: "pending", CreatedAt: now, UpdatedAt: now})
	}
	if kind.IsAccount() {
		if m.MessageSurface() != gateway.SurfaceDirectMessage {
			return gateway.ErrConflict
		}
		row.SlackProgressState = "settled"
		if m.BackendReason == gateway.SlackUnavailableReason {
			// Persist the command's local result before ACK. Never perform a
			// delayed login or logout on the user's behalf after recovery.
			notice := gateway.AccountSlackUnavailable
			row.GatewayExecutionState, row.GatewayExecutionReason = "completed", m.BackendReason
			row.GatewayExecutionFinishedAt, row.GatewayExecutionResultText = &now, &notice
			row.SlackOutgoingMessages = []*jw.SlackOutgoingMessage{{SlackMessageIndex: -1, SlackMessageKind: gateway.DeliveryAuthenticationNotice, SlackMessageText: &notice, SlackMessageFormat: string(gateway.ReplyPlain), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now}}
		}
		if err = x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
			return err
		}
		out.Inserted, out.AccountWork = true, true
		return nil
	}
	stale, err := x.staleThread(ctx, m)
	if err != nil {
		return err
	}
	if stale {
		text := gateway.ConversationClosureNotice("conversation_closed", false, "")
		row.GatewayExecutionState = "completed"
		row.GatewayExecutionFinishedAt = timePointer(now)
		row.GatewayExecutionReason = "conversation_closed"
		row.GatewayExecutionResultText = &text
		row.SlackProgressState = "settled"
		row.SlackProgressPhase = "conversation_closed"
		row.SlackOutgoingMessages = []*jw.SlackOutgoingMessage{{SlackMessageIndex: 0, SlackMessageKind: gateway.DeliveryResponse, SlackMessageText: &text, SlackMessageFormat: "plain", SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now}}
	} else if m.BackendReason != "" {
		if !localBackendFailure(m.BackendReason) {
			return gateway.ErrConflict
		}
		closeUnstarted(row, m.BackendReason, now)
		// New graph nodes are full inserts, unlike the sparse patches used by
		// FailUnstarted for existing jobs.
		row.Has = nil
	}
	if err = x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	if row.GatewayExecutionState == "pending" && (mode == gateway.StatusAgentSession || mode == gateway.StatusHybrid) {
		query := &sr.Input{}
		query.SetMode("key")
		query.SetWorkspaceID(m.WorkspaceID)
		query.SetChannelID(m.ChannelID)
		query.SetSlackThreadRootMessageID(m.RootTS)
		publications, e := x.readSessions(ctx, query, true)
		if e != nil {
			return e
		}
		var publication *sw.SlackAgentSessionPublication
		if len(publications) == 0 {
			publication = &sw.SlackAgentSessionPublication{InitialIntegrationId: int(x.scope), SlackChannelId: m.ChannelID, SlackThreadRootMessageId: m.RootTS, LatestStatusJobId: row.Id, StatusSourceJobId: row.Id, SlackInitiatorUserId: m.AuthorID, SlackAgentDesiredStatus: "processing", SlackPublicationRevision: 1, SlackPublicationState: "ready", CreatedAt: now, UpdatedAt: now}
		} else {
			p := publications[0]
			publication = &sw.SlackAgentSessionPublication{}
			publication.SetId(p.Id)
			publication.SetLatestStatusJobId(row.Id)
			publication.SetSlackAgentDesiredStatus("processing")
			publication.SetSlackPublicationRevision(p.SlackPublicationRevision + 1)
			if p.SlackPublicationState != "sending" {
				publication.SetStatusSourceJobId(row.Id)
				publication.SetSlackPublicationState("ready")
			}
			publication.SetSlackPublicationReason("")
			publication.SetUpdatedAt(now)
		}
		if err = x.writeSessions(ctx, []*sw.SlackAgentSessionPublication{publication}); err != nil {
			return err
		}
	}
	if !stale {
		q := &br.Input{}
		q.SetWorkspaceID(m.WorkspaceID)
		q.SetChannelID(m.ChannelID)
		q.SetSlackThreadRootMessageID(m.RootTS)
		bindings, err := x.readBindings(ctx, q, true)
		if err != nil {
			return err
		}
		if len(bindings) == 1 {
			if err := x.updateBindingActivity(ctx, bindings[0], now); err != nil {
				return err
			}
		}
	}
	out.Inserted = true
	x.affectProgress(gateway.PhysicalThreadKey{AppID: m.AppID, WorkspaceID: m.WorkspaceID, ChannelID: m.ChannelID, RootTS: m.RootTS})
	return nil
}

func (x *execution) jobs(ctx context.Context, in *Input, out *Output) error {
	if in.Action == "claim_job" || in.Action == "claim_account_job" {
		q := &jr.Input{}
		q.SetMode("claim")
		if in.Action == "claim_account_job" {
			q.SetMode("claim_account")
			out.AccountWork = true
		}
		q.SetNow(timestamp(time.Now()))
		rows, e := x.readJobs(ctx, q, true)
		if e != nil || len(rows) == 0 {
			return e
		}
		j := rows[0]
		if j.GatewayExecutionState != "pending" && (j.GatewayExecutionState != "querying" || j.BackendPollReady != 1) {
			return nil
		}
		// A blocked integration may only settle a submitted query whose
		// uncertainty deadline has elapsed. The claim reader still enforces
		// backend_next_poll_at, including a longer Slack Retry-After.
		if in.Action == "claim_job" && !in.At.IsZero() && (j.GatewayExecutionState != "querying" ||
			j.BackendSubmissionStartedAt == nil || j.BackendObservationUncertainSince == nil ||
			j.BackendObservationUncertainSince.After(in.At)) {
			return nil
		}
		row := jobUpdate(j)
		if in.Action == "claim_job" && j.GatewayExecutionState == "pending" && j.BackendNextPollAt != nil && j.BackendSubmissionStartedAt == nil {
			// A previous gateway version deferred unsubmitted prompts on a
			// Slack timeout. A persisted timer is not consent to replay one.
			closeUnstarted(row, gateway.SlackUnavailableReason, timestamp(time.Now()))
			x.affectJob(j)
			return x.writeJobs(ctx, []*jw.GatewayJob{row})
		}
		row.SetGatewayExecutionState("processing")
		row.SetBackendPollReady(0)
		row.SetGatewayExecutionClaimCount(j.GatewayExecutionClaimCount + 1)
		if e = x.writeJobs(ctx, []*jw.GatewayJob{row}); e != nil {
			return e
		}
		x.affectJob(j)
		out.GatewayJob = jobValue(j)
		out.GatewayJob.State = "processing"
		out.GatewayJob.ClaimCount = j.GatewayExecutionClaimCount + 1
		return nil
	}
	j, err := x.job(ctx, in.ID, true)
	if err != nil {
		return err
	}
	if j.ConversationBinding != nil && j.ConversationBinding.RetentionDeleteStartedAt != nil {
		return gateway.ErrThreadRetiring
	}
	if in.QueryNotSent != nil {
		if in.Action != "reject" {
			return gateway.ErrConflict
		}
		return x.rejectUnsubmittedQuery(ctx, j, in.QueryNotSent, in.Text)
	}
	if accountJob(j) {
		if in.Action != "reject" || in.Text != "policy_denied" {
			return gateway.ErrConflict
		}
		out.AccountWork = true
		if finishedJob(j) {
			return nil
		}
		if j.GatewayExecutionState != "processing" || j.BackendSubmissionStartedAt != nil || j.ConversationBindingId != nil {
			return gateway.ErrConflict
		}
		row := jobUpdate(j)
		row.SetGatewayExecutionState("rejected")
		row.SetGatewayExecutionReason(in.Text)
		row.SetGatewayExecutionFinishedAt(timePointer(time.Now()))
		return x.writeJobs(ctx, []*jw.GatewayJob{row})
	}
	if j.GatewayExecutionState == "completed" && localBackendFailure(j.GatewayExecutionReason) {
		return gateway.ErrBackendUnavailable
	}
	if gateway.ConversationClosed(j.GatewayExecutionReason) {
		switch in.Action {
		case "bind_job", "begin_query":
			// An admitted preparation may outlive local closure. Reuse the
			// existing no-start disposition; never authorize another query.
			return gateway.ErrBackendUnavailable
		case "complete":
			if j.BackendSubmissionStartedAt != nil && in.GatewayRequestID != j.GatewayRequestId {
				return gateway.ErrConflict
			}
			return nil
		case "schedule_poll", "defer_slack_authorization", "reject":
			return nil
		}
	}
	row := jobUpdate(j)
	switch in.Action {
	case "bind_job":
		return x.bindJob(ctx, in, out, j)
	case "begin_query":
		if j.GatewayExecutionState != "processing" || j.BackendSubmissionStartedAt != nil || j.ConversationBinding == nil || j.ConversationBinding.GatewayBindingState != "ready" || j.ConversationBinding.BackendConversationId == nil || !attachmentQueryReady(j) {
			return gateway.ErrConflict
		}
		row.SetGatewayExecutionState("querying")
		row.SetBackendSubmissionStartedAt(timePointer(time.Now()))
		row.SetBackendPollReady(0)
	case "schedule_poll":
		if (j.GatewayExecutionState != "processing" && j.GatewayExecutionState != "querying") || j.BackendPollReady != 0 || j.BackendSubmissionStartedAt == nil {
			return gateway.ErrConflict
		}
		row.SetGatewayExecutionState("querying")
		row.SetBackendPollReady(1)
		row.SetBackendPollAttempts(j.BackendPollAttempts + 1)
		row.SetBackendNextPollAt(timePointer(in.At))
	case "defer_slack_authorization":
		if j.GatewayExecutionState != "processing" || j.BackendSubmissionStartedAt == nil || in.JobClaim <= 0 || in.JobClaim != j.GatewayExecutionClaimCount || in.At.IsZero() {
			return gateway.ErrConflict
		}
		row.SetGatewayExecutionState("querying")
		row.SetBackendPollReady(1)
		row.SetBackendNextPollAt(timePointer(in.At))
	case "complete":
		if len(in.Parts) == 0 {
			return fmt.Errorf("outbox requires at least one part")
		}
		if (j.GatewayExecutionState != "processing" && j.GatewayExecutionState != "querying") || (j.BackendSubmissionStartedAt != nil && in.GatewayRequestID != j.GatewayRequestId) {
			return gateway.ErrConflict
		}
		parts := make([]*jw.SlackOutgoingMessage, len(in.Parts))
		now := timestamp(time.Now())
		for i, p := range in.Parts {
			if p.Text == "" || (p.Format != gateway.ReplyPlain && p.Format != gateway.ReplyMarkdown) {
				return fmt.Errorf("outbox part requires text and a supported format")
			}
			parts[i] = &jw.SlackOutgoingMessage{JobId: j.Id, SlackMessageIndex: i, SlackMessageKind: gateway.DeliveryResponse, SlackMessageText: &p.Text, SlackMessageFormat: string(p.Format), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now}
		}
		row.SetGatewayExecutionState("completed")
		row.SetGatewayExecutionFinishedAt(timePointer(now))
		row.SetGatewayExecutionResultText(&in.Text)
		for _, notice := range j.SlackOutgoingMessages {
			if notice.SlackMessageKind != gateway.DeliveryElicitationNotice {
				continue
			}
			switch notice.SlackDeliveryState {
			case "pending", "failed", "delivery_unknown":
				patch := &jw.SlackOutgoingMessage{}
				patch.SetId(notice.Id)
				patch.SetSlackDeliveryState("skipped")
				patch.SetSlackDeliveryNextAttemptAt(nil)
				patch.SetUpdatedAt(now)
				parts = append(parts, patch)
			}
		}
		row.SetSlackOutgoingMessages(parts)
		for _, e := range j.GatewayElicitations {
			if e == nil || e.ElicitationState == "resolved" {
				continue
			}
			patch := &jw.GatewayElicitation{}
			patch.SetId(e.Id)
			patch.SetElicitationState("resolved")
			patch.SetClaimCount(e.ClaimCount + 1)
			patch.SetNextAttemptAt(nil)
			patch.SetUpdatedAt(now)
			row.GatewayElicitations = append(row.GatewayElicitations, patch)
		}
		if len(row.GatewayElicitations) != 0 {
			row.SetGatewayElicitations(row.GatewayElicitations)
		}
		if len(in.Protocol) > 0 {
			if j.ConversationBinding == nil {
				return gateway.ErrConflict
			}
			binding := &bw.ConversationBinding{}
			binding.SetId(j.ConversationBinding.Id)
			binding.SetBackendProtocolMessages(string(in.Protocol[0].Messages))
			binding.SetBackendProtocolState(string(in.Protocol[0].State))
			binding.SetUpdatedAt(now)
			if err := x.writeBindings(ctx, []*bw.ConversationBinding{binding}); err != nil {
				return err
			}
		}
	case "reject":
		if in.Text == gateway.CreationNotSubmittedReason {
			now := timestamp(time.Now())
			if err := x.releaseUnsentCreation(ctx, j, now); err != nil {
				return err
			}
			closeUnstarted(row, "backend_unavailable", now)
			row.SetGatewayExecutionOutcome("not_submitted")
			break
		}
		if localBackendFailure(in.Text) {
			if (j.GatewayExecutionState != "pending" && j.GatewayExecutionState != "processing") || j.BackendSubmissionStartedAt != nil ||
				(j.ConversationBinding != nil && (j.ConversationBinding.GatewayBindingState == "creating" || j.ConversationBinding.GatewayBindingState == "needs_review")) {
				return gateway.ErrConflict
			}
			closeUnstarted(row, in.Text, timestamp(time.Now()))
			break
		}
		if j.GatewayExecutionState != "processing" {
			return gateway.ErrConflict
		}
		if in.Text == gateway.BackendAccountMismatchReason {
			if j.BackendSubmissionStartedAt != nil || j.SlackConversationType != string(gateway.SurfaceDirectMessage) || len(in.Parts) != 1 || in.Parts[0].Text == "" || in.Parts[0].Format != gateway.ReplyPlain {
				return gateway.ErrConflict
			}
			index := -1
			for _, part := range j.SlackOutgoingMessages {
				if part.SlackMessageIndex <= index {
					index = part.SlackMessageIndex - 1
				}
			}
			now := timestamp(time.Now())
			row.SetGatewayExecutionOutcome("not_submitted")
			row.SetSlackOutgoingMessages([]*jw.SlackOutgoingMessage{{JobId: j.Id, SlackMessageIndex: index, SlackMessageKind: gateway.DeliveryAuthenticationNotice, SlackMessageText: &in.Parts[0].Text, SlackMessageFormat: string(gateway.ReplyPlain), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now}})
		} else if in.Text == "conversation_closed" && j.ConversationBindingId == nil && j.BackendSubmissionStartedAt == nil && len(in.Parts) == 1 && in.Parts[0].Text != "" && in.Parts[0].Format == gateway.ReplyPlain {
			now := timestamp(time.Now())
			row.SetGatewayExecutionOutcome("not_submitted")
			row.SetGatewayExecutionResultText(&in.Parts[0].Text)
			row.SetSlackProgressState("settled")
			row.SetSlackProgressPhase("conversation_closed")
			row.SetSlackOutgoingMessages([]*jw.SlackOutgoingMessage{{JobId: j.Id, SlackMessageIndex: 0, SlackMessageKind: gateway.DeliveryResponse, SlackMessageText: &in.Parts[0].Text, SlackMessageFormat: string(gateway.ReplyPlain), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now}})
		} else if len(in.Parts) != 0 {
			return gateway.ErrConflict
		}
		row.SetGatewayExecutionState("rejected")
		row.SetGatewayExecutionFinishedAt(timePointer(time.Now()))
		row.SetGatewayExecutionReason(in.Text)
	default:
		return gateway.ErrConflict
	}
	if err := x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	x.affectJob(j)
	if in.Action == "complete" || in.Action == "reject" {
		return x.touchBinding(ctx, deref(j.ConversationBindingId), time.Now())
	}
	return nil
}

// releaseUnsentCreation is called only with evidence from the current client
// attempt, in the same native transaction that terminalizes that question.
// Durable "creating" alone never proves that a remote POST was not dispatched.
func (x *execution) releaseUnsentCreation(ctx context.Context, j *jr.GatewayJob, now time.Time) error {
	b := j.ConversationBinding
	if j.GatewayExecutionState != "processing" || j.BackendSubmissionStartedAt != nil || b == nil ||
		b.Id != deref(j.ConversationBindingId) || b.IntegrationId != j.IntegrationId ||
		b.SlackChannelId != j.SlackChannelId || b.SlackThreadRootMessageId != j.SlackThreadRootMessageId ||
		b.GatewayBindingState != "creating" || b.BackendConversationId != nil || b.ClosedAt != nil {
		return gateway.ErrConflict
	}
	row := &bw.ConversationBinding{}
	row.SetId(b.Id)
	row.SetGatewayBindingState("reserved")
	row.SetUpdatedAt(now)
	return x.writeBindings(ctx, []*bw.ConversationBinding{row})
}
func jobUpdate(j *jr.GatewayJob) *jw.GatewayJob {
	r := &jw.GatewayJob{}
	r.SetId(j.Id)
	r.SetGatewayExecutionUpdatedAt(timestamp(time.Now()))
	return r
}

func (x *execution) bindJob(ctx context.Context, in *Input, out *Output, j *jr.GatewayJob) error {
	d := in.Decision
	if d.Mode == "" || d.PrincipalID == "" || d.OwnerID == "" || j.GatewayExecutionState != "processing" {
		return gateway.ErrConflict
	}
	query := &br.Input{}
	query.SetWorkspaceID(j.SlackWorkspaceId)
	query.SetChannelID(j.SlackChannelId)
	query.SetSlackThreadRootMessageID(j.SlackThreadRootMessageId)
	rows, err := x.readBindings(ctx, query, true)
	if err != nil {
		return err
	}
	var b *gateway.ConversationBinding
	if len(rows) == 0 {
		now := timestamp(time.Now())
		row := &bw.ConversationBinding{IntegrationId: j.IntegrationId, BackendProtocolMessages: "[]", BackendProtocolState: "{}", SlackChannelId: j.SlackChannelId, SlackThreadRootMessageId: j.SlackThreadRootMessageId, GatewayAccessMode: d.Mode, BackendPrincipalId: d.PrincipalID, GatewayBindingOwnerId: d.OwnerID, GatewayBindingState: "reserved", LastActivityAt: now, CreatedAt: now, UpdatedAt: now}
		if err = x.writeBindings(ctx, []*bw.ConversationBinding{row}); err != nil {
			return err
		}
		b = &gateway.ConversationBinding{ID: int64(row.Id), ThreadKey: gateway.ThreadKey{WorkspaceID: j.SlackWorkspaceId, ChannelID: j.SlackChannelId, RootTS: j.SlackThreadRootMessageId}, Decision: d, State: "reserved"}
	} else {
		r := rows[0]
		b = &gateway.ConversationBinding{ID: int64(r.Id), ThreadKey: gateway.ThreadKey{WorkspaceID: r.SlackWorkspaceId, ChannelID: r.SlackChannelId, RootTS: r.SlackThreadRootMessageId}, Decision: gateway.Decision{Mode: r.GatewayAccessMode, PrincipalID: r.BackendPrincipalId, OwnerID: r.GatewayBindingOwnerId}, State: r.GatewayBindingState, ConversationID: deref(r.BackendConversationId), ProtocolMessages: json.RawMessage(r.BackendProtocolMessages), ProtocolState: json.RawMessage(r.BackendProtocolState)}
	}
	if b.Decision != d || (b.State != "reserved" && b.State != "ready") {
		return gateway.ErrConflict
	}
	row := jobUpdate(j)
	id := int(b.ID)
	row.SetConversationBindingId(&id)
	restored := d.Mode == "slack_user" && d.OwnerID == j.SlackPromptAuthorId && j.BackendSubmissionStartedAt != nil &&
		(j.GatewayExecutionReason == "authentication_required" || j.GatewayExecutionReason == "authentication_unavailable")
	if restored {
		// Successful authorization restores access, not knowledge of this run.
		// Reuse the existing binding write and retain its uncertainty deadline.
		row.SetGatewayExecutionReason("")
		row.SetGatewayStatusUpdatedAt(timestamp(time.Now()))
	}
	if err = x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	if restored {
		x.affectJob(j)
	}
	out.ConversationBinding = b
	return nil
}
func (x *execution) bindings(ctx context.Context, in *Input, out *Output) error {
	q := &br.Input{}
	if in.Action == "get_binding" {
		q.SetWorkspaceID(in.Key.WorkspaceID)
		q.SetChannelID(in.Key.ChannelID)
		q.SetSlackThreadRootMessageID(in.Key.RootTS)
	} else {
		q.SetID(in.ID)
	}
	rows, err := x.readBindings(ctx, q, in.Action != "get_binding")
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		if in.Action == "get_binding" {
			return nil
		}
		return gateway.ErrConflict
	}
	b := rows[0]
	if in.Action == "get_binding" {
		out.ConversationBinding = &gateway.ConversationBinding{ID: int64(b.Id), ThreadKey: gateway.ThreadKey{WorkspaceID: b.SlackWorkspaceId, ChannelID: b.SlackChannelId, RootTS: b.SlackThreadRootMessageId}, Decision: gateway.Decision{Mode: b.GatewayAccessMode, PrincipalID: b.BackendPrincipalId, OwnerID: b.GatewayBindingOwnerId}, ConversationID: deref(b.BackendConversationId), State: b.GatewayBindingState, ProtocolMessages: json.RawMessage(b.BackendProtocolMessages), ProtocolState: json.RawMessage(b.BackendProtocolState)}
		return nil
	}
	if b.GatewayBindingState == "closed" {
		switch in.Action {
		case "begin_create":
			return gateway.ErrBackendUnavailable
		case "set_conversation":
			blocked, err := x.retentionContextBlocked(ctx, 0, int64(b.Id))
			if err != nil {
				return err
			}
			if blocked {
				return gateway.ErrThreadRetiring
			}
			if in.Text == "" {
				return gateway.ErrConflict
			}
			if b.BackendConversationId != nil {
				if *b.BackendConversationId != in.Text {
					return gateway.ErrConflict
				}
				return nil
			}
			late := &bw.ConversationBinding{}
			late.SetId(b.Id)
			late.SetBackendConversationId(&in.Text)
			late.SetUpdatedAt(timestamp(time.Now()))
			return x.writeBindings(ctx, []*bw.ConversationBinding{late})
		}
	}
	row := &bw.ConversationBinding{}
	row.SetId(b.Id)
	row.SetUpdatedAt(timestamp(time.Now()))
	switch in.Action {
	case "begin_create":
		if b.GatewayBindingState != "reserved" || b.BackendConversationId != nil {
			return gateway.ErrConflict
		}
		row.SetGatewayBindingState("creating")
	case "set_conversation":
		if in.Text == "" || b.GatewayBindingState != "creating" {
			return gateway.ErrConflict
		}
		row.SetGatewayBindingState("ready")
		row.SetBackendConversationId(&in.Text)
	default:
		return gateway.ErrConflict
	}
	return x.writeBindings(ctx, []*bw.ConversationBinding{row})
}
func boolInt(v bool) int {
	if v {
		return 1
	}
	return 0
}
func deref[T any](v *T) (z T) {
	if v != nil {
		return *v
	}
	return z
}
func jobValue(j *jr.GatewayJob) *gateway.GatewayJob {
	m := gateway.Message{ThreadKey: gateway.ThreadKey{WorkspaceID: j.SlackWorkspaceId, ChannelID: j.SlackChannelId, RootTS: j.SlackThreadRootMessageId}, AppID: j.SlackAppId, EventID: j.SlackEventId, AuthorID: j.SlackPromptAuthorId, MessageTS: j.SlackPromptMessageId, Text: deref(j.PromptText), HasAttachments: j.PromptHasAttachments != 0, Surface: gateway.MessageSurface(j.SlackConversationType), JobKind: gateway.JobKind(j.GatewayJobKind)}
	m.Mentioned = m.MessageSurface() == gateway.SurfaceChannel
	out := &gateway.GatewayJob{ID: int64(j.Id), Message: m, ConversationBindingID: int64(deref(j.ConversationBindingId)), GatewayRequestID: j.GatewayRequestId, ClaimCount: j.GatewayExecutionClaimCount, State: j.GatewayExecutionState, Result: deref(j.GatewayExecutionResultText), Reason: j.GatewayExecutionReason, PollAttempts: j.BackendPollAttempts, BackendObservedState: j.BackendObservedState, BackendObservedAt: deref(j.BackendObservedAt), BackendObservationUncertainSince: deref(j.BackendObservationUncertainSince)}
	out.HasElicitation = len(j.GatewayElicitations) != 0
	for _, a := range j.GatewayJobAttachments {
		if a == nil {
			continue
		}
		var size *int64
		if a.SizeBytes != nil {
			v := *a.SizeBytes
			size = &v
		}
		out.Attachments = append(out.Attachments, gateway.JobAttachment{ID: int64(a.Id), Index: a.AttachmentIndex, SlackFile: gateway.SlackFile{ID: a.SlackFileId, Name: a.FileName, MIMEType: a.MimeType, SizeBytes: size}, State: a.UploadState, Reason: a.UploadReason, BackendFileID: deref(a.BackendFileId), BackendURI: deref(a.BackendFileUri)})
	}
	sort.Slice(out.Attachments, func(i, k int) bool { return out.Attachments[i].Index < out.Attachments[k].Index })
	for _, a := range out.Attachments {
		out.Message.Files = append(out.Message.Files, a.SlackFile)
	}
	out.ContextClosed = j.RetentionContextClosed != 0
	if j.ConversationBinding != nil {
		out.Decision = gateway.Decision{Mode: j.ConversationBinding.GatewayAccessMode, PrincipalID: j.ConversationBinding.BackendPrincipalId, OwnerID: j.ConversationBinding.GatewayBindingOwnerId}
	}
	if j.BackendSubmissionStartedAt != nil {
		out.BackendSubmissionStartedAt = deref(j.BackendSubmissionStartedAt)
	}
	return out
}
func contextFromJob(j *jr.GatewayJob) (*gateway.DeliveryContext, error) {
	job := jobValue(j)
	out := &gateway.DeliveryContext{Message: gateway.Message{ThreadKey: job.ThreadKey, AppID: j.SlackAppId, AuthorID: j.SlackPromptAuthorId, MessageTS: j.SlackPromptMessageId, Surface: job.Surface, Mentioned: job.Mentioned, JobKind: job.JobKind}, IntegrationActive: j.IntegrationActive != 0, IntegrationPrincipalID: j.IntegrationPrincipalId, TerminationReason: j.GatewayExecutionReason, IntegrationIdentityMode: j.IntegrationIdentityMode}
	if j.ConversationBindingId != nil {
		b := j.ConversationBinding
		if b == nil || b.Id != *j.ConversationBindingId || b.IntegrationId != j.IntegrationId {
			return nil, gateway.ErrConflict
		}
		out.ConversationBinding = &gateway.ConversationBinding{ID: int64(b.Id), ThreadKey: gateway.ThreadKey{WorkspaceID: b.SlackWorkspaceId, ChannelID: b.SlackChannelId, RootTS: b.SlackThreadRootMessageId}, Decision: gateway.Decision{Mode: b.GatewayAccessMode, PrincipalID: b.BackendPrincipalId, OwnerID: b.GatewayBindingOwnerId}, State: b.GatewayBindingState, ConversationID: deref(b.BackendConversationId), ProtocolMessages: json.RawMessage(b.BackendProtocolMessages), ProtocolState: json.RawMessage(b.BackendProtocolState)}
		if out.ConversationBinding.ThreadKey != out.Message.ThreadKey {
			return nil, gateway.ErrConflict
		}
	}
	return out, nil
}

// existingEvent reads the unique transport identity after a confirmed native
// rollback. A collision on any other unique field must remain an error.
func (x *execution) existingEvent(ctx context.Context, in *Input, out *Output) error {
	m := in.Message
	if x.identity == nil || m.AppID != x.identity.AppID || m.WorkspaceID != x.identity.WorkspaceID {
		return gateway.ErrConflict
	}
	var err error
	out.Duplicate, err = x.eventExists(ctx, m.EventID)
	return err
}

func (x *execution) eventExists(ctx context.Context, id string) (bool, error) {
	in := &er.Input{}
	in.SetEventID(id)
	out, err := readGraph[er.Output](ctx, x.invoke, graphTarget[er.ReaderComponent]("reader", "GET", "events/exists"), in, false)
	if err != nil {
		return false, err
	}
	return len(out.Data) == 1 && out.Data[0].Found != 0, nil
}

func (x *execution) staleThread(ctx context.Context, m gateway.Message) (bool, error) {
	input := &workread.Input{}
	input.SetMode("stale_thread")
	input.SetFixedThread(true)
	input.SetAppID(m.AppID)
	input.SetWorkspaceID(m.WorkspaceID)
	input.SetChannelID(m.ChannelID)
	input.SetSlackThreadRootMessageID(m.RootTS)
	out, err := readGraph[workread.Output](ctx, x.invoke, graphTarget[workread.ReaderComponent]("reader", "GET", "operations/work"), input, false)
	if err != nil {
		return false, err
	}
	return len(out.Data) > 0, nil
}
