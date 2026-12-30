package workflow

import (
	"bytes"
	"context"
	"encoding/json"
	"time"

	jr "github.com/viant/slack-ai-gateway/internal/datly/read"
	jw "github.com/viant/slack-ai-gateway/internal/datly/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func elicitationFor(j *jr.GatewayJob, nativeID string) *jr.GatewayElicitation {
	for _, record := range j.GatewayElicitations {
		if record != nil && record.BackendElicitationId == nativeID {
			return record
		}
	}
	return nil
}

func elicitationOpen(j *jr.GatewayJob) bool {
	return !finishedJob(j) && !accountJob(j) && j.IntegrationActive != 0 && j.BackendSubmissionStartedAt != nil &&
		(j.GatewayExecutionState == "processing" || j.GatewayExecutionState == "querying") &&
		j.ConversationBinding != nil && j.ConversationBinding.GatewayBindingState == "ready" &&
		j.ConversationBinding.RetentionDeleteStartedAt == nil
}

func elicitationRecord(j *jr.GatewayJob, e *jr.GatewayElicitation) (*gateway.ElicitationRecord, error) {
	var request gateway.Elicitation
	if json.Unmarshal([]byte(e.RequestJson), &request) != nil {
		return nil, gateway.ErrConflict
	}
	context, err := contextFromJob(j)
	if err != nil {
		return nil, err
	}
	out := &gateway.ElicitationRecord{ID: int64(e.Id), ElicitationKey: gateway.ElicitationKey{JobID: int64(j.Id), NativeID: e.BackendElicitationId},
		Job: jobValue(j), Binding: context.ConversationBinding, Request: request, SchemaHash: e.SchemaHash,
		State: e.ElicitationState, Response: json.RawMessage(deref(e.ResponseJson)), ViewID: e.SlackViewId, ViewHash: e.SlackViewHash,
		ClaimCount: e.ClaimCount, Attempts: e.Attempts, NextAttemptAt: deref(e.NextAttemptAt), LastError: e.LastError}
	for _, notice := range j.SlackOutgoingMessages {
		if notice.SlackMessageKind == gateway.DeliveryElicitationNotice && notice.SlackMessageIndex == e.InvitationIndex {
			out.InvitationTS = notice.SlackMessageId
			break
		}
	}
	if !elicitationOpen(j) {
		out.State = "resolved"
	}
	return out, nil
}

func (x *execution) elicitation(ctx context.Context, in *Input, out *Output) error {
	if in.Action == "elicitation_observe" {
		return x.observeElicitation(ctx, in)
	}
	var j *jr.GatewayJob
	var e *jr.GatewayElicitation
	var err error
	if in.Action == "elicitation_claim" {
		q := &jr.Input{}
		q.SetMode("claim_elicitation")
		now := timestamp(time.Now())
		q.SetNow(now)
		rows, readErr := x.readJobs(ctx, q, true)
		if readErr != nil || len(rows) == 0 {
			return readErr
		}
		j = rows[0]
		for _, candidate := range j.GatewayElicitations {
			if candidate != nil && (candidate.ElicitationState == "pending" || candidate.ElicitationState == "staged") &&
				(candidate.NextAttemptAt == nil || !candidate.NextAttemptAt.After(now)) && (e == nil || candidate.Id < e.Id) {
				e = candidate
			}
		}
		if e == nil || !elicitationOpen(j) {
			return nil
		}
	} else {
		j, err = x.job(ctx, in.ElicitationKey.JobID, in.Action != "elicitation_get")
		if err != nil {
			return err
		}
		e = elicitationFor(j, in.ElicitationKey.NativeID)
		if e == nil {
			return gateway.ErrElicitationResolved
		}
	}
	if in.Action == "elicitation_get" {
		out.ElicitationRecord, err = elicitationRecord(j, e)
		return err
	}
	if !elicitationOpen(j) {
		return gateway.ErrElicitationResolved
	}
	now := timestamp(time.Now())
	patch := &jw.GatewayElicitation{}
	patch.SetId(e.Id)
	patch.SetUpdatedAt(now)
	row := jobUpdate(j)
	out.AccountWork = true
	switch in.Action {
	case "elicitation_queue":
		if in.ElicitationActor != j.SlackPromptAuthorId || in.ElicitationHash != e.SchemaHash {
			return gateway.ErrConflict
		}
		if e.ElicitationState != "waiting" && e.ElicitationState != "failed" {
			if (e.ElicitationState == "staged" || e.ElicitationState == "pending" || e.ElicitationState == "sending") && bytes.Equal(in.ElicitationResponse, []byte(deref(e.ResponseJson))) {
				return nil
			}
			return gateway.ErrElicitationResolved
		}
		if !json.Valid(in.ElicitationResponse) {
			return gateway.ErrElicitationInvalid
		}
		response := string(in.ElicitationResponse)
		patch.SetResponseJson(&response)
		patch.SetAttempts(0)
		patch.SetSlackViewId(in.ElicitationViewID)
		patch.SetSlackViewHash(in.ElicitationViewHash)
		patch.SetElicitationState("staged")
		patch.SetClaimCount(e.ClaimCount + 1)
		patch.SetLastError("")
		patch.SetNextAttemptAt(timePointer(now.Add(5 * time.Second)))
	case "elicitation_activate":
		if in.ElicitationActor != j.SlackPromptAuthorId {
			return gateway.ErrConflict
		}
		if e.ElicitationState != "staged" {
			return nil
		}
		patch.SetElicitationState("pending")
		patch.SetNextAttemptAt(timePointer(now))
	case "elicitation_claim":
		if e.ResponseJson == nil || e.Attempts >= gateway.MaxElicitationAttempts {
			return gateway.ErrConflict
		}
		patch.SetElicitationState("sending")
		patch.SetClaimCount(e.ClaimCount + 1)
		patch.SetAttempts(e.Attempts + 1)
		patch.SetNextAttemptAt(nil)
		out.ElicitationRecord, err = elicitationRecord(j, e)
		if err != nil {
			return err
		}
		out.ElicitationRecord.State = "sending"
		out.ElicitationRecord.ClaimCount = e.ClaimCount + 1
		out.ElicitationRecord.Attempts = e.Attempts + 1
	case "elicitation_finish":
		if e.ClaimCount != in.ElicitationClaim {
			return gateway.ErrConflict
		}
		if e.ElicitationState != "sending" {
			if e.ElicitationState == in.Kind && (in.Kind == "accepted" || in.Kind == "resolved") {
				return nil
			}
			return gateway.ErrConflict
		}
		switch in.Kind {
		case "pending", "accepted", "resolved", "failed", "uncertain":
		default:
			return gateway.ErrConflict
		}
		patch.SetElicitationState(in.Kind)
		patch.SetLastError(in.Text)
		patch.SetNextAttemptAt(timePointer(in.At))
		if in.Kind == "pending" && in.Text == gateway.SlackAuthorizationDeferred {
			// The claim reserved an attempt, but authorization failed before
			// any Core request. Keep the claim fence and retry the same answer.
			if e.Attempts == 0 || in.At.IsZero() {
				return gateway.ErrConflict
			}
			patch.SetAttempts(e.Attempts - 1)
		}
		if in.Kind == "accepted" || in.Kind == "resolved" {
			patch.SetNextAttemptAt(nil)
			if j.GatewayExecutionState == "querying" && j.BackendPollReady == 1 {
				row.SetBackendPollReady(1)
				row.SetBackendNextPollAt(timePointer(now))
			}
			out.AccountWork = false
		}
	default:
		return gateway.ErrConflict
	}
	row.SetGatewayElicitations([]*jw.GatewayElicitation{patch})
	if err := x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	x.affectJob(j)
	return nil
}

func (x *execution) observeElicitation(ctx context.Context, in *Input) error {
	j, err := x.job(ctx, in.ID, true)
	if err != nil {
		return err
	}
	if !elicitationOpen(j) || in.ElicitationRequest.ID == "" || len(in.Parts) != 1 || in.Parts[0].Text == "" {
		return gateway.ErrConflict
	}
	request, err := json.Marshal(in.ElicitationRequest)
	if err != nil {
		return err
	}
	hash := gateway.ElicitationSchemaHash(in.ElicitationRequest.Schema)
	now := timestamp(time.Now())
	row := jobUpdate(j)
	if previous := elicitationFor(j, in.ElicitationRequest.ID); previous != nil {
		if previous.SchemaHash == hash || (previous.ElicitationState != "waiting" && previous.ElicitationState != "failed") {
			return nil
		}
		patch := &jw.GatewayElicitation{}
		patch.SetId(previous.Id)
		patch.SetRequestJson(string(request))
		patch.SetSchemaHash(hash)
		patch.SetUpdatedAt(now)
		row.SetGatewayElicitations([]*jw.GatewayElicitation{patch})
	} else {
		index := authenticationNoticeIndex(j)
		e := &jw.GatewayElicitation{JobId: j.Id, BackendElicitationId: in.ElicitationRequest.ID, RequestJson: string(request), SchemaHash: hash,
			ElicitationState: "waiting", InvitationIndex: index, CreatedAt: now, UpdatedAt: now}
		row.SetGatewayElicitations([]*jw.GatewayElicitation{e})
		notice := in.Parts[0]
		var blocks *string
		if notice.Blocks != "" {
			blocks = &notice.Blocks
		}
		row.SetSlackOutgoingMessages([]*jw.SlackOutgoingMessage{{JobId: j.Id, SlackMessageIndex: index, SlackMessageKind: gateway.DeliveryElicitationNotice,
			SlackMessageText: &notice.Text, SlackMessageBlocks: blocks, SlackMessageFormat: string(notice.Format), SlackDeliveryState: "pending", CreatedAt: now, UpdatedAt: now}})
	}
	if err := x.writeJobs(ctx, []*jw.GatewayJob{row}); err != nil {
		return err
	}
	x.affectJob(j)
	return nil
}
