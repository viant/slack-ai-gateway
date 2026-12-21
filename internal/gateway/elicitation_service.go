package gateway

import (
	"context"
	"encoding/json"
	"strings"
)

// ElicitationService connects verified Slack interactions to existing account
// authorization and durable commands. Submission ACK never waits on Core HTTP.
type ElicitationService struct {
	Store       Store
	Policy      AccessPolicy
	Clients     AgentlyClientFactory
	DisplayName string
}

func elicitationReference(key ElicitationKey) string {
	raw, _ := json.Marshal(key)
	return string(raw)
}

func (s *ElicitationService) snapshot(ctx context.Context, i ElicitationInteraction) (*ElicitationRecord, error) {
	var key ElicitationKey
	if json.Unmarshal([]byte(i.Reference), &key) != nil || key.JobID <= 0 || strings.TrimSpace(key.NativeID) == "" {
		return nil, ErrDenied
	}
	store, ok := s.Store.(ElicitationStore)
	if !ok {
		return nil, ErrBackendProtocol
	}
	record, err := store.GetElicitation(ctx, key)
	if err != nil {
		return nil, err
	}
	if record == nil || record.Job == nil || record.Binding == nil {
		return nil, ErrElicitationResolved
	}
	j := record.Job
	if i.AppID != j.AppID || i.WorkspaceID != j.WorkspaceID || i.UserID != j.AuthorID ||
		(i.ChannelID != "" && i.ChannelID != j.ChannelID) ||
		(i.MessageTS != "" && i.MessageTS != record.InvitationTS) {
		return nil, ErrDenied
	}
	if record.Binding.State != "ready" || j.ContextClosed {
		return nil, ErrElicitationResolved
	}
	if i.SchemaHash != "" && i.SchemaHash != record.SchemaHash {
		return nil, ErrConflict
	}
	return record, nil
}

func elicitationViewData(record *ElicitationRecord) *ElicitationViewData {
	return &ElicitationViewData{Reference: elicitationReference(record.ElicitationKey), Request: record.Request,
		SchemaHash: record.SchemaHash, URL: record.Request.ConversationURL,
		Response: append(json.RawMessage(nil), record.Response...), State: record.State}
}

func (s *ElicitationService) SnapshotElicitation(ctx context.Context, i ElicitationInteraction) (*ElicitationViewData, error) {
	record, err := s.snapshot(ctx, i)
	if err != nil {
		return nil, err
	}
	return elicitationViewData(record), nil
}

func (s *ElicitationService) OpenElicitation(ctx context.Context, i ElicitationInteraction) (*ElicitationViewData, error) {
	record, err := s.snapshot(ctx, i)
	if err != nil {
		return nil, err
	}
	if record.State == "accepted" || record.State == "resolved" {
		return nil, ErrElicitationResolved
	}
	client, err := s.client(ctx, record)
	if err != nil {
		return nil, err
	}
	switch record.State {
	case "staged", "pending", "sending", "uncertain":
		return elicitationViewData(record), nil
	}
	pending, err := client.ListPendingElicitations(ctx, record.Binding.ConversationID)
	if err != nil {
		return nil, err
	}
	for _, request := range pending {
		if request.ID != record.NativeID {
			continue
		}
		if ElicitationSchemaHash(request.Schema) != record.SchemaHash {
			return nil, ErrConflict
		}
		view := elicitationViewData(record)
		view.DisplayName = s.DisplayName
		view.Request = request
		// The pending SDK projection decodes JSON objects into maps.
		// The verified stored schema preserves the producer's field order.
		view.Request.Schema = record.Request.Schema
		return view, nil
	}
	return nil, ErrElicitationResolved
}

func (s *ElicitationService) client(ctx context.Context, record *ElicitationRecord) (ElicitationClient, error) {
	if s.Policy == nil || s.Clients == nil {
		return nil, ErrDenied
	}
	decision, err := s.Policy.Authorize(ctx, record.Job.Message, record.Binding)
	if err != nil {
		return nil, err
	}
	if decision != record.Binding.Decision {
		return nil, ErrDenied
	}
	client, err := s.Clients.ForIdentity(ctx, ExecutionIdentity{PrincipalID: decision.PrincipalID, SlackUserID: record.Job.AuthorID})
	if err != nil {
		return nil, err
	}
	elicitation, ok := client.(ElicitationClient)
	if !ok {
		return nil, ErrBackendProtocol
	}
	return elicitation, nil
}

func (s *ElicitationService) SubmitElicitation(ctx context.Context, i ElicitationInteraction, schemaHash string, response json.RawMessage) error {
	record, err := s.snapshot(ctx, i)
	if err != nil {
		return err
	}
	if record.SchemaHash != schemaHash {
		return ErrConflict
	}
	local := ForThread(s.Store, record.Job.PhysicalThread())
	return InThread(ctx, local, func(store Store) error {
		writer, ok := store.(ElicitationStore)
		if !ok {
			return ErrBackendProtocol
		}
		return writer.QueueElicitationResponse(ctx, record.ElicitationKey, schemaHash, i.UserID, response, i.ViewID, i.ViewHash)
	})
}

// Publish the saved answer after the Socket Mode ACK has been written. Staged
// answers have a bounded fallback deadline in storage, so a lost ACK or process
// interruption cannot strand the original task.
func (s *ElicitationService) ActivateElicitation(ctx context.Context, i ElicitationInteraction) error {
	record, err := s.snapshot(ctx, i)
	if err != nil {
		return err
	}
	local := ForThread(s.Store, record.Job.PhysicalThread())
	return InThread(ctx, local, func(store Store) error {
		return store.(ElicitationStore).ActivateElicitationResponse(ctx, record.ElicitationKey, i.UserID)
	})
}
