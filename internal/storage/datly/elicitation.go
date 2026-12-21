package datly

import (
	"context"
	"encoding/json"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage/datly/workflow"
)

var _ gateway.ElicitationStore = (*Store)(nil)

func (s *Store) ObserveElicitation(ctx context.Context, jobID int64, request gateway.Elicitation, notice gateway.ReplyPart) error {
	return s.apply(ctx, &workflow.Input{Action: "elicitation_observe", ID: jobID, ElicitationRequest: request, Parts: []gateway.ReplyPart{notice}})
}

func (s *Store) GetElicitation(ctx context.Context, key gateway.ElicitationKey) (*gateway.ElicitationRecord, error) {
	out, err := s.call(ctx, &workflow.Input{Action: "elicitation_get", ElicitationKey: key})
	if err != nil {
		return nil, err
	}
	return out.ElicitationRecord, nil
}

func (s *Store) QueueElicitationResponse(ctx context.Context, key gateway.ElicitationKey, hash, actor string, response json.RawMessage, viewID, viewHash string) error {
	return s.apply(ctx, &workflow.Input{Action: "elicitation_queue", ElicitationKey: key, ElicitationHash: hash, ElicitationActor: actor, ElicitationResponse: response, ElicitationViewID: viewID, ElicitationViewHash: viewHash})
}

func (s *Store) ActivateElicitationResponse(ctx context.Context, key gateway.ElicitationKey, actor string) error {
	return s.apply(ctx, &workflow.Input{Action: "elicitation_activate", ElicitationKey: key, ElicitationActor: actor})
}

func (s *Store) ClaimElicitationResponse(ctx context.Context) (*gateway.ElicitationRecord, error) {
	out, err := s.call(ctx, &workflow.Input{Action: "elicitation_claim"})
	if err != nil {
		return nil, err
	}
	return out.ElicitationRecord, nil
}

func (s *Store) FinishElicitationResponse(ctx context.Context, key gateway.ElicitationKey, claim int, state string, next time.Time, reason string) error {
	return s.apply(ctx, &workflow.Input{Action: "elicitation_finish", ElicitationKey: key, ElicitationClaim: claim, Kind: state, At: next, Text: reason})
}
