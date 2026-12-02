package datly

import (
	"context"
	"reflect"
	"time"

	dexec "github.com/viant/datly/exec"
	"github.com/viant/datly/spec"
	rr "github.com/viant/slack-ai-gateway/internal/datly/retention/read"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage/datly/workflow"
)

var _ gateway.RetentionStore = (*Store)(nil)

// RetentionCandidates reads only metadata on the existing bounded read lane.
func (s *Store) RetentionCandidates(ctx context.Context, scan gateway.RetentionScan) (gateway.RetentionPage, error) {
	in := &rr.Input{}
	in.SetMode(string(scan.Kind))
	in.SetJobID(0)
	in.SetID(0)
	in.SetAppID("")
	in.SetWorkspaceID("")
	in.SetChannelID("")
	in.SetRootID("")
	in.SetName(scan.Name)
	in.SetCutoff(scan.Cutoff)
	after := scan.After.At
	if after.IsZero() {
		after = time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC)
	}
	in.SetAfterAt(after)
	in.SetAfterID(scan.After.ID)
	in.SetNow(time.Now().UTC())
	target := dexec.ComponentTarget{Component: spec.Key{Kind: spec.KindComponent, Scope: reflect.TypeFor[rr.ReaderComponent]().PkgPath(), Name: "reader"}, Route: spec.RouteRef{Method: "GET", Path: "/internal/gateway/retention"}}
	readLimit := scan.Limit
	if readLimit <= 0 {
		readLimit = 100
	}
	if readLimit < int(^uint(0)>>1) {
		readLimit++
	}
	in.SetLimit(readLimit)
	result, err := s.invokeReader(ctx, dexec.ComponentRequest{Target: target, Input: in})
	if err != nil {
		return gateway.RetentionPage{}, err
	}
	rows := result.(*rr.Output).Data
	limit := scan.Limit
	if limit <= 0 {
		limit = 100
	}
	page := gateway.RetentionPage{More: len(rows) > limit}
	if len(rows) > limit {
		rows = rows[:limit]
	}
	for _, r := range rows {
		c := gateway.RetentionCandidate{Kind: scan.Kind, IntegrationName: retentionValue(r.IntegrationName), IntegrationID: int64(retentionValue(r.IntegrationId)), BindingID: int64(r.BindingId), JobID: int64(r.JobId), At: retentionValue(r.RecordedAt),
			Thread: gateway.PhysicalThreadKey{AppID: retentionValue(r.SlackAppId), WorkspaceID: retentionValue(r.SlackWorkspaceId), ChannelID: retentionValue(r.SlackChannelId), RootTS: retentionValue(r.SlackThreadRootMessageId)}}
		page.Candidates = append(page.Candidates, c)
		page.Next = gateway.RetentionCursor{At: retentionValue(r.RecordedAt), ID: int64(retentionValue(r.Id))}
	}
	return page, nil
}

func retentionValue[T any](v *T) (zero T) {
	if v != nil {
		return *v
	}
	return zero
}

func (s *Store) BeginRetention(ctx context.Context, c gateway.RetentionCandidate, policies []gateway.RetentionPolicy, at time.Time) (bool, error) {
	if c.Kind != gateway.RetentionConversation {
		return false, nil
	}
	owned := s.workOwner().Scope(c.IntegrationID).(*Store).ForThread(c.Thread).(*Store)
	var begun bool
	err := owned.InThread(ctx, func(local gateway.Store) error {
		out, err := local.(*Store).call(ctx, &workflow.Input{Action: "retention_begin", RetentionCandidate: c, RetentionPolicies: policies, At: at})
		if err != nil {
			return err
		}
		begun = out.RetentionBegun
		if begun {
			return local.(gateway.ThreadContextLifetime).RetireContext(ctx)
		}
		return nil
	})
	return begun, err
}

func (s *Store) RetentionStep(ctx context.Context, c gateway.RetentionCandidate, limit int, at time.Time) (gateway.RetentionResult, error) {
	if limit < 1 {
		return gateway.RetentionResult{}, nil
	}

	owned := s.workOwner().Scope(c.IntegrationID).(*Store).ForThread(c.Thread).(*Store)
	var result gateway.RetentionResult
	err := owned.InThread(ctx, func(local gateway.Store) error {
		out, err := local.(*Store).call(ctx, &workflow.Input{Action: "retention_step", RetentionCandidate: c, Limit: limit, At: at})
		if err != nil {
			return err
		}
		result = out.RetentionResult
		if result.Done && (c.Kind == gateway.RetentionResume || c.Kind == gateway.RetentionConversation) {
			local.(*Store).finishContextRetirement()
		}
		return nil
	})
	return result, err
}
