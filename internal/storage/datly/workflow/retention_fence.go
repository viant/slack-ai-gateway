package workflow

import (
	"context"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

// This narrow check is for administrative boundaries, not ordinary prompt I/O.
func (x *execution) retentionContextBlocked(ctx context.Context, jobID, bindingID int64) (bool, error) {
	if bindingID == 0 && jobID != 0 {
		q := retentionInput("job", gateway.RetentionCandidate{})
		q.SetJobID(jobID)
		rows, err := x.retentionRead(ctx, q)
		if err != nil {
			return false, err
		}
		if len(rows) == 0 {
			return false, gateway.ErrThreadRetiring
		}
		bindingID = int64(rows[0].BindingId)
	}
	if bindingID == 0 {
		return false, nil
	}
	c := gateway.RetentionCandidate{BindingID: bindingID}
	rows, err := x.retentionRead(ctx, retentionInput("anchor", c))
	if err != nil {
		return false, err
	}
	if len(rows) == 0 {
		return true, nil
	}
	c.Thread = gateway.PhysicalThreadKey{
		AppID:       deref(rows[0].SlackAppId),
		WorkspaceID: deref(rows[0].SlackWorkspaceId),
		ChannelID:   deref(rows[0].SlackChannelId),
		RootTS:      deref(rows[0].SlackThreadRootMessageId),
	}
	rows, err = x.retentionRead(ctx, retentionInput("blocked", c))
	return len(rows) > 0, err
}
