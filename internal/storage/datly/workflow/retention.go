package workflow

import (
	"context"
	"time"

	rc "github.com/viant/slack-ai-gateway/internal/datly/retention/clear"
	rd "github.com/viant/slack-ai-gateway/internal/datly/retention/delete"
	rp "github.com/viant/slack-ai-gateway/internal/datly/retention/patch"
	rr "github.com/viant/slack-ai-gateway/internal/datly/retention/read"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage/datly/retentionmodel"
)

func retentionInput(mode string, c gateway.RetentionCandidate) *rr.Input {
	in := &rr.Input{}
	in.SetMode(mode)
	in.SetAfterID(0)
	in.SetJobID(0)
	in.SetCutoff(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC))
	in.SetName(c.IntegrationName)
	in.SetAppID(c.Thread.AppID)
	in.SetWorkspaceID(c.Thread.WorkspaceID)
	in.SetChannelID(c.Thread.ChannelID)
	in.SetRootID(c.Thread.RootTS)
	in.SetID(c.BindingID)
	in.SetAfterAt(time.Date(1000, 1, 1, 0, 0, 0, 0, time.UTC))
	in.SetLimit(101)
	in.SetNow(time.Now().UTC())
	return in
}
func (x *execution) retentionRead(ctx context.Context, in *rr.Input) ([]*rr.Record, error) {
	out, err := readGraph[rr.Output](ctx, x.invoke, graphTarget[rr.ReaderComponent]("reader", "GET", "retention"), in, false)
	if err != nil {
		return nil, err
	}
	return out.Data, nil
}
func (x *execution) retention(ctx context.Context, in *Input, out *Output) error {
	c := in.RetentionCandidate
	if x.thread == nil || *x.thread != c.Thread || c.IntegrationID != x.scope {
		return gateway.ErrConflict
	}
	if in.Action == "retention_begin" {
		return x.beginRetention(ctx, in, out)
	}
	if in.Limit <= 0 {
		return gateway.ErrConflict
	}
	switch c.Kind {
	case gateway.RetentionContent:
		return x.retentionContent(ctx, c, in.Limit, in.At, out)
	case gateway.RetentionTechnical:
		return x.retentionTechnical(ctx, c, in.Limit, in.At, out)
	case gateway.RetentionConversation, gateway.RetentionResume:
		return x.retentionContext(ctx, c, in.Limit, in.At, out)
	default:
		return gateway.ErrConflict
	}
}

// All owners and inactivity are checked once, while the physical owner is held.
// Subsequent chunks follow durable state, even when configuration has changed.
func (x *execution) beginRetention(ctx context.Context, in *Input, out *Output) error {
	c := in.RetentionCandidate
	// A completed native transaction may lose its acknowledgement. Retrying the
	// same anchor must resume its durable marker, even after policy removal.
	existing, err := x.retentionRead(ctx, retentionInput("anchor", c))
	if err != nil {
		return err
	}
	if len(existing) == 0 {
		return nil
	}
	marked := existing[0]
	if int64(deref(marked.IntegrationId)) != c.IntegrationID || deref(marked.SlackAppId) != c.Thread.AppID || deref(marked.SlackWorkspaceId) != c.Thread.WorkspaceID || deref(marked.SlackChannelId) != c.Thread.ChannelID || deref(marked.SlackThreadRootMessageId) != c.Thread.RootTS {
		return gateway.ErrConflict
	}
	if marked.StartedAt != nil {
		out.RetentionBegun = marked.DeletedAt == nil
		return nil
	}
	policies := map[string]gateway.RetentionPolicy{}
	for _, p := range in.RetentionPolicies {
		policies[p.Name] = p
	}
	q := retentionInput("bindings", c)
	var latest time.Time
	var period time.Duration
	var anchor *rr.Record
	for {
		rows, err := x.retentionRead(ctx, q)
		if err != nil {
			return err
		}
		for _, r := range rows {
			if r.StartedAt != nil {
				return nil
			}
			p, ok := policies[deref(r.IntegrationName)]
			if !ok || !p.Enabled {
				return nil
			}
			period = max(period, p.InactiveRetention)
			if deref(r.RecordedAt).After(latest) {
				latest = deref(r.RecordedAt)
			}
			if int64(deref(r.Id)) == c.BindingID {
				anchor = r
			}
		}
		if len(rows) < 101 {
			break
		}
		q.SetAfterID(int64(deref(rows[len(rows)-1].Id)))
	}
	q = retentionInput("owners", c)
	for {
		rows, err := x.retentionRead(ctx, q)
		if err != nil {
			return err
		}
		for _, r := range rows {
			p, ok := policies[deref(r.IntegrationName)]
			if !ok || !p.Enabled {
				return nil
			}
			period = max(period, p.InactiveRetention)
		}
		if len(rows) < 101 {
			break
		}
		q.SetAfterID(int64(deref(rows[len(rows)-1].Id)))
	}
	if anchor == nil || period <= 0 || !latest.Before(in.At.Add(-period)) {
		return nil
	}
	command := &rp.Input{}
	command.SetBindingID(c.BindingID)
	command.SetAt(timestamp(in.At))
	if err := writeGraph(ctx, x.invoke, graphTarget[rp.WriterComponent]("writer", "PATCH", "retention/bindings"), command); err != nil {
		return err
	}
	out.RetentionBegun = true
	return nil
}

func (x *execution) retentionDelete(ctx context.Context, table string, rows []*rr.Record, limit int) (int, error) {
	if len(rows) > limit {
		rows = rows[:limit]
	}
	if len(rows) == 0 {
		return 0, nil
	}
	keys := make([]*retentionmodel.Key, len(rows))
	for n, r := range rows {
		keys[n] = &retentionmodel.Key{ID: int64(deref(r.Id))}
	}
	in := &rd.Input{}
	in.SetTable(table)
	in.SetRows(keys)
	in.SetBatchSize(len(keys))
	if err := writeGraph(ctx, x.invoke, graphTarget[rd.WriterComponent]("writer", "PATCH", "retention/rows"), in); err != nil {
		return 0, err
	}
	// The selected immutable keys bound the physical write count before drain.
	return len(keys), nil
}

func (x *execution) retentionContext(ctx context.Context, c gateway.RetentionCandidate, limit int, now time.Time, out *Output) error {
	rows, err := x.retentionRead(ctx, retentionInput("anchor", c))
	if err != nil {
		return err
	}
	if len(rows) == 0 || rows[0].DeletedAt != nil || rows[0].StartedAt == nil {
		out.RetentionResult.Done = true
		return nil
	}
	anchor := rows[0]
	if deref(anchor.SlackAppId) != c.Thread.AppID || deref(anchor.SlackWorkspaceId) != c.Thread.WorkspaceID || deref(anchor.SlackChannelId) != c.Thread.ChannelID || deref(anchor.SlackThreadRootMessageId) != c.Thread.RootTS {
		return gateway.ErrConflict
	}
	for _, phase := range []struct{ mode, table string }{
		{"delivery_attempts", "slack_delivery_attempt"}, {"resolutions", "slack_delivery_resolution"}, {"outgoing", "slack_outgoing_message"}, {"attempts", "backend_login_attempt"}, {"elicitations", "gateway_elicitation"}, {"attachments", "gateway_job_attachment"}, {"publications", "slack_agent_session_publication"}, {"jobs", "gateway_job"}, {"other_bindings", "conversation_binding"},
	} {
		q := retentionInput(phase.mode, c)
		q.SetLimit(limit)
		rows, err := x.retentionRead(ctx, q)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			continue
		}
		count, err := x.retentionDelete(ctx, phase.table, rows, limit)
		out.RetentionResult.Rows = count
		return err
	}
	command := &rp.FinishInput{}
	command.SetBindingID(c.BindingID)
	command.SetAt(timestamp(now))
	if err := writeGraph(ctx, x.invoke, graphTarget[rp.FinishComponent]("finish", "PATCH", "retention/bindings/finish"), command); err != nil {
		return err
	}
	out.RetentionResult = gateway.RetentionResult{Rows: 1, Done: true}
	return nil
}

func (x *execution) retentionContent(ctx context.Context, c gateway.RetentionCandidate, limit int, now time.Time, out *Output) error {
	q := retentionInput("content", c)
	q.SetJobID(c.JobID)
	q.SetCutoff(now)
	rows, err := x.retentionRead(ctx, q)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		out.RetentionResult.Done = true
		return nil
	}
	// Child metadata is content too. Delete it explicitly so the physical
	// row budget cannot be bypassed by a parent CASCADE or purge marker.
	q = retentionInput("content_elicitations", c)
	q.SetLimit(limit)
	q.SetJobID(c.JobID)
	elicitations, err := x.retentionRead(ctx, q)
	if err != nil {
		return err
	}
	if len(elicitations) > 0 {
		out.RetentionResult.Rows, err = x.retentionDelete(ctx, "gateway_elicitation", elicitations, limit)
		return err
	}
	q = retentionInput("content_attachments", c)
	q.SetLimit(limit)
	q.SetJobID(c.JobID)
	attachments, err := x.retentionRead(ctx, q)
	if err != nil {
		return err
	}
	if len(attachments) > 0 {
		out.RetentionResult.Rows, err = x.retentionDelete(ctx, "gateway_job_attachment", attachments, limit)
		return err
	}
	// Diagnostic descriptions may quote response content. Clear each attempt
	// leaf under the same physical row budget before marking its parent purged.
	q = retentionInput("content_attempts", c)
	q.SetLimit(limit)
	q.SetJobID(c.JobID)
	attempts, err := x.retentionRead(ctx, q)
	if err != nil {
		return err
	}
	if len(attempts) > 0 {
		command := &rc.AttemptsInput{}
		cleared := make([]*rc.AttemptContent, 0, len(attempts))
		for _, attempt := range attempts {
			row := &rc.AttemptContent{}
			row.SetId(deref(attempt.Id))
			row.SetDetails(nil)
			cleared = append(cleared, row)
		}
		command.SetRows(cleared)
		if err = writeGraph(ctx, x.invoke, graphTarget[rc.AttemptsComponent]("attempts", "PATCH", "retention/content/attempts"), command); err != nil {
			return err
		}
		out.RetentionResult.Rows = len(attempts)
		return nil
	}
	q = retentionInput("content_parts", c)
	q.SetLimit(limit)
	q.SetJobID(c.JobID)
	parts, err := x.retentionRead(ctx, q)
	if err != nil {
		return err
	}
	if len(parts) > limit {
		parts = parts[:limit]
	}
	count := len(parts)
	if count > 0 {
		in := &rc.Input{}
		in.SetJobID(c.JobID)
		in.SetFirstID(int64(deref(parts[0].Id)))
		in.SetLastID(int64(deref(parts[count-1].Id)))
		if err = writeGraph(ctx, x.invoke, graphTarget[rc.WriterComponent]("writer", "PATCH", "retention/content"), in); err != nil {
			return err
		}
	}
	out.RetentionResult.Rows = count
	if count < limit {
		command := &rc.JobInput{}
		command.SetJobID(c.JobID)
		command.SetAt(timestamp(now))
		if err := writeGraph(ctx, x.invoke, graphTarget[rc.JobComponent]("job", "PATCH", "retention/content/job"), command); err != nil {
			return err
		}
		out.RetentionResult.Rows++
		out.RetentionResult.Done = true
	}
	return nil
}

func (x *execution) retentionTechnical(ctx context.Context, c gateway.RetentionCandidate, limit int, now time.Time, out *Output) error {
	q := retentionInput("technical_job", c)
	q.SetCutoff(c.At.Add(time.Millisecond))
	q.SetNow(now)
	q.SetJobID(c.JobID)
	rows, err := x.retentionRead(ctx, q)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		out.RetentionResult.Done = true
		return nil
	}
	if rows[0].BindingId != 0 || (deref(rows[0].State) != "completed" && deref(rows[0].State) != "rejected") {
		out.RetentionResult.Done = true
		return nil
	}
	for _, phase := range []struct{ mode, table string }{
		{"delivery_attempts", "slack_delivery_attempt"}, {"resolutions", "slack_delivery_resolution"}, {"outgoing", "slack_outgoing_message"}, {"attempts", "backend_login_attempt"}, {"elicitations", "gateway_elicitation"}, {"attachments", "gateway_job_attachment"}, {"technical_publications", "slack_agent_session_publication"}, {"jobs", "gateway_job"},
	} {
		q = retentionInput(phase.mode, c)
		q.SetJobID(c.JobID)
		q.SetCutoff(c.At.Add(time.Millisecond))
		q.SetLimit(limit)
		rows, err := x.retentionRead(ctx, q)
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			continue
		}
		count, err := x.retentionDelete(ctx, phase.table, rows, limit)
		out.RetentionResult.Rows = count
		out.RetentionResult.Done = phase.mode == "jobs"
		return err
	}
	// A foreign publication may deliberately keep the old source. Never retarget it.
	out.RetentionResult.Done = true
	return nil
}
