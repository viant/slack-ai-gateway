package workflow

import (
	"context"
	"regexp"
	"time"

	dr "github.com/viant/slack-ai-gateway/internal/datly/deliveries/read"
	dw "github.com/viant/slack-ai-gateway/internal/datly/deliveries/write"
	"github.com/viant/slack-ai-gateway/internal/gateway"
)

var slackTimestamp = regexp.MustCompile(`^[0-9]+\.[0-9]+$`)

func (x *execution) deliveries(ctx context.Context, in *Input, out *Output) error {
	q := &dr.Input{}
	q.SetMode("key")
	if in.Action == "claim_delivery" {
		q.SetMode("claim")
		q.SetNow(timestamp(time.Now()))
	} else if in.Action == "delivery_context" {
		q.SetID(in.SlackOutgoingMessage.ID)
	} else {
		q.SetID(in.ID)
	}
	rows, err := x.readDeliveries(ctx, q, in.Action != "delivery_context")
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		if in.Action == "claim_delivery" {
			return nil
		}
		return gateway.ErrConflict
	}
	d := rows[0]
	if in.Action == "finish_delivery" {
		return x.finishDelivery(ctx, d, in, out)
	}
	if in.Action == "delivery_context" {
		asserted := in.SlackOutgoingMessage
		k := gateway.ThreadKey{WorkspaceID: d.SlackWorkspaceId, ChannelID: d.SlackChannelId, RootTS: d.SlackThreadRootMessageId}
		if int64(d.JobId) != asserted.JobID || k != asserted.ThreadKey || d.GatewayJob == nil {
			return gateway.ErrConflict
		}
		job, e := x.publicationJob(ctx, int64(d.JobId), false)
		if e != nil {
			return e
		}
		out.Context, err = contextFromJob(job)
		if err == nil {
			out.Context.Kind = d.SlackMessageKind
		}
		return err
	}
	now := timestamp(time.Now())
	row := &dw.SlackOutgoingMessage{}
	row.SetId(d.Id)
	row.SetUpdatedAt(now)
	switch in.Action {
	case "claim_delivery":
		if d.SlackDeliveryState != "pending" && d.SlackDeliveryState != "delivery_unknown" && d.SlackDeliveryState != "failed" {
			return nil
		}
		if d.GatewayJob == nil {
			return gateway.ErrConflict
		}
		finalize := d.SlackDeliveryState == "failed" || d.SlackDeliveryAttempts >= gateway.MaxDeliveryAttempts
		if d.SlackDeliveryState == "delivery_unknown" && !finalize {
			retry := d.UpdatedAt.Add(gateway.DeliveryRetryDelay(d.SlackDeliveryAttempts))
			if d.SlackDeliveryNextAttemptAt != nil && d.SlackDeliveryNextAttemptAt.After(retry) {
				retry = *d.SlackDeliveryNextAttemptAt
			}
			if retry.After(now) {
				row.SetSlackDeliveryState("pending")
				row.SetSlackDeliveryNextAttemptAt(timePointer(retry))
				if err := x.writeDeliveries(ctx, []*dw.SlackOutgoingMessage{row}); err != nil {
					return err
				}
				x.affectProgress(deliveryThread(d))
				return nil
			}
		}
		attempts := d.SlackDeliveryAttempts
		state := d.SlackDeliveryState
		if !finalize {
			state = "sending"
			row.SetSlackDeliveryState(state)
			row.SetSlackDeliveryNextAttemptAt(nil)
			attempts++
			row.SetSlackDeliveryAttempts(attempts)
			row.SetDeliveryAttempts([]*dw.SlackDeliveryAttempt{startDeliveryAttempt(d, attempts, now)})
		}
		out.SlackOutgoingMessage = &gateway.SlackOutgoingMessage{ID: int64(d.Id), JobID: int64(d.JobId), ParentOutgoingMessageID: int64(deref(d.ParentOutgoingMessageId)), MarkdownSplitDepth: d.MarkdownSplitDepth, ContextOwned: d.GatewayJob.ConversationBindingId != nil, ConversationBindingID: int64(deref(d.GatewayJob.ConversationBindingId)), ThreadKey: gateway.ThreadKey{WorkspaceID: d.SlackWorkspaceId, ChannelID: d.SlackChannelId, RootTS: d.SlackThreadRootMessageId}, Surface: gateway.MessageSurface(d.GatewayJob.SlackConversationType), Part: d.SlackMessageIndex, Kind: d.SlackMessageKind, Text: deref(d.SlackMessageText), Blocks: deref(d.SlackMessageBlocks), Format: gateway.ReplyFormat(d.SlackMessageFormat), State: state, SlackTS: d.SlackMessageId, Attempts: attempts, FinalizeOnly: finalize}
		if finalize {
			// A local finalization is not an interrupted Slack POST. Preserve
			// the durable legacy failure if the process stops before its receipt.
			return nil
		}
	case "delivered":
		if d.SlackDeliveryState != "sending" || in.Text == "" {
			return gateway.ErrConflict
		}
		row.SetSlackDeliveryState("delivered")
		row.SetSlackMessageId(in.Text)
	case "delivery_unknown":
		if d.SlackDeliveryState != "sending" {
			return gateway.ErrConflict
		}
		row.SetSlackDeliveryState("delivery_unknown")
	case "retry_delivery":
		if d.SlackDeliveryState != "sending" {
			return gateway.ErrConflict
		}
		row.SetSlackDeliveryState("pending")
		row.SetSlackDeliveryNextAttemptAt(timePointer(in.At))
	case "fail_delivery":
		if d.SlackDeliveryState != "sending" {
			return gateway.ErrConflict
		}
		row.SetSlackDeliveryState("failed")
	case "resolve_delivery":
		if in.ID <= 0 || d.SlackDeliveryState != "delivery_unknown" {
			return gateway.ErrConflict
		}
		switch in.Kind {
		case "delivered":
			if !slackTimestamp.MatchString(in.Text) || in.AcceptDuplicateRisk {
				return gateway.ErrConflict
			}
			row.SetSlackDeliveryState("delivered")
		case "retry":
			if d.IntegrationActive == 0 && d.SlackMessageKind != gateway.DeliveryIntegrationNotice {
				return gateway.ErrConflict
			}
			if !in.AcceptDuplicateRisk || in.Text != "" {
				return gateway.ErrConflict
			}
			row.SetSlackDeliveryState("pending")
		default:
			return gateway.ErrConflict
		}
		row.SetSlackMessageId(in.Text)
		row.SetSlackDeliveryNextAttemptAt(nil)
		row.SetSlackDeliveryResolutions([]*dw.SlackDeliveryResolution{{OutgoingMessageId: d.Id, ResolutionAction: in.Kind, SlackMessageId: in.Text, DuplicateDeliveryRiskAccepted: boolInt(in.AcceptDuplicateRisk), CreatedAt: now}})
	default:
		return gateway.ErrConflict
	}
	if in.Action != "claim_delivery" && in.Action != "resolve_delivery" {
		if attempt := legacyDeliveryReceipt(d, in, now); attempt != nil {
			row.SetDeliveryAttempts([]*dw.SlackDeliveryAttempt{attempt})
		}
	}
	if err = x.writeDeliveries(ctx, []*dw.SlackOutgoingMessage{row}); err != nil {
		return err
	}
	account := d.GatewayJob != nil && gateway.JobKind(d.GatewayJob.GatewayJobKind).IsAccount()
	out.AccountWork = account
	if !account {
		x.affectProgress(gateway.PhysicalThreadKey{AppID: d.SlackAppId, WorkspaceID: d.SlackWorkspaceId, ChannelID: d.SlackChannelId, RootTS: d.SlackThreadRootMessageId})
	}
	if !account && (in.Action == "delivered" || in.Action == "resolve_delivery" && in.Kind == "delivered") {
		if d.GatewayJob == nil {
			return gateway.ErrConflict
		}
		return x.touchBinding(ctx, deref(d.GatewayJob.ConversationBindingId), now)
	}
	return nil
}
