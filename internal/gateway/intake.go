package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

type Intake struct {
	Store      Store
	StatusMode StatusMode
	Route      Route
	Backend    BackendLifecycle
	Slack      SlackAvailability
}

// A complete outage and recovery can occur while work waits for its thread
// owner or performs I/O. Never admit an earlier prompt on the new connection.
func slackInterrupted(slack SlackAvailability, epoch uint64) bool {
	return slack != nil && (slack.Blocked() || slack.Epoch() != epoch)
}

// Route is a local allowlist, independent of conversation authorization. A
// future per-user policy/IdP must never be called on the transport ACK path.
type Route struct {
	AppID, WorkspaceID string
	Resolver           *ChannelPolicyResolver
}

func (r Route) AllowsChannel(workspace, channel string) bool {
	if r.AppID == "" || r.WorkspaceID == "" || workspace != r.WorkspaceID || channel == "" {
		return false
	}
	if r.Resolver != nil {
		p := r.Resolver.Resolve(channel)
		return p.RouteAllowed && p.Present
	}
	return false
}

func (r Route) Allows(m Message) bool {
	if m.AppID == "" || m.AppID != r.AppID || m.WorkspaceID == "" || m.WorkspaceID != r.WorkspaceID || m.ChannelID == "" {
		return false
	}
	switch m.MessageSurface() {
	case SurfaceChannel:
		return r.AllowsChannel(m.WorkspaceID, m.ChannelID)
	case SurfaceDirectMessage:
		if r.Resolver != nil {
			p := r.Resolver.ResolveDirectMessages()
			return p.Enabled && p.RouteAllowed && p.Present
		}
		return false
	default:
		return false
	}
}

func (i Intake) Accept(ctx context.Context, m Message) (AcceptResult, error) {
	if !i.Route.Allows(m) || (m.MessageSurface() == SurfaceChannel && !m.Mentioned) || m.Bot || m.Edited || m.Deleted || m.ExternalShared {
		return AcceptResult{Ignored: true}, nil
	}
	if m.AppID == "" || m.EventID == "" || m.WorkspaceID == "" || m.ChannelID == "" ||
		m.RootTS == "" || m.MessageTS == "" || m.AuthorID == "" {
		return AcceptResult{}, fmt.Errorf("incomplete normalized event")
	}
	m.Text = strings.TrimSpace(m.Text)
	if len(m.Files) != 0 {
		m.HasAttachments = true
	}
	m.JobKind = ClassifyJob(m)
	m.StatusMode = i.StatusMode
	// Keep the arrival disposition even if readiness changes while queued.
	var epoch uint64
	if i.Slack != nil {
		epoch = i.Slack.Epoch()
		if i.Slack.Blocked() {
			m.BackendReason = SlackUnavailableReason
		}
	}
	if !m.JobKind.IsAccount() && m.BackendReason == "" && i.Backend != nil {
		m.BackendReason = BackendReason(i.Backend.State())
	}
	store := ForThread(i.Store, m.PhysicalThread())
	var inserted bool
	err := InThread(ctx, store, func(local Store) error {
		enqueue := func() error {
			if slackInterrupted(i.Slack, epoch) {
				m.BackendReason = SlackUnavailableReason
			}
			var err error
			inserted, err = local.Enqueue(ctx, m)
			// A concurrent sweep may have scanned this key before the insert
			// committed. Finish the new prompt before releasing its owner.
			if err == nil && inserted && !m.JobKind.IsAccount() && m.BackendReason == "" && slackInterrupted(i.Slack, epoch) {
				return local.FailUnstarted(ctx, SlackUnavailableReason)
			}
			return err
		}
		if m.JobKind.IsAccount() || i.Backend == nil || m.BackendReason != "" {
			return enqueue()
		}
		err := i.Backend.WithReady(enqueue)
		if errors.Is(err, ErrBackendUnavailable) {
			m.BackendReason = BackendReason(i.Backend.State())
			if m.BackendReason == "" {
				m.BackendReason = "backend_unavailable"
			}
			return enqueue()
		}
		return err
	})
	if err != nil {
		return AcceptResult{}, err
	}
	return AcceptResult{Accepted: true, Duplicate: !inserted}, nil
}
