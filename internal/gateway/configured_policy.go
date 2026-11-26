package gateway

import "context"

// ConfiguredPolicy keeps shared execution identity independent of the Slack
// author, role and channel-specific permission to start or continue a turn.
type ConfiguredPolicy struct {
	Route       Route
	PrincipalID string
	Directory   SlackDirectory
}

func (p ConfiguredPolicy) Authorize(ctx context.Context, m Message, b *ConversationBinding) (Decision, error) {
	return p.authorize(ctx, m, b, false)
}

func (p ConfiguredPolicy) AuthorizeDelivery(ctx context.Context, d DeliveryContext, fresh bool) error {
	if d.Message.JobKind.IsAccount() {
		if !d.IntegrationActive || d.Kind != DeliveryAuthenticationNotice || d.Message.MessageSurface() != SurfaceDirectMessage {
			return ErrDenied
		}
		return p.authorizeSlack(ctx, d.Message, fresh)
	}
	if d.Kind == DeliveryAuthenticationNotice {
		return ErrDenied // A fixed-account integration cannot issue user-login links.
	}
	if d.Kind == DeliveryIntegrationNotice && !d.IntegrationActive && IntegrationTermination(d.TerminationReason) {
		if d.IntegrationIdentityMode == "slack_user" {
			if err := validateUserBinding(d.Message, d.ConversationBinding); err != nil {
				return err
			}
			return p.authorizeSlack(ctx, d.Message, fresh)
		}
		// A configuration change may replace the backend principal while the
		// same Slack bot remains available to close old work. Preserve that
		// work's execution identity and author, but still use the current Slack
		// routing/access policy and recheck all channel/DM metadata below.
		if d.IntegrationPrincipalID == "" {
			return ErrDenied
		}
		p.PrincipalID = d.IntegrationPrincipalID
	}
	_, err := p.authorize(ctx, d.Message, d.ConversationBinding, fresh)
	return err
}

func (p ConfiguredPolicy) AuthorizeAccount(ctx context.Context, m Message) error {
	if !m.JobKind.IsAccount() || m.MessageSurface() != SurfaceDirectMessage {
		return ErrDenied
	}
	return p.authorizeSlack(ctx, m, false)
}

func (p ConfiguredPolicy) authorize(ctx context.Context, m Message, b *ConversationBinding, fresh bool) (Decision, error) {
	if p.PrincipalID == "" {
		return Decision{}, ErrDenied
	}
	d := Decision{Mode: "shared_channel", PrincipalID: p.PrincipalID, OwnerID: p.PrincipalID}
	if b != nil && (b.ThreadKey != m.ThreadKey || b.Decision != d) {
		return Decision{}, ErrDenied
	}
	if err := p.authorizeSlack(ctx, m, fresh); err != nil {
		return Decision{}, err
	}
	return d, nil
}

// authorizeSlack is shared by both execution-identity strategies. It validates
// transport facts and current Slack access without authenticating a backend.
func (p ConfiguredPolicy) authorizeSlack(ctx context.Context, m Message, fresh bool) error {
	if p.Route.Resolver == nil || !p.Route.Allows(m) || m.ExternalShared || m.AuthorID == "" || m.Bot || m.Edited || m.Deleted {
		return ErrDenied
	}
	policy := p.Route.Resolver.Resolve(m.ChannelID)
	if m.MessageSurface() == SurfaceDirectMessage {
		policy = p.Route.Resolver.ResolveDirectMessages()
	}
	if !policy.AllowsUser(m.AuthorID) {
		return ErrDenied
	}
	if p.Directory == nil {
		return ErrMetadataUnavailable
	}
	channel, err := p.Directory.Channel(ctx, m.WorkspaceID, m.ChannelID, fresh)
	if err != nil {
		return err
	}
	if channel.WorkspaceID != m.WorkspaceID || channel.ID != m.ChannelID || channel.MPIM || channel.ExternalShared || channel.PendingExternalShared {
		return ErrDenied
	}
	if m.MessageSurface() == SurfaceDirectMessage {
		if !channel.IM || channel.PeerID != m.AuthorID {
			return ErrDenied
		}
	} else if channel.IM || !channel.Member || channel.Archived || (channel.Private && !policy.AllowPrivate) {
		return ErrDenied
	}
	user, err := p.Directory.User(ctx, m.WorkspaceID, m.AuthorID)
	if err != nil {
		return err
	}
	if user.ID != m.AuthorID || user.WorkspaceID != m.WorkspaceID || user.Deleted || user.Bot {
		return ErrDenied
	}
	if policy.UserScope == "workspace_members_only" && (user.Guest || user.SingleChannelGuest) {
		return ErrDenied
	}
	return nil
}
