package gateway

import "context"

// UserPolicy retains the same Slack admission rules as ConfiguredPolicy while
// resolving execution authority from the original author's linked session.
type UserPolicy struct {
	Route          Route
	Directory      SlackDirectory
	Authentication UserAuthentication
}

func (p UserPolicy) slack() ConfiguredPolicy {
	return ConfiguredPolicy{Route: p.Route, Directory: p.Directory}
}

func validateUserBinding(m Message, binding *ConversationBinding) error {
	if m.MessageSurface() != SurfaceDirectMessage {
		return ErrDenied
	}
	if binding != nil && (binding.ThreadKey != m.ThreadKey || binding.Mode != "slack_user" || binding.PrincipalID == "" || binding.OwnerID != m.AuthorID) {
		return ErrDenied
	}
	return nil
}

func (p UserPolicy) Authorize(ctx context.Context, m Message, binding *ConversationBinding) (Decision, error) {
	if err := validateUserBinding(m, binding); err != nil {
		return Decision{}, err
	}
	if err := p.slack().authorizeSlack(ctx, m, false); err != nil {
		return Decision{}, err
	}
	if p.Authentication == nil {
		return Decision{}, ErrUserAuthenticationUnavailable
	}
	expected := ""
	if binding != nil {
		expected = binding.PrincipalID
	}
	principal, err := p.Authentication.Resolve(ctx, m.AuthorID, expected)
	if err != nil {
		return Decision{}, err
	}
	if principal == "" {
		return Decision{}, ErrDenied
	}
	if expected != "" && principal != expected {
		return Decision{}, &BackendAccountMismatchError{ExpectedPrincipalID: expected, ActualPrincipalID: principal}
	}
	return Decision{Mode: "slack_user", PrincipalID: principal, OwnerID: m.AuthorID}, nil
}

func (p UserPolicy) AuthorizeDelivery(ctx context.Context, d DeliveryContext, fresh bool) error {
	if d.Message.JobKind.IsAccount() {
		return p.slack().AuthorizeDelivery(ctx, d, fresh)
	}
	if d.Kind == DeliveryAuthenticationNotice && !d.IntegrationActive {
		return ErrDenied
	}
	if d.Kind == DeliveryIntegrationNotice && !d.IntegrationActive && IntegrationTermination(d.TerminationReason) && d.IntegrationIdentityMode != "slack_user" {
		return (ConfiguredPolicy{Route: p.Route, Directory: p.Directory, PrincipalID: d.IntegrationPrincipalID}).AuthorizeDelivery(ctx, d, fresh)
	}
	if err := validateUserBinding(d.Message, d.ConversationBinding); err != nil {
		return err
	}
	// A durable locally-generated sign-in notice must be deliverable before the
	// user has a session. Already-produced replies retain their original owner
	// and require current Slack admission, not another backend login.
	return p.slack().authorizeSlack(ctx, d.Message, fresh)
}

func (p UserPolicy) AuthorizeAccount(ctx context.Context, m Message) error {
	return p.slack().AuthorizeAccount(ctx, m)
}
