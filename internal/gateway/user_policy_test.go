package gateway

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type userAuthentication028 struct {
	principals  map[string]string
	errors      map[string]error
	resolves    []ExecutionIdentity
	required    []int64
	unavailable []int64
}

func (a *userAuthentication028) Resolve(_ context.Context, user, expected string) (string, error) {
	a.resolves = append(a.resolves, ExecutionIdentity{PrincipalID: expected, SlackUserID: user})
	if err := a.errors[user]; err != nil {
		return "", err
	}
	if a.principals[user] == "" {
		return "", ErrUserAuthenticationRequired
	}
	return a.principals[user], nil
}
func (a *userAuthentication028) RequireLogin(_ context.Context, j *GatewayJob) error {
	a.required = append(a.required, j.ID)
	return nil
}
func (a *userAuthentication028) Unavailable(_ context.Context, j *GatewayJob) error {
	a.unavailable = append(a.unavailable, j.ID)
	return nil
}

func (a *userAuthentication028) Account(context.Context, *GatewayJob) error { return nil }

func userPolicy028(t *testing.T, auth UserAuthentication) (UserPolicy, Message, *policyDirectory) {
	t.Helper()
	r := resolver(t, ChannelScope{}, AccessRules{DirectMessages: &DirectMessageRule{Enabled: true, Users: &UserRule{Scope: "workspace_members_only"}}})
	m := Message{AppID: "A", ThreadKey: ThreadKey{WorkspaceID: "T", ChannelID: "D", RootTS: "100.1"}, Surface: SurfaceDirectMessage, AuthorID: "alice", Text: "hello"}
	d := &policyDirectory{channel: ChannelInfo{WorkspaceID: "T", ID: "D", IM: true, PeerID: "alice"}, user: UserInfo{WorkspaceID: "T", ID: "alice"}}
	return UserPolicy{Route: Route{AppID: "A", WorkspaceID: "T", Resolver: r}, Directory: d, Authentication: auth}, m, d
}

func TestUserPolicyUsesOriginalSlackIdentityAndBoundBackendSubject(t *testing.T) {
	auth := &userAuthentication028{principals: map[string]string{"alice": "backend-shared", "bob": "backend-shared"}}
	p, m, directory := userPolicy028(t, auth)
	d, err := p.Authorize(context.Background(), m, nil)
	if err != nil || d != (Decision{Mode: "slack_user", PrincipalID: "backend-shared", OwnerID: "alice"}) {
		t.Fatalf("wrong individual identity: %+v, %v", d, err)
	}
	binding := &ConversationBinding{ThreadKey: m.ThreadKey, Decision: d}
	if _, err := p.Authorize(context.Background(), m, binding); err != nil {
		t.Fatal(err)
	}
	if got := auth.resolves[len(auth.resolves)-1]; got.PrincipalID != "backend-shared" || got.SlackUserID != "alice" {
		t.Fatalf("wrong credential namespace: %+v", got)
	}
	auth.principals["alice"] = "different-account"
	_, err = p.Authorize(context.Background(), m, binding)
	var mismatch *BackendAccountMismatchError
	if !errors.Is(err, ErrDenied) || !errors.As(err, &mismatch) || mismatch.ExpectedPrincipalID != "backend-shared" || mismatch.ActualPrincipalID != "different-account" {
		t.Fatalf("changed account took over thread: %v", err)
	}
	// The same backend subject never makes another Slack author the owner.
	m.AuthorID = "bob"
	directory.channel.PeerID, directory.user.ID = "bob", "bob"
	before := len(auth.resolves)
	if _, err := p.Authorize(context.Background(), m, binding); !errors.Is(err, ErrDenied) || len(auth.resolves) != before {
		t.Fatal("different Slack author reached another owner's credential")
	}
	d, err = p.Authorize(context.Background(), m, nil)
	if err != nil || d.OwnerID != "bob" || d.PrincipalID != "backend-shared" {
		t.Fatalf("same-subject separate author rejected: %+v %v", d, err)
	}
}

func TestUserPolicyChecksSlackBeforeRequiringLogin(t *testing.T) {
	for _, tc := range []struct {
		name  string
		alter func(*Message, *policyDirectory)
	}{
		{"guest", func(_ *Message, d *policyDirectory) { d.user.Guest = true }},
		{"deleted", func(_ *Message, d *policyDirectory) { d.user.Deleted = true }},
		{"foreign_workspace", func(m *Message, _ *policyDirectory) { m.WorkspaceID = "other" }},
		{"channel", func(m *Message, _ *policyDirectory) { m.Surface = SurfaceChannel }},
		{"wrong_dm_peer", func(_ *Message, d *policyDirectory) { d.channel.PeerID = "bob" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			auth := &userAuthentication028{}
			p, m, d := userPolicy028(t, auth)
			tc.alter(&m, d)
			if _, err := p.Authorize(context.Background(), m, nil); !errors.Is(err, ErrDenied) || len(auth.resolves) != 0 {
				t.Fatalf("inadmissible Slack event reached login: %v", err)
			}
		})
	}
}

func TestUserDeliveryDoesNotRequireLiveBackendSession(t *testing.T) {
	auth := &userAuthentication028{errors: map[string]error{"alice": ErrUserAuthenticationRequired}}
	p, m, d := userPolicy028(t, auth)
	for _, kind := range []string{DeliveryAuthenticationNotice, DeliveryResponse} {
		metadata := DeliveryContext{Message: m, Kind: kind, IntegrationActive: true}
		if kind == DeliveryResponse {
			metadata.ConversationBinding = &ConversationBinding{ThreadKey: m.ThreadKey, Decision: Decision{Mode: "slack_user", PrincipalID: "backend-alice", OwnerID: "alice"}}
		}
		if err := p.AuthorizeDelivery(context.Background(), metadata, true); err != nil {
			t.Fatalf("durable notice/reply required backend session: %v", err)
		}
	}
	if len(auth.resolves) != 0 {
		t.Fatal("delivery attempted a backend login")
	}
	d.user.Guest = true
	if err := p.AuthorizeDelivery(context.Background(), DeliveryContext{Message: m, Kind: DeliveryAuthenticationNotice, IntegrationActive: true}, true); !errors.Is(err, ErrDenied) {
		t.Fatal("sign-in notice bypassed Slack guest exclusion")
	}
}

func TestAuthenticationStatusDescribesSubmissionAccurately(t *testing.T) {
	for _, mode := range []StatusMode{StatusMessage, StatusAgentSession, StatusHybrid} {
		for _, phase := range []string{"authentication_required", "authentication_unavailable"} {
			for _, submitted := range []bool{false, true} {
				s := GatewayJobProgress{Mode: mode, Submitted: submitted, Phase: phase, CreatedAt: time.Now()}
				text := StatusText(s, time.Now(), "")
				if submitted && (!strings.Contains(text, "existing request") || !strings.Contains(text, "not be submitted again")) {
					t.Fatalf("submitted request lost reconciliation guidance: %s", text)
				}
				if !submitted && !strings.Contains(text, "not submitted") {
					t.Fatalf("unsubmitted question appeared running: %s", text)
				}
				if !submitted && phase == "authentication_required" && !strings.Contains(text, "send your question again") {
					t.Fatalf("unsubmitted question lost resend guidance: %s", text)
				}
			}
		}
	}
}

func TestAuthenticationNoticesCannotOutliveTheirAssignment(t *testing.T) {
	p, m, directory := userPolicy028(t, &userAuthentication028{})
	notice := DeliveryContext{Message: m, Kind: DeliveryAuthenticationNotice, IntegrationIdentityMode: "slack_user"}
	shared := ConfiguredPolicy{Route: p.Route, Directory: directory, PrincipalID: "service"}
	if err := p.AuthorizeDelivery(context.Background(), notice, true); !errors.Is(err, ErrDenied) {
		t.Fatal("retired assignment could issue a user-login link")
	}
	notice.IntegrationActive = true
	if err := shared.AuthorizeDelivery(context.Background(), notice, true); !errors.Is(err, ErrDenied) {
		t.Fatal("shared-account mode could deliver a stale user-login link")
	}
	// The safe final closure still belongs to the historical owner; changing
	// modes must not require credentials from the retired backend identity.
	notice.Kind = DeliveryIntegrationNotice
	notice.IntegrationActive = false
	notice.TerminationReason = "integration_changed"
	notice.ConversationBinding = &ConversationBinding{ThreadKey: m.ThreadKey, Decision: Decision{Mode: "slack_user", PrincipalID: "backend-alice", OwnerID: "alice"}}
	if err := shared.AuthorizeDelivery(context.Background(), notice, true); err != nil {
		t.Fatalf("shared mode could not close a historical individual assignment: %v", err)
	}
	notice.IntegrationIdentityMode = "shared"
	notice.IntegrationPrincipalID = "previous-service"
	notice.ConversationBinding.Decision = Decision{Mode: "shared_channel", PrincipalID: "previous-service", OwnerID: "previous-service"}
	if err := p.AuthorizeDelivery(context.Background(), notice, true); err != nil {
		t.Fatalf("individual mode could not close a historical shared assignment: %v", err)
	}
}
