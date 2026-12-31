package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/viant/agently-core/sdk"
	"github.com/viant/scy"
	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/agui"
	"github.com/viant/slack-ai-gateway/internal/config"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/retention"
	runner "github.com/viant/slack-ai-gateway/internal/runtime"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/userauth"
)

type policyReport struct {
	IntegrationName                string                           `json:"integration_name,omitempty"`
	AuthenticationMode             string                           `json:"backend_auth_mode,omitempty"`
	Warnings                       []string                         `json:"warnings,omitempty"`
	ResponseMode                   string                           `json:"response_mode"`
	MarkdownMaxSplitDepth          int                              `json:"markdown_max_split_depth"`
	StatusMode                     gateway.StatusMode               `json:"status_mode"`
	MessageRefreshIntervalSec      int64                            `json:"message_refresh_interval_sec"`
	AgentSessionRefreshIntervalSec int64                            `json:"agent_session_refresh_interval_sec"`
	Valid                          bool                             `json:"valid"`
	AppID                          string                           `json:"app_id"`
	WorkspaceID                    string                           `json:"workspace_id"`
	Scope                          gateway.ChannelScope             `json:"channels"`
	Policies                       []gateway.EffectiveChannelPolicy `json:"effective_policies"`
	DirectMessages                 gateway.EffectiveChannelPolicy   `json:"direct_messages"`
}

func staticPolicy(c config.Config, integrationName, channelID string) (policyReport, error) {
	route, err := c.Route()
	if err != nil {
		return policyReport{}, err
	}
	ids := route.Resolver.ChannelIDs()
	if channelID != "" {
		ids = []string{channelID}
	}
	policies := make([]gateway.EffectiveChannelPolicy, 0, len(ids))
	for _, id := range ids {
		policies = append(policies, route.Resolver.Resolve(id))
	}
	report := policyReport{IntegrationName: integrationName, AuthenticationMode: c.Agently.Auth.Mode, ResponseMode: string(c.ResponseMode()), MarkdownMaxSplitDepth: c.MarkdownMaxSplitDepth(), StatusMode: c.StatusMode(), MessageRefreshIntervalSec: int64(c.StatusRefreshInterval().Seconds()), AgentSessionRefreshIntervalSec: int64(gateway.AgentSessionRefresh.Seconds()), Valid: true, AppID: route.AppID, WorkspaceID: route.WorkspaceID, Scope: route.Resolver.Scope(), Policies: policies, DirectMessages: route.Resolver.ResolveDirectMessages()}
	if c.Agently.Auth.Mode == "user_oauth" {
		report.Warnings = []string{"user_oauth is not production-ready while the known Agently Core OAuth state issue remains unresolved"}
	}
	return report, nil
}

func validateTopology(c config.Config, selected, channel string, out io.Writer) error {
	topology, err := c.Topology()
	if err != nil {
		return err
	}
	reports := make([]policyReport, 0, len(topology))
	for _, integration := range topology {
		if selected != "" && selected != integration.Name {
			continue
		}
		report, err := staticPolicy(integration.Config, integration.Name, channel)
		if err != nil {
			return err
		}
		reports = append(reports, report)
	}
	if len(reports) == 0 && selected != "" {
		return fmt.Errorf("unknown integration")
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	if selected != "" {
		return encoder.Encode(reports[0])
	}
	return encoder.Encode(struct {
		Valid        bool           `json:"valid"`
		Integrations []policyReport `json:"integrations"`
	}{true, reports})
}

func checkTopologyAgently(ctx context.Context, c config.Config, selected string, out io.Writer, deps dependencies) error {
	if err := c.ValidateIntegrationNames(); err != nil {
		return err
	}
	candidates := make([]config.Integration, 0, len(c.Integrations))
	for _, integration := range c.Integrations {
		if selected != "" && selected != integration.Name {
			continue
		}
		if integration.Backend.Type != "agently" {
			if selected != "" {
				return fmt.Errorf("check-agently requires an Agently integration")
			}
			continue
		}
		if err := integration.Backend.Validate(); err != nil {
			return fmt.Errorf("integration %s: %w", integration.Name, err)
		}
		candidates = append(candidates, integration)
	}
	if len(candidates) == 0 {
		return fmt.Errorf("no matching Agently integration")
	}
	for _, integration := range candidates {
		backend := integration.Backend
		if backend.Auth.Mode == "user_oauth" {
			if _, err := fmt.Fprintf(out, "Integration %s: individual browser login is required. No session was established; run the gateway and connect a permitted Slack account. The known Agently Core OAuth state issue remains unresolved.\n", integration.Name); err != nil {
				return err
			}
			continue
		}
		if _, err := deps.login(ctx, backend.BaseURL, backend.PrincipalID, backend.AgentID, backend.Auth.Secret, c.OOBLoginMode); err != nil {
			return err
		}
		if _, err := fmt.Fprintf(out, "Integration %s: Agently session identity and configured agent verified. No conversation, query or Slack call was made. Tool permissions are not verified.\n", integration.Name); err != nil {
			return err
		}
	}
	return nil
}

func integrationIdentity(integration config.ResolvedIntegration) storage.Integration {
	backendURL := integration.Backend.BaseURL
	if integration.Backend.Type == "agui" {
		backendURL = integration.Backend.Endpoint
	}
	identityMode := "shared"
	if integration.Backend.Auth.Mode == "user_oauth" {
		identityMode = "slack_user"
	}
	return storage.Integration{Name: integration.Name, IdentityMode: identityMode,
		AppID: integration.Config.Slack.AppID, WorkspaceID: integration.Config.Slack.WorkspaceID, BackendType: integration.Backend.Type, BackendURL: backendURL,
		BackendAgentID: integration.Backend.AgentID, PrincipalID: integration.Backend.PrincipalID}
}

func genericFactory(ctx context.Context, backend config.Backend) (gateway.AgentlyClientFactory, error) {
	var tokens sdk.TokenProvider
	if backend.Auth.Mode == "bearer" {
		resource := *backend.Auth.Secret
		tokens = func(ctx context.Context) (token string, err error) {
			defer func() {
				if recover() != nil {
					token, err = "", fmt.Errorf("cannot decode AG-UI bearer credentials")
				}
			}()
			ref := resource
			secret, err := scy.New().Load(ctx, &ref)
			if err != nil || secret == nil || strings.TrimSpace(secret.String()) == "" {
				return "", fmt.Errorf("cannot load AG-UI bearer credentials")
			}
			return secret.String(), nil
		}
		if _, err := tokens(ctx); err != nil {
			return nil, err
		}
	}
	return agui.NewFactory(backend.Endpoint, nil, tokens)
}

func runTopology(ctx context.Context, c config.Config, root storage.Store, out io.Writer, deps dependencies) (runErr error) {
	log := slog.New(slog.NewTextHandler(out, nil))
	defer func() { gateway.LogStorageError(log, runErr) }()
	topology, err := c.Topology()
	if err != nil {
		return err
	}
	authMux := http.NewServeMux()
	userIntegrations := 0
	identities := make([]storage.Integration, 0, len(topology))
	for _, integration := range topology {
		identities = append(identities, integrationIdentity(integration))
	}
	policies := make([]gateway.RetentionPolicy, 0, len(topology))
	for _, integration := range topology {
		policies = append(policies, integration.Retention)
	}
	maintenance := retention.New(root, policies, log)
	if err := maintenance.Prepare(ctx); err != nil {
		return err
	}
	recorded, err := root.ReconcileIntegrations(ctx, identities)
	if err != nil {
		return err
	}
	if len(topology) == 0 {
		if err := maintenance.RunResumes(ctx); err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, "No active integrations configured. Previous assignments were deactivated and unfinished work was closed locally.")
		return err
	}
	byName := make(map[string]storage.Integration, len(recorded))
	for _, identity := range recorded {
		byName[identity.Name] = identity
	}
	group := runner.Group{Store: root, Log: log, Maintenance: maintenance}
	for _, integration := range topology {
		identity, ok := byName[integration.Name]
		if !ok || identity.ID <= 0 {
			return fmt.Errorf("cannot resolve recorded integration assignment")
		}
		local, scope := integration.Config, root.Scope(identity.ID)
		integrationLog := log.With("integration_name", integration.Name, "integration_id", identity.ID, "backend_type", integration.Backend.Type, "active", identity.Active)
		route, err := local.Route()
		if err != nil {
			return err
		}
		if err = scope.CheckRunBindings(ctx, route, local.Agently.PrincipalID); err != nil {
			return err
		}
		tokens, err := local.LoadSlackTokens(ctx)
		if err != nil {
			integrationLog.Error("integration_unavailable", append([]any{"reason", "slack_credentials_unavailable"}, gateway.SlackLogAttrs(err)...)...)
			if err = scope.FailCleanup(ctx, "slack_credentials_unavailable"); err != nil {
				return err
			}
			continue
		}
		var login func(context.Context) (gateway.AgentlyClientFactory, error)
		if integration.Backend.Auth.Mode == "user_oauth" {
			// Each Slack author selects a private native BFF session below. A
			// missing user session must not create an integration-wide manager.
		} else if integration.Backend.Type == "agently" {
			login = func(ctx context.Context) (gateway.AgentlyClientFactory, error) {
				if deps.validateSecret != nil {
					if err := deps.validateSecret(ctx, local.Agently.Auth.Secret); err != nil {
						return nil, err
					}
				}
				a := local.Agently
				return deps.login(ctx, a.BaseURL, a.PrincipalID, a.AgentID, a.Auth.Secret, local.OOBLoginMode)
			}
		} else {
			factory, err := genericFactory(ctx, integration.Backend)
			if err != nil {
				integrationLog.Error("integration_backend_unavailable", "reason", "agui_configuration_or_credentials_unavailable")
				login = func(context.Context) (gateway.AgentlyClientFactory, error) { return nil, gateway.ErrBackendAuth }
			} else {
				login = func(context.Context) (gateway.AgentlyClientFactory, error) { return factory, nil }
			}
		}
		var backend gateway.BackendLifecycle
		if login != nil {
			backend = agently.NewManager(login, func(ctx context.Context, state gateway.BackendState) error {
				// The shared Store fans out to physical-thread owners. Manager has
				// already closed readiness and releases its lock before this call.
				return scope.FailUnstarted(ctx, gateway.BackendReason(state))
			}, integrationLog)
		}
		source, sender, err := deps.connect(ctx, tokens, route, integrationLog)
		if err != nil {
			integrationLog.Error("integration_unavailable", append([]any{"reason", "slack_preflight_failed"}, gateway.SlackLogAttrs(err)...)...)
			if err = scope.FailCleanup(ctx, "slack_transport_unavailable"); err != nil {
				return err
			}
			continue
		}
		var directory gateway.SlackDirectory
		if deps.directory != nil {
			directory = deps.directory(tokens, route)
		}
		recovery, ok := directory.(gateway.SlackRecovery)
		if ok {
			// Recovery probes bypass cached authorization results.
			directory = gateway.NewCachedDirectory(directory)
		}
		splitDepth := local.MarkdownMaxSplitDepth()
		runtime := &runner.Runtime{StatusMode: local.StatusMode(), StatusRefreshInterval: local.StatusRefreshInterval(), MaxMarkdownSplitDepth: &splitDepth, Store: scope, Route: route, Backend: backend,
			Source: source, Sender: sender, Slack: recovery, AgentID: local.Agently.AgentID, DisplayName: integration.DisplayName, Log: integrationLog, ResponseMode: local.ResponseMode(),
			Policy: gateway.ConfiguredPolicy{Route: route, PrincipalID: local.Agently.PrincipalID, Directory: directory}}
		if integration.Backend.Auth.Mode == "user_oauth" {
			broker, err := agently.NewBrowserBroker(local.Agently.BaseURL, local.Agently.AgentID, nil)
			if err != nil {
				return err
			}
			authentication, err := userauth.New(userauth.Options{IntegrationName: integration.Name, DisplayName: integration.DisplayName, IntegrationID: identity.ID, PublicURL: c.UserAuth.PublicURL,
				WorkspaceID: route.WorkspaceID, Directory: directory, Store: scope, Broker: broker})
			if err != nil {
				return err
			}
			authMux.Handle(authentication.BasePath()+"/", authentication)
			userIntegrations++
			runtime.Clients, runtime.UserAuthentication = authentication, authentication
			runtime.Policy = gateway.UserPolicy{Route: route, Directory: directory, Authentication: authentication}
		}
		group.Integrations = append(group.Integrations, runner.Integration{ID: integration.Name, Runtime: runtime})
	}
	if len(group.Integrations) == 0 {
		if err := maintenance.RunResumes(ctx); err != nil {
			return err
		}
		return fmt.Errorf("no Slack integration could start; verify connection and credential configuration")
	}
	if userIntegrations != 0 {
		log.Warn("user_oauth_core_state_issue", "reason", "native Agently Core OAuth state issue remains unresolved; individual sign-in is not production-ready")
		return runWithUserAuth(ctx, c.UserAuth.Listen, authMux, group.Run, log)
	}
	return group.Run(ctx)
}
