package config

import (
	"context"
	"fmt"
	"io"
	"math"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	_ "github.com/viant/afsc/aws"
	slackpresentation "github.com/viant/agently-core/sdk/slack"
	"github.com/viant/scy"
	_ "github.com/viant/scy/kms/blowfish"
	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"gopkg.in/yaml.v3"
)

type Config struct {
	OOBLoginMode agently.OOBLoginMode `yaml:"oob_login_mode"`
	UserAuth     *UserAuthSettings    `yaml:"user_auth"`
	Storage      Storage              `yaml:"storage"`
	Transport    string               `yaml:"-"`
	Access       *Access              `yaml:"-"`
	Slack        SlackSettings        `yaml:"-"`
	Agently      AgentlySettings      `yaml:"-"`

	Integrations []Integration `yaml:"integrations"`
}

type SlackSettings struct {
	AppID          string        `yaml:"app_id"`
	WorkspaceID    string        `yaml:"workspace_id"`
	Status         Status        `yaml:"status"`
	Response       Response      `yaml:"response"`
	AppTokenSecret *scy.Resource `yaml:"app_token_secret"`
	BotTokenSecret *scy.Resource `yaml:"bot_token_secret"`
}

type BackendAuth struct {
	Mode   string        `yaml:"mode"`
	Secret *scy.Resource `yaml:"secret"`
}

type AgentlySettings struct {
	BaseURL     string      `yaml:"base_url"`
	AgentID     string      `yaml:"agent_id"`
	PrincipalID string      `yaml:"principal_id"`
	Auth        BackendAuth `yaml:"auth"`
}

// Response selects presentation of completed responses only.
type Response struct {
	Mode                  slackpresentation.ResponseMode `yaml:"mode"`
	MarkdownMaxSplitDepth *int                           `yaml:"markdown_max_split_depth"`
}

func (c Config) ResponseMode() slackpresentation.ResponseMode {
	if c.Slack.Response.Mode == "" {
		return slackpresentation.ResponseRaw
	}
	return c.Slack.Response.Mode
}

// MarkdownMaxSplitDepth preserves the distinction between an omitted setting
// and an explicit zero, which disables only emergency Markdown splitting.
func (c Config) MarkdownMaxSplitDepth() int {
	if c.Slack.Response.MarkdownMaxSplitDepth == nil {
		return gateway.DefaultMarkdownMaxSplitDepth
	}
	return *c.Slack.Response.MarkdownMaxSplitDepth
}

// Status controls periodic presentation only, independently of backend liveness
// and retry timers. A pointer distinguishes an omitted value from explicit zero.
type Status struct {
	Mode               *string `yaml:"mode"`
	RefreshIntervalSec *int64  `yaml:"refresh_interval_sec"`
}

// StatusMode preserves message presentation when the setting is omitted.
func (c Config) StatusMode() gateway.StatusMode {
	if c.Slack.Status.Mode == nil {
		return gateway.StatusMessage
	}
	return gateway.StatusMode(*c.Slack.Status.Mode)
}

func (c Config) StatusRefreshInterval() time.Duration {
	if c.Slack.Status.RefreshIntervalSec == nil {
		return gateway.DefaultStatusRefresh
	}
	return time.Duration(*c.Slack.Status.RefreshIntervalSec) * time.Second
}

// Channels controls the channel surface. An omitted block is disabled; a
// present block requires enabled to make that choice explicit.
type Channels struct {
	Enabled          *bool                  `yaml:"enabled"`
	Scope            string                 `yaml:"scope"`
	Allowlist        []string               `yaml:"allowlist"`
	Denylist         []string               `yaml:"denylist"`
	AllowPrivate     bool                   `yaml:"allow_private"`
	Users            *Users                 `yaml:"users"`
	ChannelOverrides map[string]ChannelRule `yaml:"channel_overrides"`
}

type Users struct {
	Scope     string   `yaml:"scope"`
	Allowlist []string `yaml:"allowlist"`
	Denylist  []string `yaml:"denylist"`
}

type ChannelRule struct {
	Enabled      *bool  `yaml:"enabled"`
	AllowPrivate bool   `yaml:"allow_private"`
	Users        *Users `yaml:"users"`
}

type DirectMessages struct {
	Enabled *bool  `yaml:"enabled"`
	Users   *Users `yaml:"users"`
}

type Access struct {
	Channels       *Channels       `yaml:"channels"`
	DirectMessages *DirectMessages `yaml:"direct_messages"`
}

func (c Config) Route() (gateway.Route, error) {
	scope := gateway.ChannelScope{}
	rules := gateway.AccessRules{ChannelOverrides: make(map[string]gateway.ChannelRule)}
	convert := func(users *Users) *gateway.UserRule {
		if users == nil {
			return nil
		}
		return &gateway.UserRule{Scope: users.Scope, Allowlist: users.Allowlist, Denylist: users.Denylist}
	}
	if c.Access != nil {
		if channels := c.Access.Channels; channels != nil {
			if channels.Enabled == nil {
				return gateway.Route{}, fmt.Errorf("access.channels.enabled is required")
			}
			scope = gateway.ChannelScope{Enabled: *channels.Enabled, Scope: channels.Scope, Allowlist: channels.Allowlist, Denylist: channels.Denylist, AllowPrivate: channels.AllowPrivate}
			rules.Users = convert(channels.Users)
			for id, rule := range channels.ChannelOverrides {
				if rule.Enabled == nil {
					return gateway.Route{}, fmt.Errorf("channel override enabled is required")
				}
				rules.ChannelOverrides[id] = gateway.ChannelRule{Enabled: *rule.Enabled, AllowPrivate: rule.AllowPrivate, Users: convert(rule.Users)}
			}
		}
		if dm := c.Access.DirectMessages; dm != nil {
			if dm.Enabled == nil {
				return gateway.Route{}, fmt.Errorf("access.direct_messages.enabled is required")
			}
			rules.DirectMessages = &gateway.DirectMessageRule{Enabled: *dm.Enabled, Users: convert(dm.Users)}
		}
	}
	resolver, err := gateway.NewChannelPolicyResolver(scope, rules)
	if err != nil {
		return gateway.Route{}, err
	}
	return gateway.Route{AppID: c.Slack.AppID, WorkspaceID: c.Slack.WorkspaceID, Resolver: resolver}, nil
}

type Storage struct {
	Driver string        `yaml:"driver"`
	Path   string        `yaml:"path"`
	DSN    string        `yaml:"dsn"`
	Secret *scy.Resource `yaml:"secret"`
}

func Load(path string) (Config, error) {
	var c Config
	f, err := os.Open(path)
	if err != nil {
		return c, fmt.Errorf("cannot open configuration file")
	}
	defer f.Close()
	// Inspect YAML tags for security values and the integer-seconds status setting.
	// The second pass still uses KnownFields, including nested policy structs.
	var tree yaml.Node
	if yaml.NewDecoder(f).Decode(&tree) != nil || len(tree.Content) != 1 {
		return c, fmt.Errorf("invalid YAML configuration")
	}
	root := tree.Content[0]
	if err = validateNoAliases(root); err != nil {
		return c, err
	}
	if err = validateConfigMappings(root); err != nil {
		return c, err
	}
	if _, err = f.Seek(0, io.SeekStart); err != nil {
		return c, fmt.Errorf("cannot read configuration")
	}
	d := yaml.NewDecoder(f)
	d.KnownFields(true)
	if err = d.Decode(&c); err != nil {
		return c, fmt.Errorf("invalid YAML configuration")
	}
	var extra any
	if err = d.Decode(&extra); err != io.EOF {
		return c, fmt.Errorf("configuration must contain exactly one document")
	}
	// Relative SQLite paths are anchored to the config, not the caller's cwd.
	if strings.TrimSpace(c.Storage.Path) != "" && c.Storage.Path != ":memory:" && !strings.HasPrefix(c.Storage.Path, "file:") && !filepath.IsAbs(c.Storage.Path) {
		c.Storage.Path, err = filepath.Abs(filepath.Join(filepath.Dir(path), c.Storage.Path))
		if err != nil {
			return c, err
		}
	}
	return c, nil
}

func validateNoAliases(node *yaml.Node) error {
	if node.Kind == yaml.AliasNode || node.Tag == "!!merge" {
		return fmt.Errorf("configuration must not contain YAML aliases or merges")
	}
	for _, child := range node.Content {
		if err := validateNoAliases(child); err != nil {
			return err
		}
	}
	return nil
}

func validateSecurityNode(node *yaml.Node) error {
	if node.Tag == "!!null" || node.Kind == yaml.AliasNode {
		return fmt.Errorf("access and channel configuration must not contain null or YAML aliases")
	}
	// YAML merges can bypass pointer-presence semantics and strict field checks.
	if node.Tag == "!!merge" {
		return fmt.Errorf("access and channel configuration must not contain YAML merges")
	}
	for _, child := range node.Content {
		if err := validateSecurityNode(child); err != nil {
			return err
		}
	}
	return nil
}

func (c Config) ValidateStorage() error {
	switch c.Storage.Driver {
	case "":
		return fmt.Errorf("storage driver is required; set storage.driver or --storage-driver explicitly")
	case "sqlite":
		if strings.TrimSpace(c.Storage.Path) == "" || c.Storage.Path == ":memory:" || strings.HasPrefix(c.Storage.Path, "file:") {
			return fmt.Errorf("sqlite requires storage.path pointing to a durable file")
		}
		if c.Storage.DSN != "" || c.Storage.Secret != nil {
			return fmt.Errorf("sqlite does not accept a MySQL DSN or secret")
		}
	case "mysql":
		if c.Storage.Path != "" {
			return fmt.Errorf("mysql does not accept storage.path; use storage.dsn")
		}
		if strings.TrimSpace(c.Storage.DSN) == "" {
			return fmt.Errorf("mysql requires storage.dsn")
		}
		if c.Storage.Secret != nil && c.Storage.Secret.Validate() != nil {
			return fmt.Errorf("storage.secret requires a resource URL")
		}
	default:
		return fmt.Errorf("unsupported storage driver")
	}
	return nil
}

func (c Config) ValidateRun() error {
	_, err := c.Topology()
	return err
}

// ValidateAgently deliberately requires neither Slack nor storage configuration.
func (c Config) ValidateAgently() error {
	if strings.TrimSpace(c.Agently.AgentID) == "" {
		return fmt.Errorf("Agently requires agent_id")
	}
	u, err := url.Parse(c.Agently.BaseURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("agently.base_url must be an HTTP(S) URL without embedded credentials, query or fragment")
	}
	ip := net.ParseIP(u.Hostname())
	if u.Scheme == "http" && u.Hostname() != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("Agently requires HTTPS outside loopback")
	}
	switch c.Agently.Auth.Mode {
	case "oob_session":
		if strings.TrimSpace(c.Agently.PrincipalID) == "" {
			return fmt.Errorf("oob_session requires principal_id")
		}
		// OOB reference validation belongs to backend initialization. A bad
		// credential definition blocks only that integration's backend, so
		// Slack can still explain its unavailability to the user.
	case "user_oauth":
		if c.Agently.PrincipalID != "" || c.Agently.Auth.Secret != nil {
			return fmt.Errorf("user_oauth does not accept principal_id or an account secret")
		}
	default:
		return fmt.Errorf("agently.auth.mode must explicitly be oob_session or user_oauth")
	}
	return nil
}

// ValidateSlack is shared by the live test and the real-adapter runtime.
// It deliberately needs neither real Agently configuration nor secret values.
func (c Config) ValidateSlack() error {
	if err := c.ResponseMode().Validate(); err != nil {
		return fmt.Errorf("slack.response.mode: %w", err)
	}
	if c.MarkdownMaxSplitDepth() < 0 {
		return fmt.Errorf("slack.response.markdown_max_split_depth must be nonnegative")
	}
	if c.StatusMode() != gateway.StatusMessage && c.StatusMode() != gateway.StatusAgentSession && c.StatusMode() != gateway.StatusHybrid {
		return fmt.Errorf("slack.status.mode must be message, agent_session or hybrid")
	}
	if sec := c.Slack.Status.RefreshIntervalSec; sec != nil && (*sec <= 0 || *sec > math.MaxInt64/int64(time.Second)) {
		return fmt.Errorf("slack.status.refresh_interval_sec must be positive and fit in a time.Duration")
	}
	if err := c.ValidateStorage(); err != nil {
		return err
	}
	if c.Transport != "socket" {
		return fmt.Errorf("only transport: socket is planned for v1")
	}
	for _, value := range []string{c.Slack.AppID, c.Slack.WorkspaceID} {
		if strings.TrimSpace(value) == "" || strings.TrimSpace(value) != value || strings.ContainsAny(value, " \r\n\t") {
			return fmt.Errorf("Slack app and workspace identifiers are required without whitespace")
		}
	}
	if _, err := c.Route(); err != nil {
		return err
	}
	if c.Slack.AppTokenSecret.Validate() != nil {
		return fmt.Errorf("slack.app_token_secret requires a resource URL")
	}
	if c.Slack.BotTokenSecret.Validate() != nil {
		return fmt.Errorf("slack.bot_token_secret requires a resource URL")
	}
	return nil
}

type SlackTokens struct{ App, Bot string }

func (SlackTokens) String() string   { return "[Slack credentials redacted]" }
func (SlackTokens) GoString() string { return "[Slack credentials redacted]" }

// LoadSlackTokens is invoked only by an explicitly started Slack runtime.
func (c Config) LoadSlackTokens(ctx context.Context) (tokens SlackTokens, err error) {
	role := ""
	defer func() {
		if recover() != nil {
			tokens, err = SlackTokens{}, gateway.NewSlackFailure(role, "load_secret", nil)
		}
	}()
	if err := c.ValidateSlack(); err != nil {
		return SlackTokens{}, err
	}
	app := *c.Slack.AppTokenSecret
	role = "app"
	appSecret, err := scy.New().Load(ctx, &app)
	if err != nil || appSecret == nil {
		return SlackTokens{}, gateway.NewSlackFailure("app", "load_secret", nil)
	}
	bot := *c.Slack.BotTokenSecret
	role = "bot"
	botSecret, err := scy.New().Load(ctx, &bot)
	if err != nil || botSecret == nil {
		return SlackTokens{}, gateway.NewSlackFailure("bot", "load_secret", nil)
	}
	tokens = SlackTokens{App: appSecret.String(), Bot: botSecret.String()}
	for _, token := range []struct{ role, value, prefix string }{{"app", tokens.App, "xapp-"}, {"bot", tokens.Bot, "xoxb-"}} {
		if !strings.HasPrefix(token.value, token.prefix) || strings.ContainsAny(token.value, " \r\n\t") {
			return SlackTokens{}, gateway.NewSlackFailure(token.role, "load_secret", nil)
		}
	}
	return tokens, nil
}
