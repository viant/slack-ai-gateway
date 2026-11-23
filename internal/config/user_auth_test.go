package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/viant/scy"
)

func userAuthExample(t *testing.T) Config {
	t.Helper()
	c := topologyExample(t)
	c.Integrations[1].Backend = Backend{Type: "agently", BaseURL: "https://steward.example.test", AgentID: "steward", Auth: BackendAuth{Mode: "user_oauth"}}
	no, yes := false, true
	c.Integrations[1].Access = &Access{Channels: &Channels{Enabled: &no}, DirectMessages: &DirectMessages{Enabled: &yes, Users: &Users{Scope: "workspace_members_only"}}}
	c.UserAuth = &UserAuthSettings{Listen: "127.0.0.1:9188", PublicURL: "https://gateway.example.test"}
	return c
}

func TestUserOAuthMixedTopologyUsesExplicitIndividualIdentity(t *testing.T) {
	c := userAuthExample(t)
	resolved, err := c.Topology()
	if err != nil {
		t.Fatal(err)
	}
	if len(resolved) != 2 || resolved[0].Backend.Auth.Mode != "oob_session" || resolved[1].Backend.PrincipalID != "" || resolved[1].Config.UserAuth != c.UserAuth {
		t.Fatal("shared and individual authentication were not kept separate")
	}
	for _, test := range []struct {
		name string
		edit func(*Config)
	}{
		{"missing_listener", func(c *Config) { c.UserAuth = nil }},
		{"dot_name", func(c *Config) { c.Integrations[1].Name = "." }},
		{"parent_name", func(c *Config) { c.Integrations[1].Name = ".." }},
		{"bad_listen", func(c *Config) { c.UserAuth.Listen = "not-an-address" }},
		{"remote_plaintext", func(c *Config) { c.UserAuth.PublicURL = "http://gateway.example.test" }},
		{"url_credentials", func(c *Config) { c.UserAuth.PublicURL = "https://user:secret-marker@gateway.example.test" }},
		{"url_query", func(c *Config) { c.UserAuth.PublicURL += "?secret-marker=true" }},
		{"fixed_principal", func(c *Config) { c.Integrations[1].Backend.PrincipalID = "secret-marker" }},
		{"account_secret", func(c *Config) { c.Integrations[1].Backend.Auth.Secret = &scy.Resource{URL: "/secret-marker"} }},
		{"channels", func(c *Config) {
			yes := true
			c.Integrations[1].Access.Channels.Enabled = &yes
			c.Integrations[1].Access.Channels.Scope = "workspace_channels_with_bot"
			c.Integrations[1].Access.Channels.Users = &Users{Scope: "workspace_members_only"}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := userAuthExample(t)
			test.edit(&c)
			_, err := c.Topology()
			if err == nil || strings.Contains(err.Error(), "secret-marker") {
				t.Fatalf("expected a safe configuration error, got %v", err)
			}
		})
	}
	// Offline validation accepts loopback development and never loads secrets.
	for _, public := range []string{"http://127.0.0.1:9188", "http://LOCALHOST:80", "https://GATEWAY.example.test:443"} {
		c.UserAuth.PublicURL = public
		if _, err := c.Topology(); err != nil {
			t.Fatalf("valid origin %s rejected: %v", public, err)
		}
	}
}

func TestUserOAuthConfigLoadsWithoutSessionKey(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "gateway.user-oauth.example.yaml")
	c, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Topology(); err != nil {
		t.Fatalf("individual sign-in configuration requires only its listener and public origin: %v", err)
	}

	// The removed key field follows the loader's existing unknown-field policy.
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	withKey := strings.Replace(string(content), "user_auth:\n", "user_auth:\n  session_key_secret: {URL: /unused/secret-marker}\n", 1)
	invalid := filepath.Join(t.TempDir(), "obsolete-key.yaml")
	if err = os.WriteFile(invalid, []byte(withKey), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err = Load(invalid); err == nil || strings.Contains(err.Error(), "secret-marker") {
		t.Fatalf("removed key field was accepted or disclosed: %v", err)
	}
}
