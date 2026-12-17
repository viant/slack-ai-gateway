package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	presentation "github.com/viant/agently-core/sdk/slack"
)

func TestResponseConfiguration(t *testing.T) {
	for _, mode := range []string{"", "raw", "cli_compatible", "summary", "normalized_summary", "report_text", "unknown", "SUMMARY"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "config.yaml")
			body := "slack:\n  app_id: A\n  workspace_id: T\n  app_token_secret: {URL: /unused/app.enc, Key: 'blowfish://default'}\n  bot_token_secret: {URL: /unused/bot.enc, Key: 'blowfish://default'}\n"
			if mode != "" {
				body += "  response:\n    mode: " + mode + "\n"
			}
			if err := os.WriteFile(path, []byte(testIntegrationYAML(body)), 0600); err != nil {
				t.Fatal(err)
			}
			c, err := loadRuntimeConfig(path)

			invalid := mode == "unknown" || mode == "SUMMARY"
			if err == nil {
				err = c.ValidateSlack()
			}
			if (err != nil) != invalid {
				t.Fatalf("mode %q: %v", mode, err)
			}
			if invalid && !strings.Contains(err.Error(), "slack.response.mode") {
				t.Fatal(err)
			}
			if mode == "" && c.ResponseMode() != presentation.ResponseRaw {
				t.Fatal("default changed")
			}
		})
	}
}

func TestMarkdownSplitDepthConfiguration(t *testing.T) {
	for _, value := range []string{"", "0", "1", "3", "5", "10", "-1", "invalid"} {
		t.Run("depth_"+value, func(t *testing.T) {
			body := "slack:\n  app_id: A\n  workspace_id: T\n  app_token_secret: {URL: /unused/app.enc, Key: 'blowfish://default'}\n  bot_token_secret: {URL: /unused/bot.enc, Key: 'blowfish://default'}\n"
			if value != "" {
				body += "  response:\n    markdown_max_split_depth: " + value + "\n"
			}
			path := filepath.Join(t.TempDir(), "config.yaml")
			if err := os.WriteFile(path, []byte(testIntegrationYAML(body)), 0600); err != nil {
				t.Fatal(err)
			}
			c, err := loadRuntimeConfig(path)
			if err == nil {
				err = c.ValidateSlack()
			}
			invalid := value == "-1" || value == "invalid"
			if (err != nil) != invalid {
				t.Fatalf("value %q: %v", value, err)
			}
			if invalid {
				return
			}
			want := 3
			if value != "" {
				if _, err := fmt.Sscan(value, &want); err != nil {
					t.Fatal(err)
				}
			}
			if c.MarkdownMaxSplitDepth() != want || (c.Slack.Response.MarkdownMaxSplitDepth == nil) != (value == "") {
				t.Fatalf("depth=%d, configured=%v; want %d", c.MarkdownMaxSplitDepth(), c.Slack.Response.MarkdownMaxSplitDepth, want)
			}
			if c.ResponseMode() != presentation.ResponseRaw {
				t.Fatal("split depth changed presentation mode")
			}
		})
	}
}

func TestMarkdownSplitDepthIsIndependentPerIntegration(t *testing.T) {
	c := topologyExample(t)
	zero, ten := 0, 10
	c.Integrations[0].Slack.Response.MarkdownMaxSplitDepth = &zero
	c.Integrations[1].Slack.Response.MarkdownMaxSplitDepth = &ten
	topology, err := c.Topology()
	if err != nil {
		t.Fatal(err)
	}
	if topology[0].Config.MarkdownMaxSplitDepth() != 0 || topology[1].Config.MarkdownMaxSplitDepth() != 10 {
		t.Fatal("integration split depths crossed")
	}
}
