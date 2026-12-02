package config

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func loadRetentionYAML(t *testing.T, block string) ([]ResolvedIntegration, error) {
	t.Helper()
	body := "slack:\n  app_id: A\n  workspace_id: T\n  app_token_secret: {URL: /unused/app-token.enc, Key: 'blowfish://default'}\n  bot_token_secret: {URL: /unused/bot-token.enc, Key: 'blowfish://default'}\n" + block
	path := filepath.Join(t.TempDir(), "retention.yaml")
	if err := os.WriteFile(path, []byte(testIntegrationYAML(body)), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Load(path)
	if err != nil {
		return nil, err
	}
	return c.Topology()
}

func TestRetentionExplicitOptInAndDefaults(t *testing.T) {
	for _, tc := range []struct {
		name, block string
		enabled     bool
	}{
		{"omitted", "", false},
		{"disabled", "retention: {enabled: false}", false},
		{"enabled", "retention: {enabled: true}", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resolved, err := loadRetentionYAML(t, tc.block)
			if err != nil {
				t.Fatal(err)
			}
			want := gateway.DefaultRetentionPolicy("steward")
			want.Enabled = tc.enabled
			if got := resolved[0].Retention; got != want {
				t.Fatalf("retention policy = %+v; want %+v", got, want)
			}
		})
	}
}

func TestRetentionOverridesAndLogicalIntegrationScope(t *testing.T) {
	resolved, err := loadRetentionYAML(t, `retention:
  enabled: true
  content_days: 3
  inactive_thread_days: 45
  interval_sec: 300
  batch_size: 25
  batch_pause_ms: 0
  max_run_sec: 5`)
	if err != nil {
		t.Fatal(err)
	}
	p := resolved[0].Retention
	if p.Name != "steward" || !p.Enabled || p.ContentRetention != 72*time.Hour || p.InactiveRetention != 45*24*time.Hour || p.Interval != 5*time.Minute || p.BatchSize != 25 || p.BatchPause != 0 || p.MaxRun != 5*time.Second {
		t.Fatalf("configured retention was not compiled: %+v", p)
	}
	c := topologyExample(t)
	on := true
	c.Integrations[0].Retention = &RetentionSettings{Enabled: &on}
	resolved, err = c.Topology()
	if err != nil {
		t.Fatal(err)
	}
	if !resolved[0].Retention.Enabled || resolved[0].Retention.Name != "steward" || resolved[1].Retention.Enabled || resolved[1].Retention.Name != "support" {
		t.Fatalf("retention crossed logical integration boundaries: %+v", resolved)
	}
}

func TestRetentionRejectsInvalidSettingsThroughNativeLoader(t *testing.T) {
	for _, block := range []string{
		"retention: {}",
		"retention: null",
		"retention: []",
		"retention: {enabled: null}",
		"retention: {enabled: 'true'}",
		"retention: {enabled: 1}",
		"retention: {enabled: true, unknown: 1}",
		"retention: {enabled: true, content_days: null}",
		"retention: {enabled: true, content_days: 0}",
		"retention: {enabled: false, content_days: 0}",
		"retention: {enabled: true, inactive_thread_days: -1}",
		"retention: {enabled: true, interval_sec: 0}",
		"retention: {enabled: true, interval_sec: '30'}",
		"retention: {enabled: true, batch_size: 0}",
		"retention: {enabled: true, batch_size: 1.5}",
		"retention: {enabled: true, batch_pause_ms: -1}",
		"retention: {enabled: true, max_run_sec: 0}",
		"retention: {enabled: true, content_days: 9223372036854775808}",
		"retention: &policy {enabled: true}\nother: *policy",
		"retention: {enabled: true, enabled: false}",
	} {
		t.Run(block, func(t *testing.T) {
			if _, err := loadRetentionYAML(t, block); err == nil {
				t.Fatal("invalid retention configuration accepted")
			}
		})
	}
	for _, field := range []struct {
		name string
		unit time.Duration
	}{
		{"content_days", 24 * time.Hour},
		{"inactive_thread_days", 24 * time.Hour},
		{"interval_sec", time.Second},
		{"batch_pause_ms", time.Millisecond},
		{"max_run_sec", time.Second},
	} {
		t.Run(field.name+"_duration_boundary", func(t *testing.T) {
			max := int64(math.MaxInt64) / int64(field.unit)
			if _, err := loadRetentionYAML(t, fmt.Sprintf("retention: {enabled: true, %s: %d}", field.name, max)); err != nil {
				t.Fatalf("maximum duration rejected: %v", err)
			}
			if _, err := loadRetentionYAML(t, fmt.Sprintf("retention: {enabled: true, %s: %d}", field.name, max+1)); err == nil {
				t.Fatal("overflowing duration accepted")
			}
		})
	}
}

func TestRetentionIsNotGlobalConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "global.yaml")
	if err := os.WriteFile(path, []byte("retention: {enabled: true}\nintegrations: []\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Load(path); err == nil || !strings.Contains(err.Error(), "integrations[]") {
		t.Fatalf("root retention was not rejected: %v", err)
	}
}
