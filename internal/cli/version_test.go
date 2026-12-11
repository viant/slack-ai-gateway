package cli

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/buildinfo"
)

func TestRunLogsVersionBeforeStartupFailure(t *testing.T) {
	previous := buildinfo.Version()
	t.Cleanup(func() { SetVersion(previous) })
	missingConfig := filepath.Join(t.TempDir(), "missing.yaml")
	for _, value := range []string{"dev", "v1.2.3"} {
		SetVersion(value)
		for _, attempt := range []struct {
			name string
			args []string
		}{
			{"missing_config", []string{"run", "--config", missingConfig}},
			{"invalid_flags", []string{"run", "--unknown-flag"}},
		} {
			t.Run(value+"/"+attempt.name, func(t *testing.T) {
				var out bytes.Buffer
				// Startup logging must not depend on valid flags, configuration,
				// storage, credentials or external services.
				if err := execute(context.Background(), attempt.args, &out, dependencies{}); err == nil {
					t.Fatal("expected startup failure")
				}
				got := out.String()
				if strings.Count(got, "\n") != 1 || !strings.Contains(got, "level=INFO msg=gateway_starting version="+value) {
					t.Fatalf("expected one startup log with version %q, got %q", value, got)
				}
			})
		}
	}
}

func TestOtherCommandsDoNotLogStartupVersion(t *testing.T) {
	missingConfig := filepath.Join(t.TempDir(), "missing.yaml")
	for _, command := range []string{"validate-config", "migrate", "check-agently", "status", "resolve-delivery"} {
		t.Run(command, func(t *testing.T) {
			var out bytes.Buffer
			if err := execute(context.Background(), []string{command, "--config", missingConfig}, &out, dependencies{}); err == nil {
				t.Fatal("expected missing configuration error")
			}
			if out.Len() != 0 {
				t.Fatalf("non-run command produced startup output: %q", out.String())
			}
		})
	}
}

func TestVersionFlagsAreOffline(t *testing.T) {
	previous := buildinfo.Version()
	t.Cleanup(func() { SetVersion(previous) })
	if buildinfo.Version() != "dev" {
		t.Fatalf("default CLI version = %q, want dev", buildinfo.Version())
	}
	for _, value := range []string{"dev", "v1.2.3"} {
		SetVersion(value)
		for _, flag := range []string{"-v", "--version"} {
			t.Run(value+"/"+flag, func(t *testing.T) {
				var out bytes.Buffer
				// No configured dependencies: version reporting must not reach storage,
				// secret loading, backend authentication or Slack connection setup.
				if err := execute(context.Background(), []string{flag}, &out, dependencies{}); err != nil {
					t.Fatal(err)
				}
				if got := out.String(); got != value+"\n" {
					t.Fatalf("version output = %q, want %q", got, value+"\n")
				}
			})
		}
	}
}

func TestVersionFlagsRequireStandaloneInvocation(t *testing.T) {
	for _, args := range [][]string{
		{"run", "--version"}, {"run", "-v"},
		{"--version", "run"}, {"-v", "run"},
		{"--version", "--config", "missing.yaml"},
	} {
		if err := execute(context.Background(), args, &bytes.Buffer{}, dependencies{}); err == nil {
			t.Fatalf("combined version invocation accepted: %v", args)
		}
	}
}

type versionFailureWriter struct{ err error }

func (w versionFailureWriter) Write([]byte) (int, error) { return 0, w.err }

func TestVersionPropagatesOutputFailure(t *testing.T) {
	want := errors.New("output unavailable")
	if err := execute(context.Background(), []string{"--version"}, versionFailureWriter{want}, dependencies{}); !errors.Is(err, want) {
		t.Fatalf("version output error = %v, want %v", err, want)
	}
}
