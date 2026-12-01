package cli

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/scy"
	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/config"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	runner "github.com/viant/slack-ai-gateway/internal/runtime"
	"github.com/viant/slack-ai-gateway/internal/storetest"
	"gopkg.in/yaml.v3"
)

func TestOOBReferenceFailureBlocksOnlyItsBackend(t *testing.T) {
	for _, mode := range []string{"missing", "empty", "unsupported"} {
		t.Run(mode, func(t *testing.T) {
			path := writeTopology(t, true)
			body, err := os.ReadFile(path)
			storetest.Must(t, err)
			var document map[string]any
			storetest.Must(t, yaml.Unmarshal(body, &document))
			first := document["integrations"].([]any)[0].(map[string]any)
			auth := first["backend"].(map[string]any)["auth"].(map[string]any)
			switch mode {
			case "missing":
				delete(auth, "secret")
			case "empty":
				auth["secret"] = map[string]any{}
			case "unsupported":
				auth["secret"] = map[string]any{"URL": "https://secret-marker.invalid/credentials"}
			}
			body, err = yaml.Marshal(document)
			storetest.Must(t, err)
			storetest.Must(t, os.WriteFile(path, body, 0600))
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			blocked := &backendStateWriter{state: "blocked", reached: make(chan struct{})}
			states := &integrationStateWriter{ready: map[string]chan struct{}{"support": make(chan struct{})}}
			var transports atomic.Int32
			deps := dependencies{
				validateSecret: agently.ValidateOOBReference,
				login: func(context.Context, string, string, string, *scy.Resource, agently.OOBLoginMode) (gateway.AgentlyClientFactory, error) {
					t.Error("statically invalid resource reached OOB login")
					return nil, nil
				},
				connect: func(context.Context, config.SlackTokens, gateway.Route, *slog.Logger) (runner.Source, gateway.SlackSender, error) {
					transports.Add(1)
					return idleSource(func(ctx context.Context, _ gateway.EventSink, ready func()) error {
						ready()
						select {
						case <-blocked.reached:
						case <-ctx.Done():
							return nil
						}
						select {
						case <-states.ready["support"]:
							cancel()
						case <-ctx.Done():
						}
						return nil
					}), unusedSender{}, nil
				},
			}
			storetest.Must(t, execute(ctx, []string{"run", "--config", path}, io.MultiWriter(blocked, states), deps))
			if transports.Load() != 2 || !strings.Contains(blocked.String(), "category=credentials_reference_invalid") || !strings.Contains(blocked.String(), "backend.auth.secret") || strings.Contains(blocked.String(), "secret-marker") {
				t.Fatalf("static OOB failure was not isolated or safely diagnosed: transports=%d\n%s", transports.Load(), blocked.String())
			}
			select {
			case <-states.ready["support"]:
			default:
				t.Fatal("the independent integration did not become ready")
			}
			deps.login = func(ctx context.Context, base, principal, agent string, ref *scy.Resource, mode agently.OOBLoginMode) (gateway.AgentlyClientFactory, error) {
				return agently.LoginOOB(ctx, base, principal, agent, ref, mode)
			}
			err = execute(context.Background(), []string{"check-agently", "--config", path, "--integration", "steward"}, io.Discard, deps)
			if err == nil || !strings.Contains(err.Error(), "backend.auth.secret") || strings.Contains(err.Error(), "secret-marker") {
				t.Fatalf("check-agently did not reject the invalid reference through native login: %v", err)
			}
		})
	}
}
