package cli

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/viant/slack-ai-gateway/internal/config"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	runner "github.com/viant/slack-ai-gateway/internal/runtime"
	"gopkg.in/yaml.v3"
)

func TestUserAuthListenerSharesCancellationAndCloses(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := make(chan struct{})
	finished := make(chan error, 1)
	go func() {
		finished <- serveUserAuth(ctx, listener, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }), func(ctx context.Context) error {
			close(ready)
			<-ctx.Done()
			return nil
		}, nil)
	}()
	<-ready
	client := &http.Client{Timeout: 2 * time.Second}
	res, err := client.Get("http://" + listener.Addr().String() + "/start")
	if err != nil {
		t.Fatal(err)
	}
	_ = res.Body.Close()
	if res.StatusCode != http.StatusNoContent {
		t.Fatal("browser listener did not serve requests")
	}
	cancel()
	select {
	case err := <-finished:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("browser listener did not stop with the runtime")
	}
	connection, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	if err == nil {
		_ = connection.Close()
		t.Fatal("browser listener outlived runtime")
	}
}

func TestUserAuthListenerFailureCancelsRuntime(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	_ = listener.Close()
	finished := make(chan error, 1)
	go func() {
		finished <- serveUserAuth(context.Background(), listener, http.NotFoundHandler(), func(ctx context.Context) error { <-ctx.Done(); return nil }, nil)
	}()
	select {
	case err := <-finished:
		if err == nil || err.Error() != "user authentication listener failed" {
			t.Fatalf("expected safe listener failure, got %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("listener failure left runtime running")
	}
}

func TestUserAuthListenerPreservesRuntimeFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	failure := errors.New("synthetic runtime failure")
	if err := serveUserAuth(context.Background(), listener, http.NotFoundHandler(), func(context.Context) error { return failure }, nil); !errors.Is(err, failure) {
		t.Fatal("runtime error was lost")
	}
}

func TestUserAuthListenerExplainsOccupiedAddressAndDoesNotStartRuntime(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	called := false
	err = runWithUserAuth(context.Background(), occupied.Addr().String(), http.NotFoundHandler(), func(context.Context) error { called = true; return nil }, nil)
	if err == nil || called {
		t.Fatal("runtime started without the required browser listener")
	}
	if !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("address-in-use cause was lost: %v", err)
	}
	var listenErr *net.OpError
	if !errors.As(err, &listenErr) || listenErr.Op != "listen" {
		t.Fatalf("original listen error was lost: %v", err)
	}
	for _, want := range []string{
		"Cannot start gateway: user authentication address " + occupied.Addr().String() + " is already in use.",
		"Another gateway instance or application may be running. Stop the existing process and try again.",
		"Details: " + listenErr.Error(),
	} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("missing bind failure guidance %q: %v", want, err)
		}
	}
}

func TestUserAuthListenerPreservesOtherBindErrors(t *testing.T) {
	address := "127.0.0.1" // Missing port: fail before any listener or runtime starts.
	called := false
	err := runWithUserAuth(context.Background(), address, http.NotFoundHandler(), func(context.Context) error { called = true; return nil }, nil)
	if err == nil || called {
		t.Fatal("runtime started with an invalid browser listener address")
	}
	var listenErr *net.OpError
	var addressErr *net.AddrError
	if !errors.As(err, &listenErr) || listenErr.Op != "listen" || !errors.As(err, &addressErr) || addressErr.Addr != address {
		t.Fatalf("original address error was lost: %v", err)
	}
	for _, want := range []string{"cannot listen for user authentication", address, listenErr.Error()} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("missing bind failure detail %q: %v", want, err)
		}
	}
	if errors.Is(err, syscall.EADDRINUSE) || strings.Contains(err.Error(), "already in use") || strings.Contains(err.Error(), "Another gateway") {
		t.Fatalf("invalid address reported as an occupied port: %v", err)
	}
}

func TestIndividualLoginCommandsRemainOffline(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "gateway.user-oauth.example.yaml")
	var out bytes.Buffer
	if err := execute(context.Background(), []string{"validate-config", "--config", path}, &out, dependencies{}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "user_oauth") || !strings.Contains(out.String(), "not production-ready") {
		t.Fatal("missing identity mode or warning")
	}
	c, err := config.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := checkTopologyAgently(context.Background(), c, "steward-personal", &out, dependencies{}); err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(&out)
	if !strings.Contains(string(data), "No session was established") {
		t.Fatal("interactive check claimed a verified backend session")
	}
}

func TestRunIndividualLoginStartsWithoutSessionKey(t *testing.T) {
	path := writeTopology(t, true)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err = yaml.Unmarshal(body, &document); err != nil {
		t.Fatal(err)
	}
	personal := document["integrations"].([]any)[0].(map[string]any)
	document["integrations"] = []any{personal}
	document["user_auth"] = map[string]any{"listen": "127.0.0.1:0", "public_url": "http://127.0.0.1:9188"}
	personal["backend"] = map[string]any{"type": "agently", "base_url": "http://127.0.0.1:1", "agent_id": "steward", "auth": map[string]any{"mode": "user_oauth"}}
	personal["access"] = map[string]any{"channels": map[string]any{"enabled": false}, "direct_messages": map[string]any{"enabled": true, "users": map[string]any{"scope": "workspace_members_only"}}}
	body, err = yaml.Marshal(document)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	if err = execute(context.Background(), []string{"migrate", "--config", path}, io.Discard, dependencies{}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	connected := false
	deps := dependencies{connect: func(context.Context, config.SlackTokens, gateway.Route, *slog.Logger) (runner.Source, gateway.SlackSender, error) {
		connected = true
		return idleSource(func(_ context.Context, _ gateway.EventSink, ready func()) error {
			ready()
			cancel()
			return nil
		}), integrationSender{}, nil
	}}
	if err = execute(ctx, []string{"run", "--config", path}, io.Discard, deps); err != nil {
		t.Fatal(err)
	}
	if !connected {
		t.Fatal("individual sign-in runtime did not start")
	}
}
