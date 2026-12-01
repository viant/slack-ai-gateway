package agently

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/viant/scy"
	"github.com/viant/scy/cred"
	"github.com/viant/scy/kms"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestManagerReloadsNativeOOBResourceAfterRepair(t *testing.T) {
	for _, mode := range []string{"missing", "malformed", "incomplete", "ciphertext"} {
		t.Run(mode, func(t *testing.T) {
			f := newLoginFixture(t)
			original, err := os.ReadFile(f.secretRef.URL)
			storetest.Must(t, err)
			switch mode {
			case "missing":
				storetest.Must(t, os.Remove(f.secretRef.URL))
			case "malformed":
				storetest.Must(t, os.WriteFile(f.secretRef.URL, []byte("secret-marker-malformed"), 0600))
			case "incomplete":
				storetest.Must(t, os.WriteFile(f.secretRef.URL, []byte(`{"Username":"agently_scheduler"}`), 0600))
			case "ciphertext":
				f.secretRef.Key = "blowfish://inline/offline-test-key"
				storetest.Must(t, os.WriteFile(f.secretRef.URL, []byte(`{"Username":"agently_scheduler","EncryptedPassword":"AA=="}`), 0600))
				key, keyErr := kms.NewKey(f.secretRef.Key)
				storetest.Must(t, keyErr)
				basic := &cred.Basic{Username: "agently_scheduler", Password: "secret-marker-password"}
				storetest.Must(t, basic.Cipher(context.Background(), key))
				original, err = json.Marshal(basic)
				storetest.Must(t, err)
			}
			var loads atomic.Int32
			var failures atomic.Int32
			m := NewManager(func(ctx context.Context) (gateway.AgentlyClientFactory, error) {
				factory, err := loginOOB(ctx, f.server.URL, "agently_scheduler", "steward", f.secretRef, loadOAuthConfig,
					func(ctx context.Context, ref *scy.Resource) (*cred.Basic, error) {
						secret, err := loadBasicSecret(ctx, ref)
						loads.Add(1)
						return secret, err
					}, nil)
				if err != nil {
					failures.Add(1)
				}
				return factory, err
			}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
			m.retryBase, m.retryMax, m.probeInterval = 5*time.Millisecond, 20*time.Millisecond, time.Hour
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- m.Run(ctx) }()
			defer func() {
				cancel()
				storetest.Must(t, <-done)
			}()
			deadline := time.Now().Add(3 * time.Second)
			for failures.Load() < 3 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if failures.Load() < 3 || m.State() != gateway.BackendStarting || f.count("/v1/api/auth/oauth/config") != 0 || f.count("/authorize") != 0 {
				t.Fatalf("resource failure stopped native reload or reached HTTP: loads=%d failures=%d state=%s", loads.Load(), failures.Load(), m.State())
			}
			storetest.Must(t, os.WriteFile(f.secretRef.URL, original, 0600))
			waitBackend(t, m, gateway.BackendReady)
			if loads.Load() < 4 || f.count("/authorize") != 1 || f.count("/v1/api/auth/session") != 1 || f.count("/v1/ag-ui/run") != 0 || f.count("/v1/conversations") != 0 {
				t.Fatalf("resource repair did not restore exactly one native login without replay: loads=%d failures=%d authorize=%d sessions=%d queries=%d creates=%d", loads.Load(), failures.Load(), f.count("/authorize"), f.count("/v1/api/auth/session"), f.count("/v1/ag-ui/run"), f.count("/v1/conversations"))
			}
		})
	}
}

func TestOOBReferenceValidationUsesOnlyTheLocalDefinition(t *testing.T) {
	ctx := context.Background()
	// No read is performed: a resource which does not exist is still a valid
	// definition and must remain eligible for native retry after repair.
	storetest.Must(t, ValidateOOBReference(ctx, &scy.Resource{URL: filepath.Join(t.TempDir(), "missing.json")}))
	storetest.Must(t, ValidateOOBReference(ctx, &scy.Resource{URL: "aws://secretmanager/us-east-1/secret/synthetic"}))
	storetest.Must(t, ValidateOOBReference(ctx, &scy.Resource{URL: "aws://secretmanager/us-east-1/secret/synthetic/nested/credential"}))
	storetest.Must(t, ValidateOOBReference(ctx, &scy.Resource{URL: "aws://secretmanager/region-owned-by-provider/secret/synthetic"}))
	f := newLoginFixture(t)
	for _, ref := range []*scy.Resource{nil, {}, {URL: "relative-secret-marker"}, {URL: "%invalid-secret-marker"},
		{URL: "https://secret-marker.invalid/resource"},
		{URL: "aws://secretmanager"},
		{URL: "aws://secretmanager/us-east-1/secret"},
		{URL: "aws://secretmanager/us-east-1/not-secret/secret-marker"},
		{URL: f.secretRef.URL, Fallback: &scy.Resource{}},
		{URL: f.secretRef.URL, Fallback: &scy.Resource{URL: "https://secret-marker.invalid/resource"}},
		{URL: f.secretRef.URL, Fallback: &scy.Resource{URL: "aws://secretmanager"}},
		{URL: f.secretRef.URL, Fallback: &scy.Resource{URL: "aws://secretmanager/us-east-1/not-secret/secret-marker"}},
	} {
		_, err := LoginOOB(ctx, f.server.URL, "agently_scheduler", "steward", ref)
		var failure *authFailure
		if !errors.As(err, &failure) || !failure.permanent || failure.stage != "local_configuration" || !strings.Contains(failure.Error(), "backend.auth.secret") || strings.Contains(fmt.Sprintf("%+v %#v", err, err), "secret-marker") {
			t.Fatalf("static reference rejection: %v", err)
		}
	}
	if f.count("/v1/api/auth/oauth/config") != 0 || f.count("/authorize") != 0 {
		t.Fatal("a static reference error reached backend HTTP")
	}
}

func TestOOBResourceNetworkErrorIsRetryableAndRedacted(t *testing.T) {
	f := newLoginFixture(t)
	_, err := loginOOB(context.Background(), f.server.URL, "agently_scheduler", "steward", f.secretRef, loadOAuthConfig,
		func(context.Context, *scy.Resource) (*cred.Basic, error) {
			return nil, &url.Error{Op: "Get", URL: "https://secret-marker.invalid/resource", Err: &net.DNSError{Err: "synthetic timeout", IsTimeout: true}}
		}, nil)
	var failure *authFailure
	if !errors.As(err, &failure) || failure.permanent || failure.rejectionCooldown || failure.stage != "credential_load" || strings.Contains(fmt.Sprintf("%+v %#v", err, err), "secret-marker") {
		t.Fatalf("resource retrieval was classified as a static definition error: %v", err)
	}
	if f.count("/v1/api/auth/oauth/config") != 0 || f.count("/authorize") != 0 {
		t.Fatal("failed credential retrieval reached backend HTTP")
	}
}

func TestManagerCancelsOOBResourceLoad(t *testing.T) {
	f := newLoginFixture(t)
	entered := make(chan struct{})
	m := NewManager(func(ctx context.Context) (gateway.AgentlyClientFactory, error) {
		return loginOOB(ctx, f.server.URL, "agently_scheduler", "steward", f.secretRef, loadOAuthConfig,
			func(ctx context.Context, _ *scy.Resource) (*cred.Basic, error) {
				close(entered)
				<-ctx.Done()
				return nil, ctx.Err()
			}, nil)
	}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("native login did not enter credential load")
	}
	cancel()
	select {
	case err := <-done:
		storetest.Must(t, err)
	case <-time.After(time.Second):
		t.Fatal("cancelled resource load did not stop recovery")
	}
}
