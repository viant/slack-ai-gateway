package slack

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func directoryResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}
}

func runDirectoryRecovery(t *testing.T, d *Directory, log *slog.Logger) func() error {
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- d.RunRecovery(ctx, log) }()
	synctest.Wait()
	return func() error {
		cancel()
		return <-done
	}
}

func TestDirectoryRecoveryLongOutage(t *testing.T) {
	for _, tc := range []struct{ days, readers int }{{1, 1}, {1, 100}, {7, 100}} {
		t.Run(fmt.Sprintf("%dd/%d_readers", tc.days, tc.readers), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := NewDirectory("private-token", "T")
				d.EnableRecovery()
				var requests []time.Time
				var healthy atomic.Bool
				d.client.Transport = diagnosticsTransport034(func(r *http.Request) (*http.Response, error) {
					if r.Method != http.MethodGet || r.URL.Path != "/api/conversations.info" || r.URL.Query().Get("channel") != "private-channel" {
						t.Errorf("wrong probe target: %s %s", r.Method, r.URL)
					}
					available := healthy.Load()
					requests = append(requests, time.Now())
					if !available {
						return directoryResponse(503, "private-response"), nil
					}
					return directoryResponse(200, `{"ok":true,"channel":{"id":"private-channel","is_im":true,"user":"alice"}}`), nil
				})
				ctx := t.Context()
				_, err := d.Channel(ctx, "T", "private-channel", true)
				if !gateway.IsTransientSlack(err) || !d.Blocked() || d.Epoch() != 1 || len(d.Changes()) != 1 {
					t.Fatalf("first failure did not block immediately: %v", err)
				}
				<-d.Changes()
				var logs bytes.Buffer
				stop := runDirectoryRecovery(t, d, slog.New(slog.NewTextHandler(&logs, nil)))
				defer func() {
					if err := stop(); err != nil {
						t.Error(err)
					}
				}()
				for range tc.readers {
					_, err = d.Channel(ctx, "T", "other-channel", true)
					if !gateway.IsTransientSlack(err) || gateway.SlackRetryDelay(err, 0) != 0 {
						t.Fatalf("local refusal invented a server delay: %#v", err)
					}
				}
				time.Sleep(time.Duration(tc.days) * 24 * time.Hour)
				synctest.Wait()
				probes := len(requests) - 1
				t.Logf("%d shared probes in %d days", probes, tc.days)
				if probes < 287*tc.days || probes > 306*tc.days || !d.Blocked() || len(d.Changes()) != 0 {
					t.Fatalf("unexpected outage state after %d probes", probes)
				}
				healthy.Store(true)
				time.Sleep(10 * time.Minute)
				synctest.Wait()
				if len(requests) != probes+2 || d.Blocked() || d.Epoch() != 1 || len(d.Changes()) != 1 {
					t.Fatalf("expected exactly one recovery probe, requests=%d", len(requests))
				}
				for i := 1; i < len(requests); i++ {
					want := []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute}[min(i-1, 3)]
					elapsed := requests[i].Sub(requests[i-1])
					if elapsed > want || elapsed < want*95/100 || i == 1 && elapsed != want {
						t.Fatalf("probe %d delayed %s, expected up to %s", i, elapsed, want)
					}
				}
				if _, err = d.Channel(ctx, "T", "private-channel", true); err != nil || len(requests) != probes+3 {
					t.Fatalf("fresh authorization was not requested: %v", err)
				}
				if strings.Contains(logs.String(), "private-") || strings.Count(logs.String(), "\n") != probes+2 {
					t.Fatal("expected one sanitized log per failure or recovery")
				}
				for _, name := range []string{"slack_api_degraded", "slack_api_unavailable", "slack_api_recovery_attempt", "slack_api_recovered"} {
					if !strings.Contains(logs.String(), name) {
						t.Errorf("missing %s", name)
					}
				}
			})
		})
	}
}

func TestDirectoryRecoveryIndependentMethods(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewDirectory("synthetic", "T")
		var channels, users atomic.Int32
		d.client.Transport = diagnosticsTransport034(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/api/conversations.info" {
				switch channels.Add(1) {
				case 1:
					return directoryResponse(408, ""), nil
				case 4:
					return directoryResponse(200, `{"ok":false,"error":"service_unavailable"}`), nil
				}
				return directoryResponse(200, `{"ok":false,"error":"channel_not_found"}`), nil
			}
			if r.URL.Query().Get("user") != "alice" {
				t.Errorf("unexpected user lookup: %s", r.URL)
			}
			switch users.Add(1) {
			case 1:
				return &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"80"}}, Body: http.NoBody}, nil
			case 2:
				until := time.Now().UTC().Add(5 * time.Minute).Format(http.TimeFormat)
				return &http.Response{StatusCode: 503, Header: http.Header{"Retry-After": {until}}, Body: http.NoBody}, nil
			}
			return directoryResponse(200, `{"ok":false,"error":"user_not_found"}`), nil
		})
		stop := runDirectoryRecovery(t, d, quietLog())
		defer stop()
		ctx := t.Context()
		_, _ = d.Channel(ctx, "T", "C", true)
		<-d.Changes()
		_, _ = d.User(ctx, "T", "alice")
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if channels.Load() != 2 || users.Load() != 1 || !d.Blocked() || len(d.Changes()) != 0 || d.Epoch() != 1 {
			t.Fatal("single-method recovery reopened the integration")
		}
		if _, err := d.Channel(ctx, "T", "C", true); !errors.Is(err, gateway.ErrDenied) || channels.Load() != 3 {
			t.Fatalf("denial did not permit a new channel lookup: %v", err)
		}
		if _, err := d.User(ctx, "T", "bob"); gateway.SlackRetryDelay(err, 0) != 50*time.Second || users.Load() != 1 {
			t.Fatalf("server floor not enforced for another user: %v", err)
		}
		time.Sleep(50 * time.Second)
		synctest.Wait()
		if users.Load() != 2 || !d.Blocked() {
			t.Fatal("missing probe at Retry-After")
		}
		time.Sleep(299 * time.Second)
		synctest.Wait()
		if users.Load() != 2 {
			t.Fatal("jitter shortened the server floor")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if users.Load() != 3 || d.Blocked() || len(d.Changes()) != 1 || d.Epoch() != 1 {
			t.Fatal("last method did not recover")
		}
		<-d.Changes()
		if _, err := d.Channel(ctx, "T", "C", true); !gateway.IsTransientSlack(err) || d.Epoch() != 2 || !d.Blocked() {
			t.Fatal("new service error did not start a second outage")
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if channels.Load() != 5 || d.Blocked() || len(d.Changes()) != 1 {
			t.Fatal("new outage did not reset the backoff or coalesce notifications")
		}
	})
}

func TestDirectoryRecoveryConcurrentFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewDirectory("synthetic", "T")
		var calls atomic.Int32
		fail, staleSuccess, staleFailure := make(chan struct{}), make(chan struct{}), make(chan struct{})
		d.client.Transport = diagnosticsTransport034(func(r *http.Request) (*http.Response, error) {
			n := calls.Add(1)
			switch {
			case n == 1:
				<-staleSuccess
			case n == 2:
				<-staleFailure
				return directoryResponse(502, ""), nil
			case n <= 100:
				<-fail
				return directoryResponse(502, ""), nil
			}
			return directoryResponse(200, `{"ok":true,"channel":{"id":"D","is_im":true,"user":"alice"}}`), nil
		})
		stop := runDirectoryRecovery(t, d, quietLog())
		defer stop()
		for range 100 {
			go func() { _, _ = d.Channel(t.Context(), "T", "D", true) }()
		}
		synctest.Wait()
		close(fail)
		synctest.Wait()
		close(staleSuccess)
		synctest.Wait()
		if !d.Blocked() || calls.Load() != 100 || d.Epoch() != 1 {
			t.Fatal("a stale success cleared the outage")
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		close(staleFailure)
		synctest.Wait()
		if d.Blocked() || calls.Load() != 101 || d.Epoch() != 1 {
			t.Fatalf("expected a single probe after 30s, calls=%d", calls.Load())
		}
	})
}

func TestDirectoryRecoveryScopeAndShutdown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d := NewDirectory("synthetic", "T")
		calls := 0
		d.client.Transport = diagnosticsTransport034(func(r *http.Request) (*http.Response, error) {
			calls++
			switch calls {
			case 1:
				return directoryResponse(200, `{"ok":true,"user":{"id":"alice"}}`), nil
			case 2:
				return directoryResponse(200, `{"ok":false,"error":"user_not_found"}`), nil
			}
			<-r.Context().Done()
			return nil, r.Context().Err()
		})
		stop := runDirectoryRecovery(t, d, quietLog())
		ctx := t.Context()
		short, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		start := time.Now()
		for _, c := range []context.Context{ctx, ctx, short} {
			if _, err := d.User(c, "T", "alice"); err == nil || d.Blocked() {
				t.Fatalf("target-specific failure or caller timeout blocked all users: %v", err)
			}
		}
		if time.Since(start) != time.Second {
			t.Fatal("caller deadline was ignored")
		}
		start = time.Now()
		if _, err := d.User(ctx, "T", "alice"); !gateway.IsTransientSlack(err) || !d.Blocked() || time.Since(start) != 10*time.Second {
			t.Fatal("directory transport timeout did not block at 10s")
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		start = time.Now()
		if err := stop(); err != nil || calls != 5 || time.Since(start) != 0 || !d.Blocked() {
			t.Fatalf("shutdown did not cancel in-flight probe: err=%v calls=%d", err, calls)
		}
	})
}

func TestDirectoryRecoveryPermanentProbeFailure(t *testing.T) {
	for _, code := range []string{"token_revoked", "missing_scope"} {
		t.Run(code, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := NewDirectory("synthetic", "T")
				calls := 0
				d.client.Transport = diagnosticsTransport034(func(r *http.Request) (*http.Response, error) {
					calls++
					if calls == 1 {
						return directoryResponse(200, "invalid-json"), nil
					}
					return directoryResponse(200, `{"ok":false,"error":"`+code+`"}`), nil
				})
				stop := runDirectoryRecovery(t, d, quietLog())
				_, _ = d.User(t.Context(), "T", "alice")
				time.Sleep(time.Hour)
				synctest.Wait()
				err := stop()
				var failure *gateway.SlackFailure
				if !errors.As(err, &failure) || failure.Code != code || !d.Blocked() || calls != 2 {
					t.Fatalf("permanent failure not propagated: %#v calls=%d", err, calls)
				}
			})
		})
	}
}
