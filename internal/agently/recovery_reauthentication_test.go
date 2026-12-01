package agently

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func TestManagerProtected401ReauthenticatesAfterExistingCooldown(t *testing.T) {
	for _, repaired := range []bool{false, true} {
		for _, serverFloor := range []time.Duration{0, 2 * time.Minute} {
			t.Run(time.Duration(serverFloor).String()+map[bool]string{false: "/persistent", true: "/repaired"}[repaired], func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					var calls atomic.Int32
					var denied atomic.Bool
					failure := loginFailure("workspace_metadata", "protected metadata unavailable", &APIError{
						Status: http.StatusUnauthorized, localRetryFloor: 30 * time.Second, RetryAfter: serverFloor,
					}, nil)
					first := &readinessFactory{verify: func(context.Context) error {
						if denied.Load() {
							return loginFailure("workspace_metadata", "protected metadata unavailable", &APIError{
								Status: http.StatusUnauthorized, localRetryFloor: 30 * time.Second,
							}, nil)
						}
						return nil
					}}
					m := NewManager(func(context.Context) (gateway.AgentlyClientFactory, error) {
						if calls.Add(1) == 1 {
							return first, nil
						}
						return &readinessFactory{}, nil
					}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
					m.probeInterval = time.Hour
					stop := startReadinessManager(t, m)
					defer stop()
					denied.Store(true)
					_, generation, _ := m.snapshot()
					m.failed(generation, failure)
					synctest.Wait()
					delay := max(30*time.Second, serverFloor)
					time.Sleep(delay - time.Second)
					synctest.Wait()
					if calls.Load() != 1 || m.State() != gateway.BackendRecovering {
						t.Fatal("protected 401 skipped the existing cooldown or server floor")
					}
					denied.Store(!repaired)
					time.Sleep(time.Second)
					synctest.Wait()
					wantCalls := int32(2)
					if repaired {
						wantCalls = 1
					}
					if calls.Load() != wantCalls || m.State() != gateway.BackendReady {
						t.Fatalf("recovery: logins=%d want=%d state=%s", calls.Load(), wantCalls, m.State())
					}
				})
			})
		}
	}
}

func TestManagerProtected401HonorsNewServerFloorBeforeOOB(t *testing.T) {
	for _, initialFloor := range []time.Duration{0, 2 * time.Minute} {
		t.Run(initialFloor.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				var probes atomic.Int32
				protected := loginFailure("workspace_metadata", "protected metadata unavailable", &APIError{
					Status: http.StatusUnauthorized, localRetryFloor: 30 * time.Second, RetryAfter: initialFloor,
				}, nil)
				factory := &readinessFactory{verify: func(context.Context) error {
					probes.Add(1)
					return loginFailure("workspace_metadata", "protected metadata unavailable", &APIError{
						Status: http.StatusUnauthorized, localRetryFloor: 30 * time.Second, RetryAfter: 2 * time.Minute,
					}, nil)
				}}
				m := NewManager(func(context.Context) (gateway.AgentlyClientFactory, error) {
					if calls.Add(1) == 1 {
						return factory, nil
					}
					return &readinessFactory{}, nil
				}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
				m.probeInterval = time.Hour
				stop := startReadinessManager(t, m)
				defer stop()
				_, generation, _ := m.snapshot()
				m.failed(generation, protected)
				time.Sleep(max(30*time.Second, initialFloor) + 119*time.Second)
				synctest.Wait()
				if calls.Load() != 1 || probes.Load() != 1 {
					t.Fatal("reauthentication bypassed the newly received Retry-After")
				}
				time.Sleep(time.Second)
				synctest.Wait()
				if calls.Load() != 2 || probes.Load() != 1 || m.State() != gateway.BackendReady {
					t.Fatal("a persistent Retry-After header deferred OOB forever instead of scheduling it once")
				}
			})
		})
	}
}

func TestManagerProtected401KeepsExistingOOBFailureBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var attemptsMu sync.Mutex
		var attempts []time.Time
		snapshotAttempts := func() []time.Time {
			attemptsMu.Lock()
			defer attemptsMu.Unlock()
			return append([]time.Time(nil), attempts...)
		}
		protected := loginFailure("workspace_metadata", "protected metadata unavailable", &APIError{
			Status: http.StatusUnauthorized, localRetryFloor: 30 * time.Second,
		}, nil)
		first := &readinessFactory{verify: func(context.Context) error { return protected }}
		rejected := oobResponseFailure("token exchange", &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}})
		m := NewManager(func(context.Context) (gateway.AgentlyClientFactory, error) {
			attemptsMu.Lock()
			attempts = append(attempts, time.Now())
			attempt := len(attempts)
			attemptsMu.Unlock()
			switch attempt {
			case 1:
				return first, nil
			case 2, 3:
				return nil, rejected
			default:
				return &readinessFactory{}, nil
			}
		}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		m.probeInterval = time.Hour
		stop := startReadinessManager(t, m)
		defer stop()
		_, generation, _ := m.snapshot()
		m.failed(generation, protected)
		synctest.Wait()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if len(snapshotAttempts()) != 2 {
			t.Fatal("persistent protected 401 restarted the refresh cooldown")
		}
		time.Sleep(8 * time.Second)
		synctest.Wait()
		times := snapshotAttempts()
		if len(times) != 3 || times[2].Sub(times[1]) < 3*time.Second || times[2].Sub(times[1]) > 7*time.Second {
			t.Fatal("first OOB token rejection lost the existing 3–7 second policy")
		}
		time.Sleep(time.Until(times[2].Add(59 * time.Second)))
		synctest.Wait()
		if len(snapshotAttempts()) != 3 {
			t.Fatal("subsequent OOB rejection skipped its existing cooldown")
		}
		time.Sleep(17 * time.Second)
		synctest.Wait()
		times = snapshotAttempts()
		if len(times) != 4 || m.State() != gateway.BackendReady || times[3].Sub(times[2]) > 75*time.Second {
			t.Fatal("subsequent OOB token rejection lost the existing 60–75 second policy")
		}
	})
}

func TestManagerCancelsOOBPendingAfterProtectedServerFloor(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		protected := loginFailure("workspace_metadata", "protected metadata unavailable", &APIError{
			Status: http.StatusUnauthorized, localRetryFloor: 30 * time.Second,
		}, nil)
		factory := &readinessFactory{verify: func(context.Context) error {
			return loginFailure("workspace_metadata", "protected metadata unavailable", &APIError{
				Status: http.StatusUnauthorized, localRetryFloor: 30 * time.Second, RetryAfter: 2 * time.Minute,
			}, nil)
		}}
		m := NewManager(func(context.Context) (gateway.AgentlyClientFactory, error) {
			calls.Add(1)
			return factory, nil
		}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		m.probeInterval = time.Hour
		stop := startReadinessManager(t, m)
		_, generation, _ := m.snapshot()
		m.failed(generation, protected)
		time.Sleep(31 * time.Second)
		synctest.Wait()
		current, _, _ := m.snapshot()
		if current != nil || calls.Load() != 1 {
			stop()
			t.Fatal("pending reauthentication did not retain the new server floor")
		}
		stop()
		time.Sleep(time.Hour)
		synctest.Wait()
		if calls.Load() != 1 {
			t.Fatal("cancelled recovery performed its pending OOB login")
		}
	})
}

func TestManagerProtected401ReauthenticationUsesNativeSessionPath(t *testing.T) {
	f := newLoginFixture(t)
	factory, err := f.login()
	storetest.Must(t, err)
	m := NewManager(func(context.Context) (gateway.AgentlyClientFactory, error) {
		// The fixture's fresh IdP/session flow repairs the protected API.
		f.mode.Store("")
		return f.login()
	}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	m.ready(factory)
	current, generation, _ := m.snapshot()
	f.mode.Store("metadata_unauthorized")
	err = current.(*Factory).Verify(context.Background())
	var failure *authFailure
	if !errors.As(err, &failure) || failure.category != "token_refresh_pending" {
		t.Fatalf("native protected 401: %v", err)
	}
	m.failed(generation, err)
	_, err = m.verifyOrLogin(context.Background())
	if err == nil || f.count("/authorize") != 1 {
		t.Fatal("native OOB bypassed Core's refresh cooldown")
	}
	// The scheduling test above proves the deadline. Advance the existing
	// deadline here to exercise the actual HTTP login without a real 30s wait.
	m.mu.Lock()
	m.notBefore = time.Now().Add(-time.Second)
	m.mu.Unlock()
	replacement, err := m.verifyOrLogin(context.Background())
	storetest.Must(t, err)
	if replacement == current || f.count("/authorize") != 2 || f.count("/v1/api/auth/session") != 2 || f.count("/v1/conversations") != 0 || f.count("/v1/ag-ui/run") != 0 {
		t.Fatal("native reauthentication reused the unusable SID or replayed work")
	}
	storetest.Must(t, replacement.(*Factory).Verify(context.Background()))
}

func TestManagerProtected401DoesNotReloginForOtherFailures(t *testing.T) {
	for _, status := range []int{http.StatusForbidden, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int32
				factory := &readinessFactory{verify: func(context.Context) error {
					return loginFailure("workspace_metadata", "protected metadata unavailable", &APIError{Status: status}, nil)
				}}
				m := NewManager(func(context.Context) (gateway.AgentlyClientFactory, error) {
					calls.Add(1)
					return factory, nil
				}, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
				m.probeInterval = time.Hour
				stop := startReadinessManager(t, m)
				defer stop()
				_, generation, _ := m.snapshot()
				m.failed(generation, loginFailure("workspace_metadata", "protected metadata unavailable", &APIError{
					Status: http.StatusUnauthorized, localRetryFloor: 30 * time.Second,
				}, nil))
				time.Sleep(31 * time.Second)
				synctest.Wait()
				if calls.Load() != 1 || m.State() != gateway.BackendRecovering {
					t.Fatal("a non-401 readiness failure replaced the session")
				}
			})
		})
	}
}
