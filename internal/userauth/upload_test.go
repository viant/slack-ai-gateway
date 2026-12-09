package userauth

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/viant/slack-ai-gateway/internal/gateway"
)

func TestUserUploadUsesCurrentNativeSession(t *testing.T) {
	for _, failure := range []string{"", "obsolete", "logout_before_post", "logout_during_post", "posted_401", "posted_403", "posted_503", "unsupported_backend"} {
		t.Run(failure, func(t *testing.T) {
			ctx := context.Background()
			store := newMemoryStore()
			core := newCoreFixture(t)
			service := testService(t, store, core)
			store.accountUsers[99] = "alice"
			logout := func() {
				if err := service.Account(ctx, &gateway.GatewayJob{ID: 99, Message: gateway.Message{AuthorID: "alice", JobKind: gateway.JobAccountLogout}}); err != nil {
					t.Error(err)
				}
			}
			var uploads, queries atomic.Int32
			base := core.server.Config.Handler
			core.server.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/conversations/c":
					if failure == "logout_before_post" {
						logout()
					}
					fmt.Fprint(w, `{"id":"c","createdByUserId":"sid-1","agentId":"steward"}`)
					return
				case "/v1/files":
					uploads.Add(1)
					if r.Method != http.MethodPost || r.Header.Get("Origin") != core.server.URL || r.Header.Get("Authorization") != "" {
						t.Error("upload bypassed the native authenticated mutation path")
					}
					if cookie, err := r.Cookie("native_session"); err != nil || cookie.Value != "sid-1" {
						t.Error("upload used a different session")
					}
					if failure == "logout_during_post" {
						logout()
					}
					switch failure {
					case "posted_401":
						w.WriteHeader(http.StatusUnauthorized)
					case "posted_403":
						w.WriteHeader(http.StatusForbidden)
					case "posted_503":
						w.WriteHeader(http.StatusServiceUnavailable)
					default:
						fmt.Fprint(w, `{"id":"file","uri":"/v1/files/file?conversationId=c","name":"cat.jpeg","mimeType":"image/jpeg","size":1}`)
						return
					}
					fmt.Fprint(w, "secret-marker upstream failure")
					return
				case "/v1/ag-ui/run":
					queries.Add(1)
					t.Error("upload dispatched an agent query")
				}
				base.ServeHTTP(w, r)
			})
			flow := beginFlow(t, service, store, "alice", 1)
			if result := flow.callback(t, flow.state, "code-"+flow.state); result.Code != http.StatusOK {
				t.Fatalf("fixture login failed: %d", result.Code)
			}
			client, err := service.ForIdentity(ctx, gateway.ExecutionIdentity{SlackUserID: "alice", PrincipalID: "sid-1"})
			if err != nil {
				t.Fatal(err)
			}
			if failure == "obsolete" {
				logout()
			}
			if failure == "unsupported_backend" {
				guarded := client.(*userClient)
				guarded.inner = struct{ gateway.AgentlyClient }{guarded.inner}
			}
			uploader, ok := client.(gateway.FileUploader)
			if !ok {
				t.Fatal("user client did not preserve the optional upload capability")
			}
			ref, err := uploader.UploadFile(ctx, "c", gateway.FileContent{Name: "cat.jpeg", MIMEType: "image/jpeg", Data: []byte("x")})
			if failure == "" {
				if err != nil || ref.ID != "file" || uploads.Load() != 1 {
					t.Fatalf("native upload failed: %+v %v", ref, err)
				}
			} else {
				if err == nil || ref != (gateway.FileReference{}) || strings.Contains(fmt.Sprintf("%+v %#v", err, err), "secret-marker") {
					t.Fatalf("unsafe upload result after authentication change: %+v %v", ref, err)
				}
				switch failure {
				case "posted_401":
					if !errors.Is(err, gateway.ErrUserAuthenticationRequired) || store.marks != 1 {
						t.Fatalf("401 did not require renewed sign-in: %v marks=%d", err, store.marks)
					}
				case "posted_403":
					if !errors.Is(err, gateway.ErrDenied) {
						t.Fatalf("403 did not retain denial: %v", err)
					}
				case "unsupported_backend":
					var unsupported *gateway.AttachmentError
					if !errors.As(err, &unsupported) || unsupported.Reason != "attachment_backend_unsupported" {
						t.Fatalf("optional backend capability was not reported: %v", err)
					}
				default:
					if !errors.Is(err, gateway.ErrUserAuthenticationRequired) && !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
						t.Fatalf("wrong upload authentication disposition: %v", err)
					}
				}
				want := int32(1)
				if failure == "obsolete" || failure == "logout_before_post" || failure == "unsupported_backend" {
					want = 0
				}
				if uploads.Load() != want {
					t.Fatalf("upload dispatched with stale credentials or retried: got=%d want=%d", uploads.Load(), want)
				}
			}
			if queries.Load() != 0 {
				t.Fatal("upload invoked an agent")
			}
		})
	}
}
