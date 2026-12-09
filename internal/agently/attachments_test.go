package agently

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/viant/agently-core/protocol/agui"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storetest"
)

func uploadSessionClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	factory, err := NewFactory(server.URL+"/prefix", server.Client(), unusedCredentials{})
	storetest.Must(t, err)
	factory.tokens = nil
	factory.session = &sessionIdentity{principal: "backend-user", agent: "agent"}
	factory.http.Jar, err = cookiejar.New(nil)
	storetest.Must(t, err)
	u, err := url.Parse(factory.base)
	storetest.Must(t, err)
	factory.http.Jar.SetCookies(u, []*http.Cookie{{Name: "native_session", Value: "synthetic-session", Path: "/prefix", Secure: true}})
	return &Client{factory: factory, principal: "backend-user"}
}

func TestNativeUploadAndQueryAttachmentReferences(t *testing.T) {
	t.Run("with_question", func(t *testing.T) {
		testNativeUploadAndQueryAttachmentReferences(t, "Explain these files")
	})
	t.Run("files_only", func(t *testing.T) {
		testNativeUploadAndQueryAttachmentReferences(t, "")
	})
}

func testNativeUploadAndQueryAttachmentReferences(t *testing.T, text string) {
	t.Helper()
	const uri = "/v1/files/opaque-file?conversationId=conversation"
	var uploads, queries atomic.Int32
	client := uploadSessionClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("native session was replaced by bearer authentication")
		}
		if cookie, err := r.Cookie("native_session"); err != nil || cookie.Value != "synthetic-session" {
			t.Error("native session cookie missing")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /prefix/v1/api/auth/me":
			fmt.Fprint(w, `{"subject":"backend-user","provider":"session"}`)
		case "GET /prefix/v1/conversations/conversation":
			fmt.Fprint(w, `{"id":"conversation","createdByUserId":"backend-user","agentId":"agent","aguiThreadId":"opaque wire thread"}`)
		case "POST /prefix/v1/files":
			uploads.Add(1)
			if r.Header.Get("Origin") != "https://"+r.Host || !strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data;") {
				t.Error("native multipart mutation origin or content type missing")
			}
			storetest.Must(t, r.ParseMultipartForm(1<<20))
			defer r.MultipartForm.RemoveAll()
			if r.FormValue("conversationId") != "conversation" || r.FormValue("name") != "cat.png" || r.FormValue("contentType") != "image/png" || r.FormValue("resourceURI") != "" {
				t.Error("native upload fields differ from the requested file")
			}
			part, header, err := r.FormFile("file")
			storetest.Must(t, err)
			defer part.Close()
			data, err := io.ReadAll(part)
			storetest.Must(t, err)
			if string(data) != "bytes" || header.Filename != "cat.png" {
				t.Error("native multipart upload lost file bytes or name")
			}
			fmt.Fprintf(w, `{"id":"opaque-file","uri":%q,"name":"canonical-cat.png","mimeType":"image/png","size":5}`, uri)
		case "POST /prefix/v1/ag-ui/run":
			queries.Add(1)
			var input agui.RunAgentInput
			storetest.Must(t, json.NewDecoder(r.Body).Decode(&input))
			var props agui.ForwardedProps
			storetest.Must(t, json.Unmarshal(input.ForwardedProps, &props))
			want := []agui.AttachmentRef{
				{Name: "canonical-cat.png", URI: uri, Mime: "image/png"},
				{Name: "report.pdf", URI: "/v1/files/second?conversationId=conversation", Mime: "application/pdf"},
			}
			if input.ThreadID != "opaque wire thread" || input.RunID != "durable-request" || len(input.Messages) != 1 || input.Messages[0].ID != "durable-request" || props.Agently == nil || props.Agently.RequestID != "durable-request" || props.Agently.Operation != "chat" || props.Agently.Payload == nil || !reflect.DeepEqual(props.Agently.Payload.Attachments, want) {
				t.Fatalf("native attachments or durable request identity changed: %+v %+v", input, props)
			}
			var question string
			storetest.Must(t, json.Unmarshal(input.Messages[0].Content, &question))
			if question != text || props.Agently.Version != agui.ExtensionVersion {
				t.Error("attachment query lost its question or native extension version")
			}
			if props.Agently.Payload.AgentID != "agent" || props.Agently.Payload.UseServerState == nil || !*props.Agently.Payload.UseServerState {
				t.Error("native server state selection changed")
			}
			writeRunStarted(w, "opaque wire thread", "durable-request", "native-turn")
		case "GET /prefix/v1/conversations/conversation/transcript":
			fmt.Fprint(w, `{"conversation":{"conversationId":"conversation","turns":[{"turnId":"native-turn","status":"completed","assistant":{"final":{"content":"answer"}}}]}}`)
		default:
			t.Errorf("unexpected endpoint %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	ref, err := client.UploadFile(context.Background(), "conversation", gateway.FileContent{Name: "cat.png", MIMEType: "image/png", Data: []byte("bytes")})
	storetest.Must(t, err)
	if ref != (gateway.FileReference{ID: "opaque-file", URI: uri, Name: "canonical-cat.png", MIMEType: "image/png", SizeBytes: 5}) || uploads.Load() != 1 || queries.Load() != 0 {
		t.Fatalf("upload receipt or isolation incorrect: %+v uploads=%d queries=%d", ref, uploads.Load(), queries.Load())
	}
	turn, err := client.Query(context.Background(), gateway.Query{
		ConversationID: "conversation", MessageID: "durable-request", AgentID: "agent", Text: text,
		Attachments: []gateway.FileReference{ref, {ID: "second", URI: "/v1/files/second?conversationId=conversation", Name: "report.pdf", MIMEType: "application/pdf"}},
	}, nil)
	storetest.Must(t, err)
	if turn.Content != "answer" || uploads.Load() != 1 || queries.Load() != 1 || ref.URI != uri {
		t.Fatalf("query did not preserve uploaded references: %+v", turn)
	}
}

func TestNativeUploadFailuresAreRedactedAndNeverRetried(t *testing.T) {
	for _, test := range []struct {
		name, output string
		status       int
	}{
		{"unauthorized", "secret-marker response", 401},
		{"forbidden", "secret-marker response", 403},
		{"server_error", "secret-marker response", 503},
		{"redirect", "secret-marker response", 302},
		{"invalid_json", "secret-marker", 200},
		{"missing_id", `{"uri":"/v1/files/file?conversationId=c"}`, 200},
		{"missing_uri", `{"id":"file"}`, 200},
		{"malformed_uri", `{"id":"file","uri":"/v1/files/%zz?conversationId=c"}`, 200},
		{"invalid_id", `{"id":"secret-marker/file","uri":"/v1/files/file?conversationId=c"}`, 200},
		{"negative_size", `{"id":"file","uri":"/v1/files/file?conversationId=c","size":-1}`, 200},
		{"transport", "", 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			var posts atomic.Int32
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet && r.URL.Path == "/v1/conversations/c" {
					fmt.Fprint(w, `{"id":"c"}`)
					return
				}
				if r.Method != http.MethodPost || r.URL.Path != "/v1/files" {
					t.Errorf("upload invoked an agent or followed a redirect: %s %s", r.Method, r.URL.Path)
				}
				posts.Add(1)
				w.Header().Set("Location", "/secret-marker")
				w.WriteHeader(test.status)
				fmt.Fprint(w, test.output)
			}).(*Client)
			if test.name == "transport" {
				base := http.DefaultTransport
				client.factory.http.Transport = sessionRoundTripFunc(func(r *http.Request) (*http.Response, error) {
					if r.Method == http.MethodPost {
						posts.Add(1)
						return nil, errors.New("secret-marker transport error")
					}
					return base.RoundTrip(r)
				})
			}
			ref, err := client.UploadFile(context.Background(), "c", gateway.FileContent{Name: "file", Data: []byte("x")})
			if err == nil || ref != (gateway.FileReference{}) || posts.Load() != 1 || strings.Contains(fmt.Sprintf("%+v %#v", err, err), "secret-marker") {
				t.Fatalf("unsafe upload failure or retry: receipt=%+v attempts=%d error=%v", ref, posts.Load(), err)
			}
		})
	}
}

func TestNativeUploadMetadataDefaultsAndOwnershipPreflight(t *testing.T) {
	for _, failure := range []string{"", "subject", "owner", "agent", "generation"} {
		t.Run(failure, func(t *testing.T) {
			var uploads atomic.Int32
			var blocked atomic.Bool
			client := uploadSessionClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/prefix/v1/api/auth/me":
					subject := "backend-user"
					if failure == "subject" {
						subject = "other"
					}
					fmt.Fprintf(w, `{"subject":%q,"provider":"session"}`, subject)
				case "/prefix/v1/conversations/c":
					owner, agent := "backend-user", "agent"
					if failure == "owner" {
						owner = "other"
					}
					if failure == "agent" {
						agent = "other"
					}
					blocked.Store(failure == "generation")
					fmt.Fprintf(w, `{"id":"c","createdByUserId":%q,"agentId":%q}`, owner, agent)
				case "/prefix/v1/files":
					uploads.Add(1)
					fmt.Fprint(w, `{"id":"file","uri":"/v1/files/file?conversationId=c","size":1}`)
				default:
					t.Error("unexpected request during upload preflight")
				}
			})
			client.factory.guard = func() error {
				if blocked.Load() {
					return gateway.ErrUserAuthenticationUnavailable
				}
				return nil
			}
			ref, err := client.UploadFile(context.Background(), "c", gateway.FileContent{Name: "original.txt", MIMEType: "text/plain", Data: []byte("x")})
			if failure == "" {
				if err != nil || ref.Name != "original.txt" || ref.MIMEType != "text/plain" || uploads.Load() != 1 {
					t.Fatalf("native optional metadata defaults lost: %+v %v", ref, err)
				}
			} else if err == nil || ref != (gateway.FileReference{}) || uploads.Load() != 0 {
				t.Fatalf("preflight allowed upload under a changed identity: %+v uploads=%d err=%v", ref, uploads.Load(), err)
			}
		})
	}
}

func TestManagerNativeUploadCapabilityAndGeneration(t *testing.T) {
	for _, failure := range []string{"", "stale_before", "stale_during", "remote_unavailable"} {
		t.Run(failure, func(t *testing.T) {
			var uploads atomic.Int32
			var manager *Manager
			var factory *Factory
			var generation uint64
			native := uploadSessionClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/prefix/v1/api/auth/me":
					fmt.Fprint(w, `{"subject":"backend-user","provider":"session"}`)
				case "/prefix/v1/conversations/c":
					fmt.Fprint(w, `{"id":"c","createdByUserId":"backend-user","agentId":"agent"}`)
				case "/prefix/v1/files":
					uploads.Add(1)
					if failure == "stale_during" {
						manager.failed(generation, &APIError{Status: http.StatusServiceUnavailable})
						if !manager.ready(factory) {
							t.Error("replacement generation did not become ready")
						}
					}
					if failure == "remote_unavailable" {
						w.WriteHeader(http.StatusServiceUnavailable)
						fmt.Fprint(w, "secret-marker server failure")
						return
					}
					fmt.Fprint(w, `{"id":"file","uri":"/v1/files/file?conversationId=c","size":1}`)
				default:
					t.Error("upload invoked an unexpected backend endpoint")
				}
			})
			factory = native.factory
			manager = NewManager(nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if !manager.ready(factory) {
				t.Fatal("native factory did not become ready")
			}
			_, generation, _ = manager.snapshot()
			client, err := manager.ForIdentity(context.Background(), gateway.ExecutionIdentity{PrincipalID: "backend-user"})
			storetest.Must(t, err)
			uploader, ok := client.(gateway.FileUploader)
			if !ok {
				t.Fatal("shared manager hid the native file upload capability")
			}
			if failure == "stale_before" {
				manager.failed(generation, &APIError{Status: http.StatusServiceUnavailable})
			}
			ref, err := uploader.UploadFile(context.Background(), "c", gateway.FileContent{Name: "file.txt", MIMEType: "text/plain", Data: []byte("x")})
			if failure == "" {
				if err != nil || ref.ID != "file" || uploads.Load() != 1 || manager.State() != gateway.BackendReady {
					t.Fatalf("shared upload failed: %+v err=%v", ref, err)
				}
			} else {
				want := int32(1)
				if failure == "stale_before" {
					want = 0
				}
				if !errors.Is(err, gateway.ErrBackendUnavailable) || ref != (gateway.FileReference{}) || uploads.Load() != want {
					t.Fatalf("shared upload was replayed or escaped its generation: %+v uploads=%d err=%v", ref, uploads.Load(), err)
				}
				if failure == "stale_during" && manager.State() != gateway.BackendReady {
					t.Fatal("obsolete upload poisoned the replacement generation")
				}
				if failure == "remote_unavailable" && manager.State() != gateway.BackendRecovering {
					t.Fatal("shared upload failure bypassed existing recovery")
				}
			}
		})
	}
}

func TestManagerDoesNotAdvertiseUnsupportedFileUploads(t *testing.T) {
	manager := NewManager(nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if !manager.ready(genericFactory{client: failingClient{}}) {
		t.Fatal("generic backend did not become ready")
	}
	client, err := manager.ForIdentity(context.Background(), gateway.ExecutionIdentity{PrincipalID: "generic-user"})
	storetest.Must(t, err)
	if _, ok := client.(gateway.FileUploader); ok {
		t.Fatal("generic backend acquired an unsupported file upload capability")
	}
}
