package userauth_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"html"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
	coreauth "github.com/viant/agently-core/service/auth"
	"github.com/viant/slack-ai-gateway/internal/agently"
	"github.com/viant/slack-ai-gateway/internal/gateway"
	"github.com/viant/slack-ai-gateway/internal/storage"
	"github.com/viant/slack-ai-gateway/internal/storage/sqlite"
	"github.com/viant/slack-ai-gateway/internal/storetest"
	"github.com/viant/slack-ai-gateway/internal/userauth"
)

const historicalSignedOut034 = "Checking this request was paused because the gateway was signed out. If you are still signed out, use !account login."

// Every admission, account transition, observation, notice and receipt below
// uses the real workers, native Datly graphs and SQLite. The pinned Core owns
// OAuth/session validation; only its IdP and business execution are synthetic.
func TestSubmittedTaskResumesThroughNativeLoginInAnotherThread034(t *testing.T) {
	for _, completedAgo := range []time.Duration{0, 8 * time.Minute} {
		name := "login_while_still_running"
		if completedAgo != 0 {
			name = "login_eight_minutes_after_backend_completion"
		}
		t.Run(name, func(t *testing.T) {
			displayName := ""
			if completedAgo != 0 {
				displayName = "Example Assistant"
			}
			f := newNativeTask034(t, displayName)
			ctx := context.Background()
			f.login(t, "initial-login", "300.1")
			question := f.message("long-task", "100.1", "Run the synthetic long task")
			jobID := f.accept(t, question)
			f.step(t)
			started := f.job(t, jobID)
			if started.State != "querying" || started.BackendSubmissionStartedAt == 0 || started.ObservedState != "running" || started.GatewayRequestID == "" {
				t.Fatalf("native query was not durably running: %+v", started)
			}
			f.control(t, "logout", "100.1", "!account logout")
			logout := f.deliver(t)
			if logout.RootTS != "100.1" || !strings.Contains(logout.Text, "Signed out of the gateway") {
				t.Fatalf("logout left its account thread: %+v", logout)
			}
			signedOut, err := f.store.UserSession(ctx, "U_alice")
			storetest.Must(t, err)
			if signedOut.State != "signed_out" || signedOut.SessionValue != "" {
				t.Fatal("logout did not remove the native gateway link")
			}
			f.pollNow(t, jobID)
			f.step(t)

			// Capture the actual outbox send snapshot while signed out, then let
			// login win before Slack receives it. No stale-message cancellation is
			// assumed: its immutable text must remain accurate after that race.
			var queued *gateway.PreparedOutbound
			storetest.Must(t, gateway.InThread(ctx, f.store, func(local gateway.Store) error {
				var err error
				queued, err = f.delivery.Prepare(ctx, local)
				return err
			}))
			if queued == nil {
				t.Fatal("signed-out observation did not create a native outbox notice")
			}

			if completedAgo != 0 {
				completedAt := time.Now().UTC().Truncate(time.Millisecond).Add(-completedAgo)
				f.business.complete(completedAt)
				// Age only time facts on this isolated database. This is the same
				// continuous uncertainty interval a live gateway retains while
				// signed out; avoid a real eight-minute sleep or a second clock.
				_, err := f.sql.ExecContext(ctx, `UPDATE gateway_job SET backend_submission_started_at=?, backend_observed_at=?, backend_observation_uncertain_since=? WHERE id=?`, completedAt.Add(-time.Minute), completedAt.Add(-time.Second), completedAt, jobID)
				storetest.Must(t, err)
				aged := f.job(t, jobID)
				if time.Since(time.UnixMilli(aged.ObservationUncertainSince)) < completedAgo || aged.ObservationUncertainSince-aged.BackendSubmissionStartedAt != time.Minute.Milliseconds() {
					t.Fatal("fixture did not retain eight minutes of submitted uncertainty")
				}
			}
			// Another real signed-out reconciliation must preserve the logout
			// generation and the one notice already captured by the sender.
			f.pollNow(t, jobID)
			f.step(t)
			afterPoll, err := f.store.UserSession(ctx, "U_alice")
			storetest.Must(t, err)
			if afterPoll.Revision != signedOut.Revision || afterPoll.State != "signed_out" {
				t.Fatal("background reconciliation replaced deliberate logout")
			}
			f.assertNoticeCount(t, jobID, 1)

			loginMessage := f.message("replacement-login", "200.1", "!account login")
			f.accept(t, loginMessage)
			f.stepAccount(t)
			login := f.deliver(t)
			label := "Sign in"
			if displayName != "" {
				label += " to " + displayName
			}
			if login.RootTS != "200.1" || login.Format != gateway.ReplyMarkdown || !strings.HasPrefix(login.Text, "["+label+"](") {
				t.Fatalf("login invitation left W2: %+v", login)
			}
			f.completeLogin(t, login.Text)
			ready, err := f.store.UserSession(ctx, "U_alice")
			storetest.Must(t, err)
			if ready.State != "ready" || ready.PrincipalID != "alice" || ready.SessionValue == "" || ready.Revision <= signedOut.Revision {
				t.Fatal("same native backend account was not reconnected")
			}
			if calls := f.business.counts(); calls.queries != 1 || calls.executions != 1 || calls.attachments != 0 {
				t.Fatalf("account login replayed or observed the request: %+v", calls)
			}

			result := queued.Send(ctx)
			storetest.Must(t, result.Err)
			storetest.Must(t, gateway.InThread(ctx, f.store, func(local gateway.Store) error { return result.Commit(ctx, local) }))
			historical := f.sender.messages[len(f.sender.messages)-1]
			if historical.JobID != jobID || historical.RootTS != "100.1" || historical.Kind != gateway.DeliveryAuthenticationNotice || historical.Format != gateway.ReplyPlain || historical.Text != historicalSignedOut034 {
				t.Fatalf("captured signed-out notice was inaccurate after login: %+v", historical)
			}
			unchanged, err := f.store.UserSession(ctx, "U_alice")
			storetest.Must(t, err)
			if unchanged.State != "ready" || unchanged.Revision != ready.Revision || unchanged.SessionValue != ready.SessionValue || unchanged.PrincipalID != ready.PrincipalID {
				t.Fatal("late historical notice changed the newly ready session")
			}

			if completedAgo == 0 {
				f.pollNow(t, jobID)
				f.step(t)
				observed := f.job(t, jobID)
				if observed.State != "querying" || observed.ObservedState != "running" || observed.ObservationUncertain || observed.Reason != "" {
					t.Fatalf("login failed to resume observation of the running task: %+v", observed)
				}
				f.business.complete(time.Now().UTC())
			}
			f.pollNow(t, jobID)
			f.step(t)
			link := f.deliver(t)
			responseLabel := "View full response"
			if displayName != "" {
				responseLabel += " in " + displayName
			}
			wantLink := "[" + responseLabel + "](" + f.backendURL + "/conversation/conversation-alice)"
			if link.JobID != jobID || link.RootTS != "100.1" || link.ChannelID != question.ChannelID || link.Kind != gateway.DeliveryResponse || link.Format != gateway.ReplyMarkdown || link.Text != wantLink {
				t.Fatalf("conversation link did not return separately to original W1: %+v", link)
			}
			answer := f.deliver(t)
			wantAnswer := "the original task finished"
			if answer.JobID != jobID || answer.RootTS != "100.1" || answer.ChannelID != question.ChannelID || answer.Kind != gateway.DeliveryResponse || answer.Text != wantAnswer {
				t.Fatalf("final answer did not return to original W1: %+v", answer)
			}
			finished := f.job(t, jobID)
			if finished.State != "completed" || finished.Outcome != "completed" || finished.ObservedState != "completed" || finished.ObservationUncertain || finished.Reason != "" || finished.GatewayRequestID != started.GatewayRequestID {
				t.Fatalf("same submitted request did not settle: %+v", finished)
			}
			view, err := f.store.Status(ctx, 30)
			storetest.Must(t, err)
			if len(view.ConversationBindings) != 1 || view.ConversationBindings[0].ThreadTS != "100.1" || view.ConversationBindings[0].OwnerID != "U_alice" || view.ConversationBindings[0].PrincipalID != "alice" || view.ConversationBindings[0].State == "closed" {
				t.Fatalf("account controls changed W1's native binding: %+v", view.ConversationBindings)
			}
			answers := 0
			for _, sent := range f.sender.messages {
				if sent.Kind == gateway.DeliveryResponse {
					answers++
				}
			}
			if answers != 2 {
				t.Fatalf("delivered %d response parts for one original execution", answers)
			}
			// Slack redelivery exercises native admission deduplication after the
			// account round trip, without any fixture-side idempotency behavior.
			for _, message := range []gateway.Message{question, loginMessage} {
				duplicate, err := f.intake.Accept(ctx, message)
				storetest.Must(t, err)
				if !duplicate.Duplicate {
					t.Fatal("Slack event replay was admitted as new work")
				}
			}
			if worked, err := f.worker.Step(ctx); err != nil || worked {
				t.Fatalf("settled request was automatically replayed: worked=%t err=%v", worked, err)
			}
			if worked, err := f.worker.StepAccount(ctx); err != nil || worked {
				t.Fatalf("login redelivery issued another invitation: worked=%t err=%v", worked, err)
			}
			if worked, err := f.delivery.Step(ctx); err != nil || worked {
				t.Fatalf("another answer or notice remained queued: worked=%t err=%v", worked, err)
			}
			calls := f.business.counts()
			wantAttachments := 1
			if completedAgo == 0 {
				wantAttachments = 2
			}
			if calls.queries != 1 || calls.executions != 1 || calls.creates != 1 || calls.attachments != wantAttachments {
				t.Fatalf("native reconciliation submitted extra execution: %+v", calls)
			}
		})
	}
}

type nativeTask034 struct {
	store       storage.Store
	sql         *sql.DB
	service     *userauth.Service
	webURL      string
	backendURL  string
	displayName string
	intake      gateway.Intake
	worker      gateway.Worker
	delivery    gateway.DeliveryWorker
	sender      *nativeSender034
	business    *nativeBusiness034
}

type nativeDirectory034 struct{ nativeLoginDirectory }

func (nativeDirectory034) Channel(_ context.Context, workspace, channel string, _ bool) (gateway.ChannelInfo, error) {
	return gateway.ChannelInfo{WorkspaceID: workspace, ID: channel, IM: true, PeerID: "U_alice"}, nil
}

type nativeSender034 struct {
	messages []gateway.SlackOutgoingMessage
}

func (s *nativeSender034) Send(_ context.Context, message gateway.SlackOutgoingMessage) (string, error) {
	s.messages = append(s.messages, message)
	return fmt.Sprintf("300.%06d", len(s.messages)), nil
}

type nativeCalls034 struct{ creates, queries, executions, attachments int }

type nativeBusiness034 struct {
	mu          sync.Mutex
	calls       nativeCalls034
	requestID   string
	completedAt time.Time
}

func (b *nativeBusiness034) complete(at time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.completedAt = at
}

func (b *nativeBusiness034) counts() nativeCalls034 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.calls
}

func (b *nativeBusiness034) serve(t *testing.T, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if coreauth.EffectiveUserID(r.Context()) != "alice" {
		http.Error(w, "missing native fixture identity", http.StatusUnauthorized)
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	switch r.URL.Path {
	case "/v1/workspace/metadata":
		_, _ = io.WriteString(w, `{"agentInfos":[{"id":"steward"}]}`)
	case "/v1/conversations":
		b.calls.creates++
		_, _ = io.WriteString(w, `{"id":"conversation-alice"}`)
	case "/v1/conversations/conversation-alice":
		_, _ = io.WriteString(w, `{"id":"conversation-alice","createdByUserId":"alice","agentId":"steward","aguiThreadId":"wire-thread"}`)
	case "/v1/ag-ui/run":
		var input struct {
			ThreadID, RunID string
			Messages        []json.RawMessage
			ForwardedProps  struct {
				Agently struct {
					Operation string
					Payload   map[string]json.RawMessage
				}
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if input.ThreadID != "wire-thread" || input.RunID == "" {
			t.Error("native business request changed its thread/request identity")
		}
		switch input.ForwardedProps.Agently.Operation {
		case "chat":
			// Count every submission as an execution, including a replay. The
			// synthetic producer intentionally supplies no idempotency behavior.
			b.calls.queries++
			b.calls.executions++
			b.requestID = input.RunID
			if len(input.Messages) != 1 {
				t.Error("native query lost the original prompt")
			}
		case "run.attach":
			b.calls.attachments++
			if input.RunID != b.requestID || len(input.Messages) != 0 || len(input.ForwardedProps.Agently.Payload) != 0 {
				t.Error("read-only attachment replayed input or changed the submitted request")
			}
		default:
			t.Error("unexpected native business operation")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"type\":\"RUN_STARTED\",\"threadId\":\"wire-thread\",\"runId\":%q,\"protocolVersion\":\"1.0\",\"metadata\":{\"agently\":{\"identityVersion\":\"1\",\"nativeTurnId\":\"native-turn\"}}}\n\n", input.RunID)
	case "/v1/conversations/conversation-alice/transcript":
		state := "running"
		if !b.completedAt.IsZero() && !b.completedAt.After(time.Now()) {
			state = "completed"
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"conversation": map[string]any{"conversationId": "conversation-alice", "turns": []any{map[string]any{"turnId": "native-turn", "status": state, "assistant": map[string]any{"final": map[string]string{"content": "the original task finished"}}}}}})
	default:
		http.NotFound(w, r)
	}
}

func newNativeTask034(t *testing.T, displayName string) *nativeTask034 {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	storetest.Must(t, err)
	type grant struct {
		redirect, challenge string
		used                bool
	}
	var mu sync.Mutex
	grants := map[string]*grant{}
	var idp *httptest.Server
	idp = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/authorize":
			q := r.URL.Query()
			if q.Get("login_hint") != "alice" || q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") == "" {
				http.Error(w, "invalid synthetic authorization", http.StatusBadRequest)
				return
			}
			mu.Lock()
			code := fmt.Sprintf("fixture-%d", len(grants))
			grants[code] = &grant{redirect: q.Get("redirect_uri"), challenge: q.Get("code_challenge")}
			mu.Unlock()
			u, _ := url.Parse(q.Get("redirect_uri"))
			values := u.Query()
			values.Set("code", code)
			values.Set("state", q.Get("state"))
			u.RawQuery = values.Encode()
			http.Redirect(w, r, u.String(), http.StatusFound)
		case "/token":
			_ = r.ParseForm()
			mu.Lock()
			defer mu.Unlock()
			g := grants[r.Form.Get("code")]
			hash := sha256.Sum256([]byte(r.Form.Get("code_verifier")))
			client, secret, ok := r.BasicAuth()
			if g == nil || g.used || g.redirect != r.Form.Get("redirect_uri") || g.challenge != base64.RawURLEncoding.EncodeToString(hash[:]) || !ok || client != "fixture-client" || secret != "synthetic-secret" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":"invalid_grant"}`)
				return
			}
			g.used = true
			sign := func(audience string) string {
				token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{"iss": idp.URL, "sub": "alice", "preferred_username": "alice", "aud": audience, "iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(), "scope": "openid profile"})
				token.Header["kid"] = "fixture"
				raw, err := token.SignedString(key)
				if err != nil {
					panic(err)
				}
				return raw
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": sign("fixture-api"), "id_token": sign("fixture-client"), "refresh_token": "synthetic-refresh-alice", "token_type": "Bearer", "scope": "openid profile", "expires_in": 3600})
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{"issuer": idp.URL, "jwks_uri": idp.URL + "/keys"})
		case "/keys":
			_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{map[string]any{"kty": "RSA", "alg": "RS256", "use": "sig", "kid": "fixture", "n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes())}}})
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(idp.Close)
	var current atomic.Pointer[userauth.Service]
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { current.Load().ServeHTTP(w, r) }))
	t.Cleanup(web.Close)
	workspace := t.TempDir()
	oauthPath := filepath.Join(workspace, "oauth.json")
	oauthJSON, _ := json.Marshal(map[string]any{"authURL": idp.URL + "/authorize", "tokenURL": idp.URL + "/token", "clientID": "fixture-client", "clientSecret": "synthetic-secret", "scopes": []string{"openid", "profile"}})
	storetest.Must(t, os.WriteFile(oauthPath, oauthJSON, 0600))
	authConfig := &coreauth.Config{Enabled: true, CookieName: "fixture_session", IpHashKey: "synthetic-ip-key", OAuth: &coreauth.OAuth{Mode: "bff", Name: "fixture-provider", Client: &coreauth.OAuthClient{ConfigURL: oauthPath, ClientID: "fixture-client", Issuer: idp.URL, JWKSURL: idp.URL + "/keys", Audiences: []string{"fixture-api"}, Scopes: []string{"openid", "profile"}, RedirectURIs: []string{web.URL + "/auth/agently/personal/callback"}}}}
	configJSON, _ := json.Marshal(map[string]any{"auth": authConfig})
	storetest.Must(t, os.WriteFile(filepath.Join(workspace, "config.yaml"), configJSON, 0600))
	native, err := coreauth.NewRuntime(ctx, workspace, nil)
	storetest.Must(t, err)
	if native == nil {
		t.Fatal("native Core authentication was not enabled")
	}
	business := &nativeBusiness034{}
	core := httptest.NewServer(coreauth.WithAuthExtensions(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { business.serve(t, w, r) }), native))
	t.Cleanup(core.Close)
	broker, err := agently.NewBrowserBroker(core.URL, "steward", nil)
	storetest.Must(t, err)
	path := filepath.Join(t.TempDir(), "task.sqlite")
	root, err := sqlite.Open(ctx, path, true)
	storetest.Must(t, err)
	t.Cleanup(func() { storetest.Must(t, root.Close()) })
	storetest.Must(t, root.Migrate(ctx))
	identities, err := root.ReconcileIntegrations(ctx, []storage.Integration{{Name: "personal", AppID: "A", WorkspaceID: "T", BackendType: "agently", BackendURL: core.URL, BackendAgentID: "steward", IdentityMode: "slack_user"}})
	storetest.Must(t, err)
	scope := root.Scope(identities[0].ID)
	service, err := userauth.New(userauth.Options{IntegrationName: "personal", IntegrationID: identities[0].ID, DisplayName: displayName, PublicURL: web.URL, WorkspaceID: "T", Directory: nativeDirectory034{}, Store: scope, Broker: broker})
	storetest.Must(t, err)
	current.Store(service)
	resolver, err := gateway.NewChannelPolicyResolver(gateway.ChannelScope{}, gateway.AccessRules{DirectMessages: &gateway.DirectMessageRule{Enabled: true, Users: &gateway.UserRule{Scope: "workspace_members_only"}}})
	storetest.Must(t, err)
	route := gateway.Route{AppID: "A", WorkspaceID: "T", Resolver: resolver}
	policy := gateway.UserPolicy{Route: route, Directory: nativeDirectory034{}, Authentication: service}
	raw, err := sql.Open("sqlite", path)
	storetest.Must(t, err)
	t.Cleanup(func() { storetest.Must(t, raw.Close()) })
	sender := &nativeSender034{}
	return &nativeTask034{store: scope, sql: raw, service: service, webURL: web.URL, backendURL: core.URL, displayName: displayName, business: business, sender: sender,
		intake:   gateway.Intake{Store: scope, Route: route, StatusMode: gateway.StatusHybrid},
		worker:   gateway.Worker{Store: scope, Clients: service, UserAuthentication: service, Policy: policy, AgentID: "steward", DisplayName: displayName, Timing: gateway.QueryTiming{PollInitial: time.Millisecond}},
		delivery: gateway.DeliveryWorker{Store: scope, Sender: sender, Policy: policy}}
}

func (f *nativeTask034) message(event, root, text string) gateway.Message {
	return gateway.Message{ThreadKey: gateway.ThreadKey{WorkspaceID: "T", ChannelID: "D_alice", RootTS: root}, AppID: "A", EventID: event, AuthorID: "U_alice", MessageTS: event, Surface: gateway.SurfaceDirectMessage, Text: text}
}

func (f *nativeTask034) accept(t *testing.T, message gateway.Message) int64 {
	t.Helper()
	result, err := f.intake.Accept(context.Background(), message)
	storetest.Must(t, err)
	if !result.Accepted || result.Duplicate {
		t.Fatal("new native Slack event was not accepted")
	}
	var id int64
	storetest.Must(t, f.sql.QueryRow("SELECT id FROM gateway_job WHERE slack_event_id=?", message.EventID).Scan(&id))
	return id
}

func (f *nativeTask034) step(t *testing.T) {
	t.Helper()
	worked, err := f.worker.Step(context.Background())
	storetest.Must(t, err)
	if !worked {
		t.Fatal("native worker did not claim the question or existing poll")
	}
}

func (f *nativeTask034) stepAccount(t *testing.T) {
	t.Helper()
	worked, err := f.worker.StepAccount(context.Background())
	storetest.Must(t, err)
	if !worked {
		t.Fatal("native worker did not claim the account command")
	}
}

func (f *nativeTask034) control(t *testing.T, event, root, text string) {
	t.Helper()
	f.accept(t, f.message(event, root, text))
	f.stepAccount(t)
}

func (f *nativeTask034) deliver(t *testing.T) gateway.SlackOutgoingMessage {
	t.Helper()
	before := len(f.sender.messages)
	worked, err := f.delivery.Step(context.Background())
	storetest.Must(t, err)
	if !worked || len(f.sender.messages) != before+1 {
		t.Fatal("native outbox did not deliver exactly one reply")
	}
	return f.sender.messages[before]
}

func (f *nativeTask034) login(t *testing.T, event, root string) {
	t.Helper()
	f.control(t, event, root, "!account login")
	f.completeLogin(t, f.deliver(t).Text)
}

func (f *nativeTask034) completeLogin(t *testing.T, notice string) {
	t.Helper()
	match := regexp.MustCompile(`\[Sign in(?:\\.|[^\\\]])*\]\((https?://[^)\s]+)\)`).FindStringSubmatch(notice)
	if len(match) != 2 {
		t.Fatalf("native login invitation missing: %s", notice)
	}
	browser, authorize := nativeBeginLogin032(t, f.webURL, f.service.BasePath(), match[1])
	body := nativeCompleteLogin032(t, browser, authorize, "alice", http.StatusOK)
	connected := "Connected"
	if f.displayName != "" {
		connected += " to " + f.displayName
	}
	if !strings.Contains(html.UnescapeString(body), connected+" as alice.") {
		t.Fatal("native callback did not distinguish assistant name from the actual connected account")
	}
	principal, err := f.service.Resolve(context.Background(), "U_alice", "alice")
	storetest.Must(t, err)
	if principal != "alice" {
		t.Fatal("native callback published another account")
	}
}

func (f *nativeTask034) pollNow(t *testing.T, id int64) {
	t.Helper()
	_, err := f.sql.Exec("UPDATE gateway_job SET backend_next_poll_at=NULL WHERE id=?", id)
	storetest.Must(t, err)
}

func (f *nativeTask034) job(t *testing.T, id int64) storage.GatewayJobMetadata {
	t.Helper()
	view, err := f.store.Status(context.Background(), 30)
	storetest.Must(t, err)
	for _, job := range view.GatewayJobs {
		if job.ID == id {
			return job
		}
	}
	t.Fatal("missing native job metadata")
	return storage.GatewayJobMetadata{}
}

func (f *nativeTask034) assertNoticeCount(t *testing.T, id int64, want int) {
	t.Helper()
	var notices int
	storetest.Must(t, f.sql.QueryRow("SELECT COUNT(*) FROM slack_outgoing_message WHERE job_id=? AND slack_message_kind='authentication_notice'", id).Scan(&notices))
	if notices != want {
		t.Fatalf("submitted authentication interruption has %d notices, want %d", notices, want)
	}
}
