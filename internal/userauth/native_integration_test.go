package userauth_test

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/http/cookiejar"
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

// This exercises the real gateway service, real native Datly persistence and
// the pinned Core HTTP auth runtime. Only the IdP and business API are synthetic;
// no standalone auth-handler replacement or real account is used.
func TestIndividualLoginThroughNativeCoreAndDurableGatewayRestart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	storetest.Must(t, err)
	type grant struct {
		user, redirect, challenge string
		used                      bool
	}
	var mu sync.Mutex
	grants := map[string]*grant{}
	var idp *httptest.Server
	sign := func(subject, audience string) string {
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{"iss": idp.URL, "sub": subject, "preferred_username": subject, "aud": audience,
			"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(), "scope": "openid profile"})
		token.Header["kid"] = "fixture"
		raw, err := token.SignedString(key)
		if err != nil {
			panic(err)
		}
		return raw
	}
	idp = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/authorize":
			q := r.URL.Query()
			user := q.Get("login_hint")
			if (user != "alice" && user != "bob") || q.Get("code_challenge_method") != "S256" || q.Get("code_challenge") == "" {
				http.Error(w, "invalid synthetic authorization", 400)
				return
			}
			mu.Lock()
			code := fmt.Sprintf("fixture-%d", len(grants))
			grants[code] = &grant{user: user, redirect: q.Get("redirect_uri"), challenge: q.Get("code_challenge")}
			mu.Unlock()
			u, _ := url.Parse(q.Get("redirect_uri"))
			v := u.Query()
			v.Set("code", code)
			v.Set("state", q.Get("state"))
			u.RawQuery = v.Encode()
			http.Redirect(w, r, u.String(), http.StatusFound)
		case "/token":
			_ = r.ParseForm()
			mu.Lock()
			defer mu.Unlock()
			g := grants[r.Form.Get("code")]
			hash := sha256.Sum256([]byte(r.Form.Get("code_verifier")))
			client, secret, ok := r.BasicAuth()
			if g == nil || g.used || g.redirect != r.Form.Get("redirect_uri") || g.challenge != base64.RawURLEncoding.EncodeToString(hash[:]) || !ok || client != "fixture-client" || secret != "synthetic-secret" {
				w.WriteHeader(400)
				_, _ = io.WriteString(w, `{"error":"invalid_grant"}`)
				return
			}
			g.used = true
			_ = json.NewEncoder(w).Encode(map[string]any{"access_token": sign(g.user, "fixture-api"), "id_token": sign(g.user, "fixture-client"), "refresh_token": "synthetic-refresh-" + g.user, "token_type": "Bearer", "scope": "openid profile", "expires_in": 3600})
		case "/.well-known/openid-configuration":
			_ = json.NewEncoder(w).Encode(map[string]any{"issuer": idp.URL, "jwks_uri": idp.URL + "/keys"})
		case "/keys":
			_ = json.NewEncoder(w).Encode(map[string]any{"keys": []any{map[string]any{"kty": "RSA", "alg": "RS256", "use": "sig", "kid": "fixture", "n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()), "e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes())}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer idp.Close()

	var current atomic.Pointer[userauth.Service]
	web := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { current.Load().ServeHTTP(w, r) }))
	defer web.Close()
	workspace := t.TempDir()
	oauthPath := filepath.Join(workspace, "oauth.json")
	oauthJSON, _ := json.Marshal(map[string]any{"authURL": idp.URL + "/authorize", "tokenURL": idp.URL + "/token", "clientID": "fixture-client", "clientSecret": "synthetic-secret", "scopes": []string{"openid", "profile"}})
	storetest.Must(t, os.WriteFile(oauthPath, oauthJSON, 0600))
	authConfig := &coreauth.Config{Enabled: true, CookieName: "fixture_session", IpHashKey: "synthetic-ip-key", OAuth: &coreauth.OAuth{Mode: "bff", Name: "fixture-provider", Client: &coreauth.OAuthClient{
		ConfigURL: oauthPath, ClientID: "fixture-client", Issuer: idp.URL, JWKSURL: idp.URL + "/keys", Audiences: []string{"fixture-api"}, Scopes: []string{"openid", "profile"}, RedirectURIs: []string{web.URL + "/auth/agently/personal/callback"}}}}
	configJSON, _ := json.Marshal(map[string]any{"auth": authConfig})
	storetest.Must(t, os.WriteFile(filepath.Join(workspace, "config.yaml"), configJSON, 0600))
	runtime, err := coreauth.NewRuntime(ctx, workspace, nil)
	storetest.Must(t, err)
	if runtime == nil {
		t.Fatal("native Core authentication was not enabled")
	}
	var createCalls atomic.Int32
	core := httptest.NewServer(coreauth.WithAuthExtensions(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		subject := coreauth.EffectiveUserID(r.Context())
		if subject == "" {
			http.Error(w, "no native principal", 401)
			return
		}
		switch r.URL.Path {
		case "/v1/workspace/metadata":
			_ = json.NewEncoder(w).Encode(map[string]any{"agentInfos": []any{map[string]string{"id": "steward"}}})
		case "/v1/conversations":
			var input map[string]string
			if err := json.NewDecoder(r.Body).Decode(&input); err != nil || input["title"] != "Question for "+subject || input["agentId"] != "steward" {
				t.Errorf("native creation metadata: %+v, err=%v", input, err)
			}
			createCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": "conversation-" + subject, "createdByUserId": subject, "agentId": "steward"})
		default:
			http.NotFound(w, r)
		}
	}), runtime))
	defer core.Close()
	broker, err := agently.NewBrowserBroker(core.URL, "steward", nil)
	storetest.Must(t, err)
	database := filepath.Join(t.TempDir(), "accounts.sqlite")
	var root storage.Store
	open := func() storage.Store {
		db, err := sqlite.Open(ctx, database, true)
		storetest.Must(t, err)
		storetest.Must(t, db.Migrate(ctx))
		return db
	}
	root = open()
	defer func() { storetest.Must(t, root.Close()) }()
	identities, err := root.ReconcileIntegrations(ctx, []storage.Integration{{Name: "personal", AppID: "A", WorkspaceID: "T", BackendType: "agently", BackendURL: core.URL, BackendAgentID: "steward", IdentityMode: "slack_user"}})
	storetest.Must(t, err)
	scope := root.Scope(identities[0].ID)
	makeService := func() *userauth.Service {
		s, err := userauth.New(userauth.Options{IntegrationName: "personal", IntegrationID: identities[0].ID, PublicURL: web.URL, WorkspaceID: "T", Directory: nativeLoginDirectory{}, Store: scope, Broker: broker})
		storetest.Must(t, err)
		return s
	}
	service := makeService()
	current.Store(service)
	signInPattern := regexp.MustCompile(`\[Sign in\]\((https?://[^)\s]+)\)`)
	for index, subject := range []string{"alice", "bob"} {
		user := "U_" + subject
		message := gateway.Message{ThreadKey: gateway.ThreadKey{WorkspaceID: "T", ChannelID: "D_" + subject, RootTS: fmt.Sprintf("1.%06d", index+1)}, AppID: "A", EventID: "E_" + subject, AuthorID: user, MessageTS: fmt.Sprintf("1.%06d", index+1), Surface: gateway.SurfaceDirectMessage, Text: "synthetic question", StatusMode: gateway.StatusAgentSession}
		inserted, err := scope.Enqueue(ctx, message)
		storetest.Must(t, err)
		if !inserted {
			t.Fatal("missing synthetic prompt")
		}
		job, err := scope.ClaimJob(ctx)
		storetest.Must(t, err)
		if job == nil {
			t.Fatal("missing claimed job")
		}
		if err := service.RequireLogin(ctx, job); err != nil {
			var failure *gateway.StorageError
			if errors.As(err, &failure) {
				t.Fatalf("synthetic native login storage: %v", failure.Cause)
			}
			t.Fatal(err)
		}
		notice, err := scope.ClaimDelivery(ctx)
		storetest.Must(t, err)
		if notice == nil || notice.Format != gateway.ReplyMarkdown {
			t.Fatal("missing durable Markdown login notice")
		}
		linkMatch := signInPattern.FindStringSubmatch(notice.Text)
		if len(linkMatch) != 2 {
			t.Fatal("missing labelled sign-in link")
		}
		link := linkMatch[1]
		browser, authorize := nativeBeginLogin032(t, web.URL, service.BasePath(), link)
		if createCalls.Load() != 0 {
			t.Fatal("unsigned-in prompt reached the backend")
		}
		nativeCompleteLogin032(t, browser, authorize, subject, http.StatusOK)
		actual, err := service.Resolve(ctx, user, subject)
		storetest.Must(t, err)
		if actual != subject {
			t.Fatal("wrong native principal")
		}
		storetest.Must(t, scope.Delivered(ctx, notice.ID, fmt.Sprintf("2.%06d", index+1)))
	}
	if createCalls.Load() != 0 {
		t.Fatal("login automatically replayed an unsigned-in prompt")
	}
	// Reopening gateway persistence and replacing the service loses all cookie
	// jars/cache. Restoration must use native session attachment for each user.
	storetest.Must(t, root.Close())
	root = open()
	scope = root.Scope(identities[0].ID)
	service = makeService()
	current.Store(service)
	for _, subject := range []string{"alice", "bob"} {
		actual, err := service.Resolve(ctx, "U_"+subject, subject)
		storetest.Must(t, err)
		if actual != subject {
			t.Fatal("restart mixed user sessions")
		}
		row, err := scope.UserSession(ctx, "U_"+subject)
		storetest.Must(t, err)
		if row.SlackUserDisplayName != "Shared Slack Name" {
			t.Fatal("restart lost or mixed Slack display names")
		}
		client, err := service.ForIdentity(ctx, gateway.ExecutionIdentity{PrincipalID: subject, SlackUserID: "U_" + subject})
		storetest.Must(t, err)
		id, err := client.CreateConversation(ctx, gateway.CreateConversationInput{AgentID: "steward", Title: "Question for " + subject})
		storetest.Must(t, err)
		if id != "conversation-"+subject {
			t.Fatal("protected native request used another identity")
		}
	}
	if createCalls.Load() != 2 {
		t.Fatal("unexpected number of explicit backend calls")
	}
	// Real durable account controls share the native session workflow and
	// outbox, while logout only removes the gateway's account link.
	oldRow, err := scope.UserSession(ctx, "U_alice")
	storetest.Must(t, err)
	oldClient, err := service.ForIdentity(ctx, gateway.ExecutionIdentity{PrincipalID: "alice", SlackUserID: "U_alice"})
	storetest.Must(t, err)
	runControl := func(event string, kind gateway.JobKind) *gateway.GatewayJob {
		t.Helper()
		text := map[gateway.JobKind]string{gateway.JobAccountStatus: "!account status", gateway.JobAccountLogout: "!account logout", gateway.JobAccountLogin: "!account login"}[kind]
		message := gateway.Message{ThreadKey: gateway.ThreadKey{WorkspaceID: "T", ChannelID: "D_alice", RootTS: event}, AppID: "A", EventID: event, AuthorID: "U_alice", MessageTS: event, Surface: gateway.SurfaceDirectMessage, JobKind: kind, Text: text}
		_, err := scope.Enqueue(ctx, message)
		storetest.Must(t, err)
		job, err := scope.(gateway.AccountStore).ClaimAccountJob(ctx)
		storetest.Must(t, err)
		if job == nil {
			t.Fatal("missing native account control")
		}
		storetest.Must(t, service.Account(ctx, job))
		return job
	}
	runQuestion := func(event string) *gateway.GatewayJob {
		t.Helper()
		message := gateway.Message{ThreadKey: gateway.ThreadKey{WorkspaceID: "T", ChannelID: "D_alice", RootTS: event}, AppID: "A", EventID: event, AuthorID: "U_alice", MessageTS: event, Surface: gateway.SurfaceDirectMessage, JobKind: gateway.JobPrompt, Text: "hello", StatusMode: gateway.StatusHybrid}
		inserted, err := scope.Enqueue(ctx, message)
		storetest.Must(t, err)
		if !inserted {
			t.Fatal("new ordinary question was not accepted")
		}
		job, err := scope.ClaimJob(ctx)
		storetest.Must(t, err)
		if job == nil || job.EventID != event {
			t.Fatal("ordinary question was not claimed")
		}
		if _, err = service.Resolve(ctx, "U_alice", ""); !errors.Is(err, gateway.ErrUserAuthenticationRequired) {
			t.Fatalf("unlinked user did not require sign-in: %v", err)
		}
		storetest.Must(t, service.RequireLogin(ctx, job))
		return job
	}
	control := func(event string, kind gateway.JobKind) *gateway.SlackOutgoingMessage {
		t.Helper()
		job := runControl(event, kind)
		notice, err := scope.ClaimDelivery(ctx)
		storetest.Must(t, err)
		if notice == nil || notice.JobID != job.ID {
			t.Fatal("missing native account result")
		}
		storetest.Must(t, scope.Delivered(ctx, notice.ID, "delivered-"+event))
		return notice
	}
	if notice := control("account-status", gateway.JobAccountStatus); !strings.Contains(notice.Text, "signed in as alice") {
		t.Fatal("status did not verify the native subject")
	}
	if notice := control("account-logout", gateway.JobAccountLogout); !strings.Contains(notice.Text, "Signed out of the gateway") {
		t.Fatal("missing local logout explanation")
	}
	row, err := scope.UserSession(ctx, "U_alice")
	storetest.Must(t, err)
	if row.State != "signed_out" || row.SessionValue != "" || row.Revision <= oldRow.Revision {
		t.Fatal("native logout did not clear and advance the durable account link")
	}
	if _, err := oldClient.CreateConversation(ctx, gateway.CreateConversationInput{AgentID: "steward"}); !errors.Is(err, gateway.ErrUserAuthenticationRequired) && !errors.Is(err, gateway.ErrUserAuthenticationUnavailable) {
		t.Fatalf("old native execution client remained usable: %v", err)
	}
	// No native logout endpoint was invoked: the backend session remains
	// independently attachable, as required by gateway-only sign-out.
	_, err = broker.Attach(ctx, oldRow.SessionValue, "alice")
	storetest.Must(t, err)
	if principal, err := service.Resolve(ctx, "U_bob", "bob"); err != nil || principal != "bob" {
		t.Fatal("another user's account changed during logout")
	}
	service = makeService()
	current.Store(service)
	if _, err := service.Resolve(ctx, "U_alice", "alice"); !errors.Is(err, gateway.ErrUserAuthenticationRequired) {
		t.Fatalf("service restart restored an explicitly unlinked credential: %v", err)
	}
	firstJob := runQuestion("question-after-logout")
	first, err := scope.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if first == nil || first.JobID != firstJob.ID {
		t.Fatal("ordinary question after logout did not create a durable sign-in notice")
	}
	storetest.Must(t, scope.Delivered(ctx, first.ID, "first-automatic-invitation"))
	firstMatch := signInPattern.FindStringSubmatch(first.Text)
	if first.Format != gateway.ReplyMarkdown || len(firstMatch) != 2 {
		t.Fatal("ordinary question after logout did not create a new durable invitation")
	}
	if notice := control("account-pending-status", gateway.JobAccountStatus); !strings.Contains(notice.Text, "Sign-in link") || !strings.Contains(notice.Text, "remaining") {
		t.Fatalf("pending native invitation not reflected in status: %s", notice.Text)
	}
	// Start the old browser flow, then replace it with another ordinary question.
	oldBrowser, oldAuthorize := nativeBeginLogin032(t, web.URL, service.BasePath(), firstMatch[1])
	if notice := control("account-browser-status", gateway.JobAccountStatus); !strings.Contains(notice.Text, "in progress") || !strings.Contains(notice.Text, "remaining") {
		t.Fatalf("native redirected attempt not reflected in status: %s", notice.Text)
	}
	// Leave the new link in the outbox, before any Slack send is attempted.
	secondJob := runQuestion("question-replaces-started-login")
	body := nativeCompleteLogin032(t, oldBrowser, oldAuthorize, "alice", http.StatusBadRequest)
	if !strings.Contains(body, "!account login") || strings.Contains(body, "!account logout") {
		t.Fatalf("stale native callback did not offer direct login recovery: %s", body)
	}
	row, err = scope.UserSession(ctx, "U_alice")
	storetest.Must(t, err)
	if row.State != "signed_out" || row.SessionValue != "" {
		t.Fatal("replaced browser callback restored the old credential")
	}
	// The fresh invitation, pending outbox notice and status survive a full
	// gateway-store restart after commit and before sending the link to Slack.
	storetest.Must(t, root.Close())
	root = open()
	scope = root.Scope(identities[0].ID)
	storetest.Must(t, scope.Recover(ctx))
	service = makeService()
	current.Store(service)
	second, err := scope.ClaimDelivery(ctx)
	storetest.Must(t, err)
	if second == nil || second.JobID != secondJob.ID || second.Format != gateway.ReplyMarkdown {
		t.Fatal("restart lost the committed replacement notice")
	}
	secondMatch := signInPattern.FindStringSubmatch(second.Text)
	if len(secondMatch) != 2 || secondMatch[1] == firstMatch[1] {
		t.Fatal("ordinary question did not replace the started flow with a fresh link")
	}
	storetest.Must(t, scope.Delivered(ctx, second.ID, "replacement-after-restart"))
	if notice := control("account-pending-after-restart", gateway.JobAccountStatus); !strings.Contains(notice.Text, "Sign-in link") {
		t.Fatalf("restart lost pending invitation: %s", notice.Text)
	}
	browser, authorize := nativeBeginLogin032(t, web.URL, service.BasePath(), secondMatch[1])
	nativeCompleteLogin032(t, browser, authorize, "alice", http.StatusOK)
	ready, err := scope.UserSession(ctx, "U_alice")
	storetest.Must(t, err)
	if ready.State != "ready" || ready.PrincipalID != "alice" || ready.SessionValue == "" {
		t.Fatal("replacement invitation could not connect through native Core after restart")
	}
	if notice := control("account-login-preserves-ready", gateway.JobAccountLogin); !strings.Contains(notice.Text, "already signed in as alice") || notice.Format != gateway.ReplyPlain {
		t.Fatalf("login did not preserve the verified native account: %s", notice.Text)
	}
	unchanged, err := scope.UserSession(ctx, "U_alice")
	storetest.Must(t, err)
	if unchanged.Revision != ready.Revision || unchanged.SessionValue != ready.SessionValue {
		t.Fatal("login while connected changed the native credential")
	}

	if createCalls.Load() != 2 {
		t.Fatal("sign-in controls or ordinary unauthenticated questions replayed a backend conversation")
	}
}

type nativeLoginDirectory struct{ gateway.SlackDirectory }

func (nativeLoginDirectory) User(_ context.Context, workspace, user string) (gateway.UserInfo, error) {
	return gateway.UserInfo{WorkspaceID: workspace, ID: user, DisplayName: "Shared Slack Name"}, nil
}

// These helpers drive the real confirmation/PKCE/callback route, with a browser
// cookie jar and the synthetic IdP defined by the native integration fixture.
func nativeBeginLogin032(t *testing.T, base, path, link string) (*http.Client, *url.URL) {
	t.Helper()
	jar, _ := cookiejar.New(nil)
	browser := &http.Client{Jar: jar, Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := browser.Get(link)
	storetest.Must(t, err)
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	storetest.Must(t, err)
	match := regexp.MustCompile(`name="confirmation" value="([^"]+)"`).FindSubmatch(body)
	if res.StatusCode != http.StatusOK || len(match) != 2 {
		t.Fatalf("missing native browser confirmation: status=%d page=%s", res.StatusCode, body)
	}
	u, err := url.Parse(link)
	storetest.Must(t, err)
	form := url.Values{"ticket": {u.Query().Get("ticket")}, "confirmation": {string(match[1])}}
	req, err := http.NewRequest(http.MethodPost, base+path+"/begin", strings.NewReader(form.Encode()))
	storetest.Must(t, err)
	req.Header.Set("Origin", base)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	res, err = browser.Do(req)
	storetest.Must(t, err)
	body, err = io.ReadAll(res.Body)
	_ = res.Body.Close()
	storetest.Must(t, err)
	if res.StatusCode != http.StatusSeeOther {
		t.Fatalf("native begin: status=%d page=%s", res.StatusCode, body)
	}
	authorize, err := url.Parse(res.Header.Get("Location"))
	storetest.Must(t, err)
	return browser, authorize
}

func nativeCompleteLogin032(t *testing.T, browser *http.Client, authorize *url.URL, subject string, status int) string {
	t.Helper()
	q := authorize.Query()
	q.Set("login_hint", subject)
	authorize.RawQuery = q.Encode()
	res, err := browser.Get(authorize.String())
	storetest.Must(t, err)
	_ = res.Body.Close()
	if res.StatusCode != http.StatusFound {
		t.Fatal("synthetic IdP did not issue an authorization code")
	}
	res, err = browser.Get(res.Header.Get("Location"))
	storetest.Must(t, err)
	body, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	storetest.Must(t, err)
	if res.StatusCode != status {
		t.Fatalf("native callback: status=%d want=%d page=%s", res.StatusCode, status, body)
	}
	return string(body)
}
